package daemon

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"golang.org/x/sync/errgroup"

	"github.com/sjawhar/envoy/githubrate"
	"github.com/sjawhar/envoy/natsconn"
	"github.com/sjawhar/envoy/steprecord"

	"github.com/sjawhar/legion/daemon/internal/admit"
	"github.com/sjawhar/legion/daemon/internal/appauth"
	"github.com/sjawhar/legion/daemon/internal/blockers"
	"github.com/sjawhar/legion/daemon/internal/bootprobe"
	"github.com/sjawhar/legion/daemon/internal/claim"
	"github.com/sjawhar/legion/daemon/internal/config"
	"github.com/sjawhar/legion/daemon/internal/credential"
	"github.com/sjawhar/legion/daemon/internal/dispatch"
	"github.com/sjawhar/legion/daemon/internal/ghbranch"
	"github.com/sjawhar/legion/daemon/internal/ghrepo"
	"github.com/sjawhar/legion/daemon/internal/githubrest"
	"github.com/sjawhar/legion/daemon/internal/intake"
	"github.com/sjawhar/legion/daemon/internal/issuelock"
	"github.com/sjawhar/legion/daemon/internal/natsauth"
	"github.com/sjawhar/legion/daemon/internal/phase"
	"github.com/sjawhar/legion/daemon/internal/pods"
	"github.com/sjawhar/legion/daemon/internal/record"
	"github.com/sjawhar/legion/daemon/internal/redact"
	"github.com/sjawhar/legion/daemon/internal/runtime"
	"github.com/sjawhar/legion/daemon/internal/runtime/sandbox"
	"github.com/sjawhar/legion/daemon/internal/runtime/tmux"
	"github.com/sjawhar/legion/daemon/internal/store"
	"github.com/sjawhar/legion/daemon/internal/store/storetext"
	"github.com/sjawhar/legion/daemon/internal/stream"
	"github.com/sjawhar/legion/daemon/internal/supervise"
	"github.com/sjawhar/legion/daemon/internal/wakepace"
	"github.com/sjawhar/legion/daemon/internal/workflow"
	"github.com/sjawhar/legion/daemon/internal/workspace"
)

// workflowRuntime is the daemon-owned integration surface around the pure transition engine.
// It is absent for Stage 2 configurations, whose unchanged supervision proof deliberately has no
// Dispatch, Apps, or Envoy stream configured.
type workflowRuntime struct {
	// pool is the daemon's guarded pool (store.Pool): every transaction the runtime's loops,
	// lanes and callbacks open comes from it, and each of them marks a context of its own so a
	// second connection asked for under a held one is refused at that call rather than waited for
	// (store.ErrNestedAcquire).
	pool      *store.Pool
	records   record.Store
	engine    *workflow.Engine
	admission *admit.Admission
	handlers  []intake.Handler
	dispatch  dispatch.Client
	// Nil for a workflow that authenticates with dispatch_token_file.
	putProjectController func(context.Context, string, *string, int64) (dispatch.ProjectControllerRecord, error)
	// controllerP0 is `controller_p0`, which each outbox's controller publication reads.
	controllerP0 bool
	// recordStore is the Postgres store openWorkflow builds records over (projectRecords), kept so
	// the boot can turn its state events on once the boot event is queued (publishRecordStates).
	recordStore *record.Postgres
	// stateRun is the run id the boot turned the state events on under (publishRecordStates), the
	// `run` of every state message this daemon run publishes, which the state route serves as
	// `daemon.stateRun` (source.stateRun). The boot writes it once, before the API serves.
	stateRun string
	// issueLocks is the daemon's one coordination of the writers of an issue's Dispatch status
	// (issuelock.Locks), shared by the API's sign_off and close_root, the outbox's status rows and
	// the engine's status repair: one daemon process serves the project, so a lock of the process
	// holds every writer of its issues' statuses.
	issueLocks *issuelock.Locks
	// gatedSteps are the design-gate steps the project gates, which the send-time narrowing of a
	// held architect task reads (rootTask). The catch-up it writes to another tree's architect goes
	// through the engine (workflow.Engine.CatchUpTheTreesOwed) and is composed under the engine's
	// own steps, not these. The empty list gates no step (config.Gates.Steps).
	gatedSteps []record.DesignStep
	// bootRecord is this boot's daemon_boot row, which openWorkflow writes in bootStore before any
	// fact, in the transaction of the reset after an earlier release's boot (recordBoot). While it
	// is set the runtime answers for the row's stamp: a boot that returns before run takes the row
	// over (takeBoot) stamps it at openWorkflow's own failure or at the runtime's stop, which each
	// of run's returns before then calls (stampRecordedBoot), so a daemon_boot row with no end is a
	// boot that never shut down. run records no second row, and stamps the one it took at its own
	// stop.
	bootRecord int64
	bootStore  *store.Store
	// tokens mints every lease the workflow's own reads and writes use. apps is that same token
	// source whole, the leases and the owners each App is installed on (appauth.Source), which
	// the daemon hands on to the runtime it builds and to the API's routes (run, serve): both
	// build gh bundles, which need the owners too. The workflow itself asks for no owner list,
	// so its own code and its tests hold the narrower type.
	tokens appauth.Tokens
	apps   appauth.Source
	// deployed is plan.deploymentApps, set once openWorkflow returns, which identity and
	// knownIdentity read each role's App over (appauth.AppRoleFor).
	deployed appauth.DeploymentApps
	// forget drops the token source's cached leases for an App and owner, a token GitHub refused
	// (tokenRefused).
	forget          appauth.Forgetter
	grants          *credential.Grants
	projectID       string
	dispatchProject string
	stateDir        string
	log             *slog.Logger
	// conn is the Envoy NATS connection. It is written only on run's own goroutine while the
	// daemon boots, once per connect attempt: connect runs there, inside bootprobe.Run, which
	// retries it, and a failed attempt stores nil (daemon.go). Every one of those writes is
	// before the serving goroutine starts. It is read afterwards from several others — the serving
	// goroutine's workflowRuntime.stop, reconnectWatchdog, the intake group — and from run itself
	// once awaitStop has returned. Two of those close it at once when the stop's budget runs out
	// (closeNATS), so the field is held atomically rather than leaving each reader to prove its
	// own ordering, and internal/daemon runs under the race detector in CI
	// (.github/workflows/ci.yaml, the step "Test the concurrent packages under the race
	// detector").
	conn      atomic.Pointer[nats.Conn]
	consumers *intake.Consumers
	// setRepositories replaces the repositories GitHub intake hears, the one route the runtime
	// reaches that stream call by (updateSubscription). The boot leaves it nil, which means
	// w.consumers.SetRepositories: the boot opens the consumers (connect) before anything that
	// hears a repository runs — a fact that records an issue, a launch, the refresher's backfill —
	// so no caller asks whether they are open. A test sets it to a stand-in, since consumers is the
	// concrete *intake.Consumers: a test of the heard set's publication, which has to hold the call
	// while it proves no transaction waits on it (INFRA-3169), and a test whose runtime opens no
	// consumers and whose launch or backfill hears a repository (hearsNothing).
	setRepositories func(ctx context.Context, repositories []ghrepo.Repository) error
	// setRankProjects stands in for the Dispatch durable's filter update in reader tests.
	setRankProjects func(context.Context, []string) error
	outbox          *outbox
	// outboxWake is the outbox as the records' wake reaches it (wakeOutbox): the records are built
	// at open, before the outbox exists, and the facts the boot applies before attach write rows
	// through them, so the wake forwards to whatever attach has stored, and to nothing before
	// then — the outbox's boot sweep finds every row written before it ran. The engine's read of a
	// step's agent reaches the supervisor through it too (stepAgent), and reads nothing before.
	outboxWake atomic.Pointer[outbox]
	catchUps   *catchUpPacing
	// totalsClock is the clock of each read of an agent's totals before a fact (readTotals):
	// plan.totalsClock, which run sets before any fact applies. nil, in a runtime a test builds by
	// hand, is the wall clock.
	totalsClock supervise.Clock
	// totalsRead is overrides.totalsRead, a test's seam after each fact's reads (readTotals). nil
	// runs nothing.
	totalsRead func(agents []claim.Token, reads workflow.FactReads)
	// taskConfirmedApplied is overrides.taskConfirmedApplied, a test's seam after each
	// confirmation of a task has been applied (taskConfirmed). nil runs nothing.
	taskConfirmedApplied func(token claim.Token, delivery string, err error)
	// pauses is the project's pause (projectPause, dispatch://INFRA-3759): the pause service the
	// API's routes are handed, with the stop transaction, the let-out stamp and the after-commit
	// steps the machines and the service call. run builds it once this runtime is open and before
	// supervision, since a pause's stops run on this runtime's outbox; a runtime a test builds by
	// hand holds none.
	pauses *projectPause
	// limits are where the deployment's claim budgets run out (supervise.Limits, built once at
	// daemon.go's Deps), taken from the supervisor at attach: a failed claim's fact carries them
	// to the workflow engine (applyTerminal), which holds neither the claim nor the configuration
	// and so has no other way to read them.
	limits supervise.Limits
	// dropConsumedEvent is overrides.dropConsumedEvent, taken at attach: the facts of the intake
	// consumers the workflow's handlers skip (consumerHandlers). nil, in production, skips none.
	dropConsumedEvent func(intake.Fact) bool
	// bootID disambiguates this boot's synthetic Dispatch consumer position facts from another
	// boot's, or another project's daemon: processed_events is keyed only on (source, event_id),
	// shared by every project's daemon in the database, and a stream recreated by a later boot
	// would otherwise repeat the same (ack floor, idle) pairs and have its own releases swallowed
	// as duplicates of the previous boot's.
	bootID string
	// caughtUp names each root (key and generation) the boot's catch-up finished, so a retry of the
	// catch-up resumes after it rather than reading it again (catchUpAwaiting), and the reconcile's
	// retry does not hold it again (holdForCatchUp). The boot alone writes it, from its one
	// readiness goroutine.
	caughtUp map[string]struct{}
	// catchUpRootTimeout bounds the boot's catch-up of one root; zero means bootTimeout. A test
	// shortens it.
	catchUpRootTimeout time.Duration
	// catchUpRetryDelay is the wait between two reads of one root Dispatch refused with an error it
	// may stop giving; zero means catchUpRetryDelay's default. A test shortens it.
	catchUpRetryDelay time.Duration
	// holdPollInterval is pollHoldRelease's ticker period; zero means the production default. A
	// test shortens it to bound how long a release takes to observe.
	holdPollInterval time.Duration
	// controllerWake is tickController's period (`controller_wake_interval_seconds`); zero, in a
	// test that builds the runtime by hand, means the configuration's default hour.
	controllerWake time.Duration
	// controllerFirstWake replaces firstControllerTick in a test; zero is the production delay.
	controllerFirstWake time.Duration
	// controllerTicks is overrides.controllerTicks: when not nil, tickController applies a tick at
	// each moment it delivers and at no other, in place of both its timers. nil, in production, is
	// the timers.
	controllerTicks <-chan time.Time
	// idlePeriod is how long an issue pod must have had no turn in progress and no turn due
	// before the daemon releases it (runtime.kubernetes.idle_release.idle_minutes); zero turns
	// release off, as `idle_minutes: 0` and every runtime but Kubernetes do. idleStore is the
	// daemon's store, which holds the idle view and the release's mark, and idleRuntime the
	// runtime the pass asks about the pod itself — its image, its Sandbox (issuePods); both nil
	// when release is off. idleTick is the tick's period, zero being idleTickInterval; a test
	// shortens it.
	idlePeriod  time.Duration
	idleStore   *store.Store
	idleRuntime issuePods
	idleTick    time.Duration
	// idleRepositoryDrifted is whether the issue's pod was built from a repository its record no
	// longer holds (supervision.podRepositoryDrifted), the idle rule's repository hold. It is a
	// function and not the runtime for the reason plan.recordedRepository is one: the
	// answer is a reading of the runtime against the workflow's own record, and the pass wants
	// the reading. Nil where release is off and in a test that builds the runtime by hand, which
	// reads as no drift.
	idleRepositoryDrifted func(ctx context.Context, issue string) bool
	// now is the daemon's one clock (overrides.clock, the machines' clock, the wall clock in
	// production), which the engine stamps its deadlines with (workflow.Config.Clock) and the
	// idle, wake and stuck passes read their now from, so a test clock moves all of them
	// together; nil, in a runtime a test builds by hand, is the wall clock (clockNow).
	now func() time.Time
	// entrySweep is tickEntrySweep's period, zero being entrySweepInterval; a test shortens it
	// so it waits out its own period rather than the daemon's minute.
	entrySweep time.Duration
	// lingerWake carries the deadline each admission pass that judges the block reports (admit's
	// block rule, Admission.Apply), the next moment that block can change with no write, to the
	// daemon's one timer for it (wakeAtLingerDeadlines); openWorkflow registers it with the
	// admission pass.
	lingerWake *lingerWake
	rankWake   chan struct{}
	// outboxSweep is how often the outbox sweeps its lanes (overrides.outboxSweep), which attach
	// hands the outbox (outbox.sweepEvery); zero is outboxLease.
	outboxSweep time.Duration
	// holdWarnAfter and holdWarnEvery bound the watchdog log a hold that never releases gets: zero
	// means the production defaults. A test shortens both to bound how long the warning takes to
	// observe.
	holdWarnAfter, holdWarnEvery time.Duration
	// reconnectPollInterval and reconnectWarnEvery bound reconnectWatchdog's ticker and how often
	// it logs while NATS has not reconnected: zero means the production defaults. A test
	// shortens both to bound how long the warning takes to observe.
	reconnectPollInterval, reconnectWarnEvery time.Duration
	// githubAPI is the GitHub REST root the workflow calls: the per-issue read reads under it, and
	// the outbox's issue_branch rows call under it. Empty, in production, is
	// https://api.github.com, and a test points it at a stand-in.
	githubAPI string
	// defaultBranches is each repository as GitHub names it and its default branch, read under
	// githubAPI and kept defaultBranchTTL: what an issue's record takes its repository and default
	// branch from when it is first recorded (ResolveRepository, through the repository state that
	// its preparations fill). Every read of it is made of the repository the rename rule serves
	// the asked-for one as (repositories.serving), so a name recorded before a configured rename's
	// transfer is read on the installation that holds the repository now.
	defaultBranches *defaultBranches
	// repositories is the repository state: what GitHub answered for each repository the daemon
	// prepared, and the repositories the live records name. installs answers each App's
	// installation on a repository (prepareName). followRequested counts the follows asked for
	// (requestFollow, requestFollowOf), followApplied is the last of them a pass completed
	// (followRecorded), and followEvery and followOwed, under followMu, are what the follows no
	// pass has taken yet are of: every recorded issue (followEvery), which a boot's listing asks
	// for, and each recorded issue a follow is owed for alone (followOwed): requestFollowOf says
	// who asks for one, and oweFollows what a pass gives back. recovering is each repository,
	// lowercased, GitHub answered for again whose issues are still to recover from Dispatch's
	// listing (recoverRepositories): one a preparation left unread and whose reads a later
	// preparation got answered, or that a recovery found an entry of another name answering for
	// (readAnswered, deferUnreadIssues), under recoveringMu. silenced is, by the same
	// repository, each issue whose apply said nothing because the repository was unread
	// (noteUnread), which the repository's recovery takes into its scope whatever the issue
	// resolves to by then; releaseWaits is, by repository, each child a release_children left
	// unrecorded on it (awaitRecovery), whose architect the recovery tells of each it did not
	// record (tellReleaseWaits), and which leave with the repository's own marker where a pass
	// stops reading GitHub for it (settleRecovery, tellLetGoWaits); recoveryHeldSince is when a
	// recovery's listing was first found held with waits to tell (zero for none), so a hold past
	// the read bounds' holdBound (repositoryReadBounds) tells them, and recoveryBoundChecked
	// whether a run of the recovery has begun with that bound passed (recoverRepositories), after
	// which the refresher no longer cuts its wait to it.
	// recheckAfter is the refresher's wait before it runs a job of its own (refreshRepositories),
	// time.After when nil; a test sees each wait through it.
	repositories         *repositories
	installs             appauth.Installations
	followMu             sync.Mutex
	followRequested      atomic.Uint64
	followApplied        atomic.Uint64
	followEvery          bool
	followOwed           map[string]bool
	recoveringMu         sync.Mutex
	recovering           map[string]bool
	silenced             map[string]map[string]bool
	releaseWaits         map[string]map[string]releaseWait
	recoveryHeldSince    time.Time
	recoveryBoundChecked bool
	recheckAfter         func(time.Duration) <-chan time.Time
	// listedWritesOwed is each recorded issue a listing left out of admission because the read of
	// its event log for the write of its listed status failed on Dispatch's side
	// (listedWriteLeftOut), with what the retry after the boot owes it (listedWriteOwed), under
	// listedWritesMu: that retry, the refresher's eighth job, reads each one again
	// (retryListedWritesOnce).
	listedWritesMu   sync.Mutex
	listedWritesOwed map[string]listedWriteOwed
	// rereadWake, recoverWake, heardWake, heldWake, liveWake and followWake are the refresher's
	// wakes, one request held at most each (wake): a bad answer kept outside the refresher (its
	// second job's clock), a repository left unread or answered again (its third,
	// recoverRepositories), a consumer update JetStream refused (its fourth, republishHeard), a
	// default branch held through a rate limit (its fifth, rereadHeldBranches), a write that can
	// change the live records (its sixth, refreshLive), and a follow asked for (its seventh,
	// followRecorded). heldReads is each repository whose default branch is held through a rate
	// limit, by its lowercased <owner>/<name>, with the limit's end
	// (heldThroughLimit), under heldMu. backfillPending marks a record the backfill left without
	// its repository columns, which the second job tries again (backfillLater).
	rereadWake, recoverWake, heardWake, heldWake, liveWake, followWake chan struct{}
	heldMu                                                             sync.Mutex
	heldReads                                                          map[string]limitedRead
	backfillPending                                                    atomic.Bool
	// heard is what GitHub intake hears (heardRepositories): the boot's set (heardAtBoot), each
	// repository a record first names, a launch works or the refresher's backfill writes on a
	// record added to it with no read of the records (hearOrPend, hearRepository), and the whole set
	// published again after JetStream refused an addition (republishHeard). Every write holds
	// heardMu, and publishes a set that holds every repository the one before it held; a recording
	// reads it with no lock at all, so one whose repository it names waits on nothing
	// (hearRepository, which says why reading it without the lock is sound).
	// heardPending marks a consumer update JetStream refused, and heardMissed is each repository
	// whose own addition it refused, under heardMu, which the refresher's next publication adds.
	// unread is each repository whose GitHub reads a preparation could not make (leaveUnread) or
	// the boot's listing did not make (leaveForRecovery), lowercased, with why, under
	// recoveringMu: while any is, the refresher recovers again of its own and so reads GitHub again
	// for the issues each left. unreadMarks is, by the same repository, the last mark a
	// preparation's failure or GitHub's answer gave it (markUnread, readAnswered), each a value of
	// the sequence unreadMarked no mark held before, under recoveringMu. It exists because a
	// marker already present is no evidence that nothing happened: leaveUnread returns at once
	// when the repository was unread already, recording nothing, so without the mark a preparation
	// that failed inside a recovery's own window — an issue moved to todo after its listing was
	// read — is invisible to the pass that then lets the repository go, and that issue's note of
	// its silence is read by no later pass (settleRecovery). cacheRepos is what the runtime keeps
	// a repository cache of (cacheRepositories), published for the sweep to read without a lock.
	heardMu      sync.Mutex
	heard        atomic.Pointer[[]ghrepo.Repository]
	heardPending atomic.Bool
	heardMissed  []ghrepo.Repository
	unread       map[string]string
	unreadMarks  map[string]uint64
	unreadMarked uint64
	cacheReposMu sync.Mutex
	cacheRepos   atomic.Pointer[[]ghrepo.Repository]
	// launched is the repository and default branch kept for each issue the workflow does not
	// record, by its lowercased key, at the first launch of a claim on it (unrecordedRepository),
	// under launchedMu; workspaceHeld is whether an issue still holds its workspace, which a kept
	// one is answered only while it does (keptRepository): its Sandbox under Kubernetes, its
	// workspace directory otherwise, set at attach, and nil — no workspace held — before it.
	launchedMu    sync.Mutex
	launched      map[string]ghbranch.Repository
	workspaceHeld func(issue string, repo ghrepo.Repository) bool
	// reviewAppLogin is the review App's bot login from its boot lease, as the engine holds it: a
	// review it submits decides a round by that login and the reviewer's recorded session
	// (workflow's DecidesRound), so reviewerCanWrite asks GitHub nothing about it.
	reviewAppLogin string
	// permissions holds, by repository and login, until when reviewerCanWrite's read of GitHub
	// stands as no write access; permissionTTL is how long one stands, zero, in production, being
	// reviewPermissionTTL, and a test shortens it. limitedUntil is when GitHub's last rate limit
	// stops asking to be left alone: while it stands, no read is made.
	permissionsMu sync.Mutex
	permissions   map[permissionKey]time.Time
	permissionTTL time.Duration
	limitedUntil  time.Time
	// refusedReviews is every review, by GitHub's review id, whose author a read of a pull
	// request's reviews found the workflow does not let decide (reviewToApply), so this process
	// judges each such review once, as a webhook's review is judged once when it is delivered: an
	// account given write access later never turns a review the read refused into a decision. It is
	// held in memory only, so a restart's first read judges again with the permission GitHub gives
	// then.
	//
	// readMemoMu guards it: the per-issue read (readIssuePullRequest) judges reviews on a
	// goroutine of its own (reviewRefused).
	readMemoMu     sync.Mutex
	refusedReviews map[int64]bool
	// failed carries the first supervision terminal fact that could not be applied. serve stops
	// the daemon with it: the claim's terminal state is durable, so the next boot's replay applies
	// the fact the failed callback lost.
	failed chan error
	// readied is the architects claimReady recorded whose waiting notices releaseReadied has not
	// released yet.
	readied *wakeSet[claim.Token]
	// handedOff is each read of a task's pull request an agent's handoff the API recorded asked
	// for (handoffCompleted) that readHandedOff has not made yet, taken in the order of their issues
	// and then their tasks (compareTaskReads), which is what makes a second completion of the same
	// task, while the first is still queued, one read rather than two.
	handedOff *wakeSet[taskRead]
	// mergeStates is each issue a fact owes a read of GitHub's merge state (queueMergeState, the
	// engine's Config.ReadMergeState: a review with unresolved GitHub state or a head move on an
	// active issue), each the start read
	// found GitHub still computing (readIssuesAtStart), and each a second read of a conflicting head
	// left reading no answer (queueMergeStateFollow), that readMergeStates has not started a ladder
	// for yet; mergeStateQueued is what each of them asked for, the pull request its ladder hands
	// to the reads of its base, as the read that handed it over held it, or nil for a climb
	// (queueMergeStateFollow); and mergeStateRunning each issue whose ladder is still climbing
	// (mergeStateRun), which is why a second fact of an issue already being read starts no second
	// ladder. mergeStateRetry is how long a ladder waits between reads of a state GitHub answers
	// `unknown` for, the unit the reads after a ladder wait in, and how long the outbox's
	// merge-queue read and second conflict read wait before they read again (mergeStateWait, which
	// attach hands the outbox), mergeStateLadderWait when zero, which a test shortens
	// (overrides.mergeStateRetry).
	//
	// baseReads is each base of a repository whose owed pull requests the daemon reads in batches
	// (merge_state_batches.go's baseRead): a push to that base owes them a read (queueBaseMergeStates,
	// the engine's Config.ReadBaseMergeStates), or a ladder handed it a head GitHub still answers
	// `unknown` for (followOnBase). baseReadOf is the base each owed issue is read under,
	// baseWake the bases readBaseMergeStates has not started a batch ladder for yet, and baseAsks
	// the number of the last request put in any batch (putLocked, baseOwed.asked): one count for
	// the runtime, so a batch made again for a base whose last batch ended reuses no number a climb
	// or a read still holds. All of it is guarded by mergeStateMu, so a request moves an issue
	// between a ladder of its own and its base's batch under one lock. baseChunk is how many pull
	// requests one query of a batch asks for, baseReadChunk when zero, which a test shortens.
	mergeStates       *wakeSet[string]
	mergeStateMu      sync.Mutex
	mergeStateQueued  map[string]*record.PullRequest
	mergeStateRunning map[string]*mergeStateRun
	mergeStateRetry   time.Duration
	baseWake          *wakeSet[string]
	baseReads         map[string]*baseRead
	baseReadOf        map[string]string
	baseAsks          uint64
	baseChunk         int
	// gates is each installation's GraphQL queries, by the implement App's scope for the owner
	// (implementScope; merge_state_gate.go's queryGate): one rate-limit hold, one pace and one
	// query at a time, shared by every base's batch of that installation. gateMu guards the map.
	// graphQLShare is the share of the time each gate's queries may keep GitHub at work, the
	// configuration's `github_graphql_share` (queryShare).
	gateMu       sync.Mutex
	gates        map[string]*queryGate
	graphQLShare float64
	// etags is what the conditional reads of a pull request and of its base's rules keep
	// (githubrest.ETags, readPullRequest, readBaseRules): GitHub answers an unchanged one 304, which
	// costs the implement App's installation none of its rate limit.
	etags *githubrest.ETags
	// appCalls are the start's App-call bounds the daemon was given (overrides.appCalls), nil for
	// the production ones (callBounds): they bound the start's App calls and the runtime's reads
	// that take the same bound (recordedRepositories, recordedBranches, rereadHeldBranches).
	appCalls *appCallBounds
	// readBounds are the bounds of the runtime's reads for a repository and of the refresher's
	// waits, nil for the production ones (reads). Only a test sets them (withReads).
	readBounds *repositoryReadBounds
	// rates is the GitHub rate reading (rateReader), which run starts beside the other loops:
	// the reading of the token manager the workflow makes itself, and nil beside a token source
	// a test supplies, whose calls nothing counts.
	rates *rateReader
	// ownsTransport says the workflow put the process's REST client on its rate counter's
	// transport (countingTokens), which stop gives back, so no later boot or test inherits it. A
	// workflow over a supplied token source put nothing there, and resets nothing.
	ownsTransport bool
}

// readyReleaseTimeout bounds one release of ready architects' waiting notices
// (outbox.releaseWaiting): a read of a project's waiting notices and their trees, then one update,
// each well under a second. A release that runs this long holds a database that stopped answering;
// it is logged, and the notices it would have released still go on their schedule.
const readyReleaseTimeout = 30 * time.Second

// appCallBounds are the bounds of the start's App calls, the logins read (appLoginsAtBoot) and the
// key proof (proveAppKeys), which bound some of the runtime's own reads too (callBounds). A daemon
// is given its bounds (overrides.appCalls, openWorkflow's appCalls), the production ones
// (productionAppCalls) where it is given none, so a test that shortens them shortens them for the
// daemons it boots alone.
type appCallBounds struct {
	// attempt bounds one attempt at an App call: the bot identity lookups and each App's read of
	// its installations under its JWT answer in well under a second, so an attempt that runs this
	// long holds a request GitHub never answered.
	attempt time.Duration
	// retry is the wait between attempts that failed transiently.
	retry bootprobe.Retry
	// rateLimits is how the start waits for GitHub's rate limit (rateLimitPolicy).
	rateLimits rateLimitPolicy
	// clock is the time every wait of the start's App calls reads and waits on: GitHub's rate
	// limit (startWaits) and the waits between attempts, transient, pending or waiting
	// (bootprobe.RunOn). Production's is the wall clock; a test's moves on by each wait at once, so
	// a wait for GitHub's reset or for the minute a refusal that names no time asks costs the test
	// nothing. It is not openWorkflow's clock: the machines' test clocks (daemon_test.go's
	// stillClock) return from Sleep at once without moving, so a rate-limit wait on them would never
	// end and the start would spin.
	clock bootprobe.Clock
}

// productionAppCalls are the bounds a daemon's start runs on. An attempt lasts 15 s. The wait
// between attempts that failed transiently is 5 s doubling to 30 s, five attempts. At worst the
// boot waits 2 min 20 s (five 15 s attempts and 65 s between them) before it refuses, naming the
// last failure. The API listens only after the key proof, so /healthz is refused meanwhile; the
// rest of a boot takes a second or two, which leaves a boot that passes on the last attempt inside
// the 180 s `claude-backend-tmux.sh` gives a daemon to answer /healthz. A wait for GitHub's rate
// limit is none of these attempts: it lasts until the time GitHub names, within the start's own
// bound (appAttempt, rateLimits). Of that policy, a wait lasts at most an hour, the window of
// GitHub's REST limit, so a spent counter is waited until its reset and a Retry-After longer than
// that is not waited whole. All waits of one start end 70 minutes after the first, the hour and ten
// minutes more: the refusals of 2026-11-14 and 2026-11-15 ended 5.6 to 13.9 minutes after the first
// exit. A refusal that names no time waits a minute, the least GitHub's REST documentation gives.
func productionAppCalls() appCallBounds {
	return appCallBounds{
		attempt:    15 * time.Second,
		retry:      bootprobe.Retry{Initial: 5 * time.Second, Max: 30 * time.Second, Attempts: 5},
		rateLimits: rateLimitPolicy{Max: time.Hour, Bound: 70 * time.Minute, NoTime: time.Minute},
		clock:      bootprobe.WallClock{},
	}
}

// callBounds are the bounds this runtime's daemon was given (appCalls), the production ones
// where it was given none.
func (w *workflowRuntime) callBounds() appCallBounds {
	if w.appCalls != nil {
		return *w.appCalls
	}
	return productionAppCalls()
}

// appTransient is a failure GitHub reports as its own trouble (appauth.TransientError).
func appTransient(err error) bool {
	var transient *appauth.TransientError
	return errors.As(err, &transient)
}

// appAttempt is one attempt at call, an App call of the start (the App logins read or the key
// proof), bounded by the start's attempt bound (appCallBounds.attempt). The error the attempt
// returns decides its outcome, in this
// order. No error passes. A token_command still running past the bound (appauth.ErrCommandPending,
// most often for a grant that waits on a person's approval) is pending, and a pending attempt
// spends no retry: the command goes on, and the next attempt joins it, so the start waits for the
// grant with one request and never kills it. GitHub's rate limit is a wait on the start's waits
// until the time GitHub names, and spends no retry either, since it says nothing about the App;
// once those waits reach the start's end, it is a refusal (limitOutcome). GitHub's own trouble
// (appTransient) is transient. So is an attempt that failed because its own bound ended while the
// start's ctx is still alive: a request GitHub has not answered is GitHub's trouble, not the
// App's, and it runs again within the start's retry (appCallBounds.retry) rather than refusing the
// start (#1347). Any other
// error is a refusal.
//
// Under an App's JWT the next attempt of its installation read joins the shared read still in
// flight (appauth.Manager.InstalledOwners), which appauth drops at its installationReadLimit
// (1 min) when GitHub never answers it, inside the production retry's worst case of 2 min 20 s, so an
// attempt after that asks GitHub afresh. In token mode the installation read and the logins read
// are both the App's token_command's release of every installation, whose run appauth's
// runTokenCommand shares: an attempt whose bound ends while the command runs is pending
// (ErrCommandPending), the next attempt joins the run still going, and a run that finishes
// between two attempts is kept for the next one (appauth's finishedRunKeep), so the command does
// not run again for it. The logins read shares those runs; appauth's anyInstallation says why the
// key proof never takes a release the logins read was answered with. The logins read keeps the
// installation it took until it has read the App's login under it (appauth's loginRelease), and
// an attempt of it reads only the Apps whose login no attempt before it read (appLoginsAtBoot):
// each App's command runs again for the logins read only after a run of it failed, or once the
// release it took has come within appauth's refreshWindow of its expiry.
func appAttempt(waits *startWaits, call string, attempt func(context.Context) error) func(context.Context) bootprobe.Outcome {
	return func(ctx context.Context) bootprobe.Outcome {
		bounded, cancel := context.WithTimeout(ctx, waits.bounds.attempt)
		defer cancel()
		err := attempt(bounded)
		if err == nil {
			return bootprobe.Outcome{Passed: true}
		}
		if errors.Is(err, appauth.ErrCommandPending) {
			return bootprobe.Outcome{Pending: err.Error()}
		}
		if outcome, limited := limitOutcome(err, waits, call); limited {
			return outcome
		}
		if appTransient(err) || errors.Is(err, context.DeadlineExceeded) && ctx.Err() == nil {
			return bootprobe.Outcome{Detail: err.Error()}
		}
		return bootprobe.Outcome{Refusal: err}
	}
}

// limitOutcome is the outcome of an attempt at the start's call that failed with err, when err is
// GitHub's rate limit on an App call (bootLimit): a wait until the time the start's waits give
// (startWaits.wait), with the limit as GitHub's answer gave it (limitSummary), or, once those waits
// have reached their end, a refusal naming the call, the time the start waited, and GitHub's last
// answer with its message. limited is false for every other err.
func limitOutcome(err error, waits *startWaits, call string) (outcome bootprobe.Outcome, limited bool) {
	answer, limited := bootLimit(err)
	if !limited {
		return bootprobe.Outcome{}, false
	}
	until, waited, ended := waits.wait(call, answer)
	if ended {
		return bootprobe.Outcome{Refusal: fmt.Errorf("the %s waited %s for GitHub's rate limit, the most a start waits, and GitHub still refuses it: GitHub answered %s %s with %s: %s: %w",
			call, bootprobe.ShownWait(waited), answer.Method, answer.Path, limitSummary(answer), answer.Body, err)}, true
	}
	return bootprobe.Outcome{RateLimit: limitSummary(answer), Until: until, Waited: waited, Detail: err.Error()}, true
}

// limitSummary is what an answer that refused a start's call for GitHub's rate limit says of the
// limit: its status and the rate-limit headers that decide a wait, as GitHub sent them ("" for
// each it did not send), as limitAttributes gives them on the default-branch read's lines.
func limitSummary(answer *githubrest.Answer) string {
	limit := answer.Limit
	return fmt.Sprintf("%d (Retry-After %q, X-RateLimit-Remaining %q, X-RateLimit-Reset %q, X-RateLimit-Resource %q)",
		answer.Status, limit.RetryAfter, limit.Remaining, limit.Reset, limit.Resource)
}

// bootLimit is GitHub's answer to an App call of the start that failed with err — the App logins
// read or the key proof, whose error carries the answer appauth read (appauth.AnswerError) — when
// that answer is GitHub's rate limit (answerLimit). How long GitHub asks the start to wait the
// start reads from the answer's headers at its own time (startWaits.wait).
func bootLimit(err error) (*githubrest.Answer, bool) {
	var refused *appauth.AnswerError
	if !errors.As(err, &refused) {
		return nil, false
	}
	if _, limited := answerLimit(refused.Answer); !limited {
		return nil, false
	}
	return refused.Answer, true
}

// rateLimitPolicy is how the start waits for GitHub's rate limit (dispatch://INFRA-2597/spec R4):
// Max, the longest one wait lasts, whatever GitHub names; Bound, how long after the start's first
// such wait every one of them ends, none ending at all when it is zero; and NoTime, the wait for a
// call's first refusal that names no time, doubled for each further one of the same call.
type rateLimitPolicy struct {
	Max, Bound, NoTime time.Duration
}

// startWaits is one start's waits for GitHub's rate limit on one start's bounds (their
// rateLimits) and their clock, which bootprobe.RunOn waits on too: the App logins read and then the
// key proof, which openWorkflow runs one after the other (wait). end is the start's end, zero
// until its first wait sets it Bound after that wait begins; noTime is the last wait each App call
// took for a refusal that named no time; and waited is the time the start has spent in its waits.
// bounds are the start's App-call bounds, whose attempt and retry the start's calls run on
// (appAttempt, appLoginsAtBoot, proveAppKeys).
type startWaits struct {
	bounds appCallBounds
	end    time.Time
	noTime map[string]time.Duration
	waited time.Duration
}

// newStartWaits is one start's waits on bounds.
func newStartWaits(bounds appCallBounds) *startWaits {
	return &startWaits{bounds: bounds, noTime: map[string]time.Duration{}}
}

// wait is the wait for GitHub's rate limit on the start's App call call (the logins read, the key
// proof), asked as soon as the call's attempt returned with answer, GitHub's refusal. Where GitHub
// named a time, the wait is the one its headers ask for at the bounds' clock's now
// (LimitHeaders.WaitAt) with at most Max; where it named none, NoTime for the call's first such
// refusal of the start and two times its wait before for each further one. It says until when, at
// the start's end at the latest, and the time the start has waited so far, this wait included
// (register); or, once now is at or past the start's end, ended, with no wait: the call then ends
// the start. GitHub's wait is read at now rather than taken from answer.RetryAfter, which
// githubrest read on the host's clock, so the wait, its until and the start's end are on one
// clock.
func (s *startWaits) wait(call string, answer *githubrest.Answer) (until time.Time, waited time.Duration, ended bool) {
	now := s.bounds.clock.Now()
	if !s.end.IsZero() && !now.Before(s.end) {
		return now, s.waited, true
	}
	wait, named := answer.Limit.WaitAt(now)
	wait = min(wait, s.bounds.rateLimits.Max)
	if !named {
		wait = s.bounds.rateLimits.NoTime
		if last, ok := s.noTime[call]; ok {
			wait = 2 * last
		}
		s.noTime[call] = wait
	}
	until, waited = s.register(now, now.Add(wait))
	return until, waited, false
}

// register counts a wait from begin until until, cut at the start's end, and says until and the
// time the start has waited so far: the sum of its waits, each cut at the end. The start's calls
// run one after the other, so no two of its waits overlap. The start's first wait sets its end,
// Bound after that wait begins.
func (s *startWaits) register(begin, until time.Time) (time.Time, time.Duration) {
	if s.end.IsZero() && s.bounds.rateLimits.Bound > 0 {
		s.end = begin.Add(s.bounds.rateLimits.Bound)
	}
	if !s.end.IsZero() && until.After(s.end) {
		until = s.end
	}
	s.waited += until.Sub(begin)
	return until, s.waited
}

// appLoginsAtBoot reads each App's bot login under its own JWT (appauth.Logins), which needs no
// installation, so a daemon serving no repository yet still knows the review App's login, as one
// attempt run again after a failure GitHub reports as its own trouble (appauth.TransientError) and
// after GitHub's rate limit, waited out on the start's waits (appAttempt); any other failure is
// refused at once. An attempt after one App's login was read reads only the other's, as the key
// proof skips an App it proved (proveAppKeys): in token mode each read of an App is a run of its
// token_command, which may wait on a person's approval of a grant.
//
// It returns the review App's login, which the engine reads every push and review against
// (workflow's byReviewApp): a review by that login decides a round only when its Legion footer
// names the session the reviewer's claim records (byReviewer) and the pull request's current head
// (RefusesRound), a push by it is recorded as the review App's, and the daemon reads such a
// review's whole body and never asks GitHub for its author's write access (reviewBody,
// reviewerCanWrite). Two Apps keep a review from coming from the account that wrote the change
// (config.GitHubApps), so one login for both roles is refused, unless the file sets
// github_apps.one_app_for_both_roles (oneAppForBothRoles). That is a test deployment's setting,
// for the Claude Code test deployment in a Legion pod whose secrets broker serves no review App:
// under it the one login is taken for both roles, every push and review of the one App is then
// read as the review App's, and two different logins are refused, naming the setting, since the
// loader took the file only for one App id. A review App that names no login is refused with or
// without the setting: an empty login is no one's (byReviewApp), so no review would ever be the
// reviewer's own.
func appLoginsAtBoot(ctx context.Context, apps appauth.Logins, oneAppForBothRoles bool, waits *startWaits, log *slog.Logger) (string, error) {
	const call = "GitHub App logins read"
	logins := map[appauth.AppRole]string{}
	err := bootprobe.RunOn(ctx, waits.bounds.clock, call, waits.bounds.retry, log, appAttempt(waits, call, func(ctx context.Context) error {
		for _, role := range appauth.Roles {
			if _, read := logins[role]; read {
				continue
			}
			login, err := apps.AppLogin(ctx, role)
			if err != nil {
				return err
			}
			logins[role] = login
		}
		return nil
	}))
	if err != nil {
		return "", err
	}
	review, implement := logins[appauth.Review], logins[appauth.Implement]
	switch {
	case !oneAppForBothRoles && (review == "" || review == implement):
		return "", fmt.Errorf("the review App names bot login %q and the implement App %q; the workflow needs two different Apps", review, implement)
	case oneAppForBothRoles && review == "":
		return "", fmt.Errorf("the review App names no bot login (the implement App names %q): github_apps.one_app_for_both_roles takes one login for both roles, never none, since the engine tells the reviewer's reviews by it", implement)
	case oneAppForBothRoles && review != implement:
		return "", fmt.Errorf("github_apps.one_app_for_both_roles is true, but the review App names bot login %q and the implement App %q: the setting runs one App in both roles", review, implement)
	}
	return review, nil
}

// proveAppKeys proves each role App's key with GitHub's App-level read of its installations
// (appauth.OwnerInstallations.InstalledOwners: GET /app/installations under the App's JWT, or, for
// an App on token_command, the command's release of every installation), one App after the other,
// both reads as one attempt run again after a failure GitHub reports as its own trouble
// (appauth.TransientError), with a pending command spending no attempt (appAttempt): the two Apps
// share one retry budget, so the boot spends at most the start's retry on GitHub's trouble however the
// failures fall between them, and an attempt after one App's read answered reads only the other's.
// GitHub's rate limit on either read spends no attempt either: it is waited out on the start's
// waits until the time GitHub names (appAttempt), and a read GitHub still refuses for it once
// those waits have reached the start's end stops the boot, naming the call, the time waited,
// GitHub's answer and the App (limitOutcome). Any other failure stops the boot with a refusal that
// names the App. A key GitHub takes is the whole proof: an App with no installation boots, and one
// WARN line names it, since a project works in each repository both role Apps reach and an
// operator may install an App after the daemon is up. The owners each read answers are recorded
// as the boot's read of that App's installations (appauth.Installed.RecordProof) once both are
// proved, so every launch's addressing names its App's own owners from the first launch on
// (plan.appOwners). That read is kept apart from a bundle's: the drift check never compares a pod
// against it (appauth.GitHubDirs), since no mint has run at boot to say which of those owners a
// bundle leaves out. Nothing of the boot mints a token for an owner.
func proveAppKeys(ctx context.Context, apps appauth.OwnerInstallations, installed *appauth.Installed, waits *startWaits, log *slog.Logger) error {
	const call = "GitHub App key proof"
	owners := make(map[appauth.AppRole][]string, len(appauth.Roles))
	err := bootprobe.RunOn(ctx, waits.bounds.clock, call, waits.bounds.retry, log, appAttempt(waits, call, func(ctx context.Context) error {
		for _, role := range appauth.Roles {
			if _, proved := owners[role]; proved {
				continue
			}
			read, err := apps.InstalledOwners(ctx, role)
			if err != nil {
				return fmt.Errorf("prove the %s App's key by reading its installations: %w", role, err)
			}
			owners[role] = read
		}
		return nil
	}))
	if err != nil {
		return err
	}
	for _, role := range appauth.Roles {
		installed.RecordProof(role, owners[role])
		if len(owners[role]) == 0 {
			log.Warn("workflow: a GitHub App is installed on no account, so its role reaches no repository until an account installs it",
				"app", string(role))
			continue
		}
		log.Info("legion workflow proved a GitHub App's key", "app", string(role), "installedOn", owners[role])
	}
	return nil
}

// openWorkflow opens the workflow in the order a refusal names its cause: the configuration, the
// Apps' logins, the proof of each App's key (proveAppKeys, which records the owners each App is
// installed on into installed), the records and the pool, the boot's own record, in one
// transaction with the reset of the project's design gates where an earlier release booted since
// this release's last boot (recordBoot), the fill of any record written before the record
// carried its repository (backfillRepositories, which leaves a record it cannot fill for the
// refresher), then the deployment's design-gate steps queued for the project's Dispatch row
// (queueGatedStepsPublish) and the recorded gate of every issue Dispatch has not closed queued
// for its own, with a seed for each step that waits on an ancestor's request
// (queueRecordedGatesPublish). The key proof under the App's JWT mints no token for an owner. It
// reads GitHub for a repository only to fill a record that lacks its repository columns, one read
// per such record bounded by the read attempt bound (repositoryReadBounds.attempt, backfillRead),
// which mints the token that read needs, a read that fails leaving the record for the refresher;
// the preparation of the
// repositories the records name is the refresher's first job, once the API serves
// (prepareAtStart), beside the boot, so no other read of GitHub for a repository here can stop or
// slow the boot. The boot's one-time rename pass, which runs after this (renameAtBoot), reads
// GitHub for a configured pair only while a stored row still names the pair's `from`.
//
// dispatchTransport presents the Dispatch credential boot settled (dispatchCredential): the bearer
// dispatch_token_file names, or the daemon's own broker token under dispatch_token_broker. Every
// Dispatch call of the workflow goes through it.
//
// hookPrompts are the words boot read for every hook whose `prompt_file` names a file, by hook
// name (readBoot): the engine is given each hook's words, never a path.
//
// pacer is the daemon's one wake pacer as the engine's catch-ups reach it (run builds it, before
// this and before supervision, whose launches wait in the same two queues): the catch-up a start
// writes in place of a launch joins its second queue (workflow's claimReady, catchUpPacing), and
// nil while the operator paces nothing, which is the engine's reading of the pacing off — the
// catch-up is then due at once, as it always was.
//
// release is the build the daemon's Dispatch client names itself by (dispatch.Release); empty names
// none.
//
// clock is the daemon's one clock (the machines', overrides.clock), which the engine and this
// runtime's idle, wake and stuck passes read (workflowRuntime.now); production passes the wall
// clock.
//
// source is the random source every `random` experiment is drawn with (overrides.experimentSource):
// the engine holds it, and the admission draws with the engine's (workflow.Engine's
// ExperimentSource). nil is the engine's own, experiment.CryptoSource.
//
// appCalls are the start's App-call bounds (overrides.appCalls): nil, in production, is
// productionAppCalls.
func openWorkflow(ctx context.Context, cfg config.Config, st *store.Store, projectID string, dispatchTransport http.RoundTripper, hookPrompts map[string]string, repos *repositories, installed *appauth.Installed, log *slog.Logger, suppliedTokens appauth.Source, githubAPI string, pacer *wakepace.Pacer, release string, clock func() time.Time, source func(uint64) (uint64, error), appCalls *appCallBounds) (opened *workflowRuntime, _ error) {
	if cfg.DispatchURL == "" {
		return nil, nil
	}
	// The steps below are the boot's and run one after another, so they share one hold mark for
	// the pool (store.WithTransactionTracking): the repository backfill and the two publications
	// it queues are refused a second connection taken under one of their own transactions
	// (store.ErrNestedAcquire) instead of waiting for a boot that can no longer finish.
	ctx = store.WithTransactionTracking(ctx)
	log.Info("legion workflow boot stage", "stage", "config")
	tokens := suppliedTokens
	var owned *appauth.Manager
	var rates *rateReader
	if tokens == nil {
		// Every call the daemon makes to GitHub with an installation token counts on that
		// installation (countingTokens): the manager's own and every workflow read's, all through
		// the process's REST client. The rate reading logs the counts beside GitHub's own counters.
		// The manager mints at the same GitHub root as the workflow reads (empty is
		// api.github.com).
		var counter *githubrate.Counter
		owned, counter = countingTokens(cfg.GitHubApps, githubAPI, log)
		tokens = owned
		rates = newRateReader(owned, counter, cfg.GitHubApps, cfg.Project, githubAPI, log)
	}
	// The process runs one workflow, which owns the REST client's transport and the manager it
	// made. A boot that fails before returning the workflow gives the transport back and closes
	// the manager, so neither the counter nor a token_command outlives the failed boot.
	ownsTransport := owned != nil
	defer func() {
		if opened != nil {
			return
		}
		if owned != nil {
			owned.Close()
		}
		if ownsTransport {
			githubrest.SetTransport(nil)
		}
	}()
	installs, ok := tokens.(appauth.Installations)
	if !ok {
		return nil, fmt.Errorf("the GitHub App token source answers no App installation on a repository, which the daemon reads both role Apps' installations on each repository it works with")
	}
	logins, ok := tokens.(appauth.Logins)
	if !ok {
		return nil, fmt.Errorf("the GitHub App token source answers no App login, which the workflow judges pushes and reviews by")
	}
	forget, ok := tokens.(appauth.Forgetter)
	if !ok {
		return nil, fmt.Errorf("the GitHub App token source cannot drop a token GitHub refused, which a review's reads mint again")
	}
	client := daemonDispatchClient(cfg, dispatchTransport, release, log)
	w := &workflowRuntime{
		tokens: tokens, apps: tokens, forget: forget, installs: installs, dispatch: client, repositories: repos,
		grants: credential.New(nil), projectID: projectID, dispatchProject: cfg.Project, stateDir: cfg.StateDir, log: log,
		failed:     make(chan error, 1),
		rereadWake: make(chan struct{}, 1), recoverWake: make(chan struct{}, 1), heardWake: make(chan struct{}, 1),
		heldWake: make(chan struct{}, 1), liveWake: make(chan struct{}, 1), followWake: make(chan struct{}, 1),
		readied: newWakeSet[claim.Token](), handedOff: newWakeSetBy(compareTaskReads), mergeStates: newWakeSet[string](),
		mergeStateRunning: map[string]*mergeStateRun{}, baseWake: newWakeSet[string](), etags: githubrest.NewETags(etagBytes),
		controllerWake: cfg.ControllerWakeInterval, githubAPI: githubAPI, now: clock, graphQLShare: cfg.GitHubGraphQLShare, appCalls: appCalls,
		defaultBranches: newDefaultBranches(tokens, repos, githubAPI, defaultBranchTTL, time.Now),
		rates:           rates, ownsTransport: ownsTransport,
	}
	// A read of a default branch GitHub's rate limit refuses, answered from the branch held, is
	// logged and read again once the limit has passed, wherever it is made.
	w.defaultBranches.onHold = w.heldThroughLimit
	log.Info("legion workflow boot stage", "stage", "appauth")
	// One policy and one clock for every wait of the start for GitHub's rate limit: the App logins
	// read, then the key proof (appCallBounds.rateLimits).
	waits := newStartWaits(w.callBounds())
	reviewAppLogin, err := appLoginsAtBoot(ctx, logins, cfg.GitHubApps.OneAppForBothRoles, waits, log)
	if err != nil {
		return nil, err
	}
	if err := proveAppKeys(ctx, tokens, installed, waits, log); err != nil {
		return nil, err
	}
	// The database is shared by every project's daemon: the workflow reads this project's issues.
	// The rows the workflow writes through these records wake the outbox's lanes (projectRecords),
	// through the runtime, since the outbox itself is built later (attach), and each write that can
	// change the live records asks the refresher to read them again at its commit (wakeLive). The
	// record store is kept beside the scoped records for the switch that turns its state events on
	// (publishRecordStates).
	w.catchUps = &catchUpPacing{ctx: ctx, pool: st.Pool(), pacer: pacer, now: clock, wake: w.wakeOutbox, log: log}
	w.recordStore = record.NewStore()
	w.records = projectRecords{Store: w.recordStore, project: cfg.Project, wake: w.wakeOutbox, live: w.wakeLive, log: log, catchUps: w.catchUps}
	w.pool = st.Pool()
	engineCfg := engineConfig(cfg, reviewAppLogin, hookPrompts)
	// The engine reads and writes the pod tables of the idle release through the store's own
	// view of this project (store.Store.PodRecordsOf), which derives the claim token's spelling
	// of the project the tables are keyed by.
	if engineCfg.Pods, err = st.PodRecordsOf(cfg.Project); err != nil {
		return nil, err
	}
	engineCfg.Repositories, engineCfg.NoteUnread = w, w.noteUnread
	engineCfg.ReadMergeState, engineCfg.HearRepository = w.queueMergeState, w.hearRecorded
	engineCfg.FollowIssue = w.requestFollowOf
	engineCfg.ReadBaseMergeStates = w.queueBaseMergeStates
	engineCfg.StepAgent = w.stepAgent
	engineCfg.ReadTotals = w.readTotals
	// The one wake the engine causes is the catch-up a start writes in place of a launch
	// (workflow's claimReady), and it is paced with the launches it stands among, in the one
	// pacer run built for both lanes. A deployment that paces nothing gives the engine no hold at
	// all, which is the pacing off: the engine then writes that catch-up due at once, as it
	// always did.
	if pacer != nil {
		engineCfg.HoldCatchUp = w.catchUps.hold
	}
	engineCfg.MessageMarked = w.messageMarked
	engineCfg.PublishRoleHolders = w.enqueueRoleHolders
	// The engine stamps its deadlines on the daemon's one clock, which the machines and this
	// runtime's passes read too (dispatch://INFRA-3759).
	engineCfg.Clock = clock
	engineCfg.ExperimentSource = source
	// The status repair asks these locks whether a sign_off or a close_root is under way on an
	// issue, which the API's routes and the outbox's status rows share (issueLocks).
	w.issueLocks = &issuelock.Locks{}
	engineCfg.IssueLocks = w.issueLocks
	w.engine = workflow.New(w.records, engineCfg, log)
	w.admission = workflowAdmission(w.records, w.engine, cfg, clock, log)
	// The tick's slots reading counts a holder `stopped` for a claim nothing will wake, judged as
	// `legion state` judges it (workflow.Stranded), and a released claim is judged by the wakes
	// of its released pod, which only the store of this daemon holds (strandedReleaseWakes).
	releaseToken, err := claim.ProjectToken(cfg.Project)
	if err != nil {
		return nil, err
	}
	w.admission.UseReleasedWakes(func(ctx context.Context, tx pgx.Tx, claims []supervise.Claim) ([]workflow.ReleasedWake, error) {
		return strandedReleaseWakes(ctx, st, tx, releaseToken, claims, clock().UTC())
	})
	// Every admission pass that judges the block reports the next linger deadline it reads, and
	// the daemon's one timer for it runs a pass then (wakeAtLingerDeadlines, which run starts). A
	// pass reports only with the state events on, which the boot turns on after this.
	w.lingerWake = newLingerWake()
	w.admission.UseLingerWake(w.lingerWake.arm)
	w.useRankWake()
	// The chain and why its order is load-bearing are admit.Handlers'. Neither decider could write
	// the mirror row itself: the engine returns early on an event whose sequence or status it has
	// already seen (Engine.dispatchIssue), which is exactly the blocked-by-only edit the mirror
	// exists for, and admission runs second in any case.
	w.handlers, w.reviewAppLogin = admit.Handlers(w.records, cfg.Project, w.engine, w.admission), reviewAppLogin
	w.gatedSteps = cfg.Gates.Steps()
	// The boot records itself, with the reset after an earlier release's boot, before its first
	// write of a record and before any fact (recordBoot). A step after it that fails stamps the row
	// it recorded, as the runtime's stop does on a failure after openWorkflow returns
	// (stampRecordedBoot).
	if err := w.recordBoot(ctx, st); err != nil {
		return nil, err
	}
	defer func() {
		if opened == nil {
			w.stampRecordedBoot()
		}
	}()
	// The boot writes through the bare records, so it asks for no follow of a record it fills:
	// backfillRepositories says why.
	left, err := backfillRepositories(ctx, w.pool, w.records, w.dispatch, cfg.Project, cfg.StateDir, w.defaultBranches, cfg.RepositoryRenames, w.reads(), log)
	if err != nil {
		return nil, err
	}
	w.backfillPending.Store(left)
	if err := w.queueGatedStepsPublish(ctx); err != nil {
		return nil, err
	}
	if err := w.queueRecordedGatesPublish(ctx); err != nil {
		return nil, err
	}
	if err := w.queueRoleHoldersPublish(ctx); err != nil {
		return nil, err
	}
	if cfg.DispatchTokenBroker {
		w.putProjectController, w.controllerP0 = client.PutProjectController, cfg.ControllerP0
		st.PublishProjectController(projectID, w.enqueueProjectController)
		if err := st.AdvanceControllerPublication(ctx, projectID); err != nil {
			return nil, fmt.Errorf("queue the controller publication at boot: %w", err)
		}
	}
	return w, nil
}

// useRankWake lets a committed admission ask wake the reader without blocking the pass.
func (w *workflowRuntime) useRankWake() {
	w.rankWake = make(chan struct{}, 1)
	w.admission.UseRankReads(func() {
		select {
		case w.rankWake <- struct{}{}:
		default:
		}
	})
}

// recordBoot writes this boot's daemon_boot row and its marker (store.Store.RecordWorkflowBoot),
// and in the same transaction, before those rows, the boot's reset after an earlier release's boot
// (record.ResetGatesAfterEarlierRelease, dispatch://INFRA-6065 R2): where the project's newest
// earlier boot has no marker, an earlier release, or this release without the workflow, booted
// since this release's last boot with it, and the reset puts the design gates of the project's
// issues in version mode, ending no basis and telling nothing, and queues the gate seed of each
// registered step of each tree in the workflow, whose verdict then tells each change from the
// standing version mode reads. openWorkflow runs it before the boot's first write of a record and
// before any fact: the repository backfill, the publications and seeds queued after it, the open
// of the uncounted runs, the reconcile, the catch-up and the consumers all come after it, and so
// do the daemon's port, its supervision and the image probe. The boot and the reset commit
// together, so a boot that fails after this leaves its marked row, which it stamps as it returns
// (stampRecordedBoot), and the next boot resets nothing over rows this release wrote since; and
// run takes over the id written here (takeBoot) rather than recording a second row. A boot that
// cannot write it fails, as the publications after it do.
func (w *workflowRuntime) recordBoot(ctx context.Context, st *store.Store) error {
	var reset record.GateReset
	startedAt := time.Now().UTC()
	id, err := st.RecordWorkflowBoot(ctx, w.dispatchProject, startedAt, func(ctx context.Context, tx pgx.Tx) error {
		var err error
		reset, err = record.ResetGatesAfterEarlierRelease(ctx, tx, w.records, w.dispatchProject, w.gatedSteps, startedAt)
		return err
	})
	if err != nil {
		return err
	}
	w.bootRecord, w.bootStore = id, st
	if reset.EarlierBoot != 0 {
		w.log.Info("legion workflow boot found that an earlier release, or this release without the workflow, booted since this release's last boot with it, and put the project's design gates in version mode",
			"earlierBoot", reset.EarlierBoot, "boot", id, "rowsReset", reset.Rows, "gateSeeds", reset.Seeds)
	}
	return nil
}

// takeBoot hands run this boot's daemon_boot row (recordBoot) once nothing between the record and
// the daemon's own stop returns: run stamps the row at that stop, so the runtime no longer does.
func (w *workflowRuntime) takeBoot() int64 {
	id := w.bootRecord
	w.bootRecord = 0
	return id
}

// stampRecordedBoot stamps the end of this boot's daemon_boot row (stampBoot) while the runtime
// still answers for it: a boot that returns after recordBoot and before run took the row over
// (takeBoot), whether a step of openWorkflow after the record, its port, its supervision, the
// image probe or its readiness probes refused it or a stop ended it there. It stamps the row once,
// and logs a stamp the store refuses, since the boot is returning already.
func (w *workflowRuntime) stampRecordedBoot() {
	id := w.bootRecord
	if id == 0 {
		return
	}
	w.bootRecord = 0
	if err := stampBoot(context.Background(), w.bootStore, id); err != nil {
		w.log.Error("legion daemon could not stamp the end of the boot it recorded", "project", w.dispatchProject, "boot", id, "error", err)
	}
}

// queueGatedStepsPublish queues the deployment's design-gate steps for the project's Dispatch
// row. The boot queues it rather than writing it, so a Dispatch that is down or has not got the
// route refuses no boot; the outbox's first sweep after attach runs the row.
//
// It queues at every boot, because the daemon stores no list it last published: the route writes
// only a difference (`gated_steps is distinct from`), so a boot on an unchanged list touches no
// row and appends no event. A row of the kind still in the outbox is replaced rather than left
// standing (EnqueueGatedSteps), so the queued row always carries this boot's list: the row can
// have waited there since a boot on a list the operator has changed since, and a restart loop
// still queues no second row.
func (w *workflowRuntime) queueGatedStepsPublish(ctx context.Context) error {
	publish := record.GatedStepsPublish{Project: w.dispatchProject, Steps: w.gatedSteps}
	if err := store.Transact(ctx, w.pool, func(ctx context.Context, tx pgx.Tx) error {
		return w.records.EnqueueGatedSteps(ctx, tx, publish, time.Now().UTC())
	}); err != nil {
		return fmt.Errorf("queue the gated-steps publish of %s: %w", w.dispatchProject, err)
	}
	return nil
}

// enqueueProjectController runs at boot and inside each controller mint or registration.
func (w *workflowRuntime) enqueueProjectController(ctx context.Context, tx pgx.Tx) error {
	return w.records.EnqueueProjectController(ctx, tx, w.dispatchProject, time.Now().UTC())
}

// queueRecordedGatesPublish queues one design-gates publication for each recorded issue that
// holds a gate and that Dispatch does not show as done. Every gate of this deployment was written
// before the kind existed, so nothing has published any of them: without this pass Dispatch would
// learn an issue's documents only once something moved that set again, which for a tree already
// waiting on its approval is never. A boot that cannot write the rows fails the boot, as the
// project's gated-steps publication does.
//
// A done issue is left out, by the read itself (record.GatedIssues): Dispatch names a gate while
// its issue is not done there (api.supersededApprovalGates), so a done issue's set is the one set
// Dispatch would never name, and a closed issue never comes back. An issue in `triage`, `icebox`
// or `backlog` is published, since Dispatch names its gate as it names a running one, and its tree
// answers for it the moment a person brings it back. The status read is dispatch_status, what
// Dispatch last showed, rather than status, which is what the daemon means by the issue.
//
// It queues at every boot, as the project's list does, because the daemon keeps no record of what
// it last published, so each boot does cost Dispatch one write for every live gated issue: the
// enqueue's payload comparison (EnqueueDesignGates) matches only a row still waiting in the
// outbox, and a row the lane has delivered is gone. What it buys is a restart loop, where the
// rows of the boot before are still pending and a second boot queues no row beside them. A boot
// costs the record two queries — the issues to publish, then their gates — and one enqueue each.
// The lane is woken on commit (projectRecords), which before attach reaches nothing: the outbox's
// first sweep runs whatever this pass left.
//
// Each set says which of its rows hold their tree under this boot's steps (record.GateDocuments),
// so a boot on a `gates.design` the operator has changed since corrects what Dispatch holds, and
// a row still pending from an older daemon, whose set says nothing of it, takes this boot's set
// in its place (the enqueue writes a payload that differs).
//
// The same pass over the gates it holds queues one pending-basis seed (record.PendingBasisSeed)
// for each step of the project that waits, closed, on an ancestor's approval request
// (record.DesignGate.PendingOnBasis), whatever phase its root stands in, since the boot's catch-up
// reads no root in a phase of its tree (record.CatchesUp) and the ancestor's events may have come while
// the daemon was down or been dropped: each seed reads Dispatch's state of the ancestor's document
// and issue (readBasis), which the workflow judges by its one verdict (workflow's judgeBasisRead),
// so the person's approval of the version opens the step and a changes request, a newer version,
// the request's close or the ancestor's leave ends its wait (dispatch://INFRA-3320, R1). The seeds
// carry their roots' generations, which the pass reads once (record.ReadIssuesAndTreeRoots, the
// read the gate seeds below share) where any step waits so or any gate reads closed, and not at all
// otherwise, and run on each root's lifecycle lane once the outbox attaches. An issue Dispatch
// shows done is left out by the read (record.GatedIssues), as its gates are left out of the
// publication. A restart loop that queues a second seed beside one still waiting costs one more
// read of Dispatch: the seed's fact is the step, the request, the registration it reads for and
// what the read found, so it applies once.
//
// It queues as well one gate seed (record.GateSeed) for each registered step of a gated document
// that reads closed (record.GateOpen false), carried copies and steps pending on an ancestor's
// request among them, of each issue whose tree's root is in the workflow (record.InWorkflow), so
// a verdict the intake lost is read again from Dispatch (R2 of dispatch://INFRA-6065). A boot
// after an earlier release's boot has queued the seed of every registered step already, open or
// closed (recordBoot), and this queues none beside one still
// pending. A gate open on the record is read before the starts it holds (the outbox's
// designGateStandsInDispatch), and a step no person approves (record.TakesStep) holds nothing.
// Which closed steps get a seed is the rule the reset's seeds follow too (record.EnqueueGateSeeds).
// The seeds read their issues' generations, and their roots' records, in the same read as the
// pending-basis seeds (record.ReadIssuesAndTreeRoots), and a seed still pending from the boot
// before is that read, so a restart loop queues none beside it (record.EnqueueGateSeed).
func (w *workflowRuntime) queueRecordedGatesPublish(ctx context.Context) error {
	now := time.Now().UTC()
	queued, seeded := 0, 0
	if err := store.Transact(ctx, w.pool, func(ctx context.Context, tx pgx.Tx) error {
		live, err := w.records.GatedIssues(ctx, tx, w.dispatchProject)
		if err != nil {
			return err
		}
		gates, err := w.records.Gates(ctx, tx, live)
		if err != nil {
			return err
		}
		var pending, closed []record.DesignGate
		var keys []string
		for _, issue := range live {
			publish := record.DesignGatesPublish{Issue: issue, Gates: record.GateDocuments(w.gatedSteps, gates[issue])}
			if err := w.records.EnqueueDesignGates(ctx, tx, publish, now); err != nil {
				return err
			}
			for _, gate := range gates[issue] {
				wanted := false
				if gate.PendingOnBasis() {
					pending, wanted = append(pending, gate), true
				}
				if !record.GateOpen(gate) {
					closed, wanted = append(closed, gate), true
				}
				if wanted {
					keys = append(keys, issue)
				}
			}
		}
		if len(keys) == 0 {
			return nil
		}
		issues, err := record.ReadIssuesAndTreeRoots(ctx, tx, w.records, w.dispatchProject, keys)
		if err != nil {
			return err
		}
		generations := make(map[string]uint64, len(issues))
		for key, issue := range issues {
			generations[key] = issue.Generation
		}
		if queued, err = w.queueBasisSeeds(ctx, tx, pending, generations, now); err != nil {
			return err
		}
		seeded, err = record.EnqueueGateSeeds(ctx, tx, w.records, w.gatedSteps, closed, issues, now)
		return err
	}); err != nil {
		return fmt.Errorf("queue the recorded design-gates publications, pending-basis seeds and gate seeds of %s: %w", w.dispatchProject, err)
	}
	if queued > 0 {
		w.log.Info("legion workflow boot queued a pending-basis seed for each step waiting on an ancestor's request", "steps", queued)
	}
	if seeded > 0 {
		w.log.Info("legion workflow boot queued a gate seed for each closed step of a gated document in a tree in the workflow", "steps", seeded)
	}
	return nil
}

// queueBasisSeeds queues, in tx, the seed that reads Dispatch again for each of gates that rests
// on an ancestor's document: a pending-basis seed (record.PendingBasisSeedOf) for a step that waits,
// closed, on the ancestor's open approval request, which the person's approval opens and a changes
// request, a newer version or the request's close ends; and a gate seed (record.GateSeed) at the
// step's latest version for a step that stands open on the ancestor's approval, which reads the
// root's own document as ever and the ancestor's reviews of the version the basis names, so a
// changes request on it reaches the root's architect and the step stays open. Each seed carries
// its root's generation (generations); a gate whose issue has none
// there, or that rests on nothing, is left out. It answers how many seeds it queued. The boot
// hands it the steps that wait on a request (queueRecordedGatesPublish), and the controller tick
// every step that rests on an issue of another project (queueBasisSeedsOfOtherProjects).
func (w *workflowRuntime) queueBasisSeeds(ctx context.Context, tx pgx.Tx, gates []record.DesignGate, generations map[string]uint64, now time.Time) (int, error) {
	queued := 0
	for _, gate := range gates {
		generation, recorded := generations[gate.Issue]
		if !recorded {
			continue
		}
		seed, ok := basisSeedOf(gate, generation)
		if !ok {
			continue
		}
		row, err := record.NewOutboxRow(gate.Issue, seed, now)
		if err != nil {
			return queued, err
		}
		if err := w.records.Enqueue(ctx, tx, row); err != nil {
			return queued, err
		}
		queued++
	}
	return queued, nil
}

// basisSeedOf is the seed queueBasisSeeds queues for gate in its root's generation: a
// pending-basis seed for a step that waits on an ancestor's request, a gate seed at the step's
// latest version for one that stands open on an ancestor's approval, and false for one that rests
// on nothing.
func basisSeedOf(gate record.DesignGate, generation uint64) (record.OutboxPayload, bool) {
	switch {
	case gate.PendingOnBasis():
		return record.PendingBasisSeedOf(gate, generation), true
	case gate.OnBasis():
		return record.GateSeed{ArtifactID: gate.ArtifactID, Step: gate.Step.OrSpec(), Version: gate.LatestVersion, Generation: generation}, true
	default:
		return nil, false
	}
}

// queueBasisSeedsOfOtherProjects is the controller tick's read of every step of the project that
// rests on, or waits on, an issue of another project (record.Store.GatesOnBasisOfOtherProjects):
// the daemon drops every event of another project's issue, so nothing else tells such a step that
// the person approved the version it waits on or asked for changes on the version it stands open
// on. It queues one seed for each (queueBasisSeeds), so a pending step opens, and a changes request
// reaches the root's architect, within one controller wake interval, as a blocker of another
// project's close does (readObserved). It queues none for a step a seed of its kind still in the
// outbox reads (record.Store.QueuedSeedSteps), as one waiting out its backoff while Dispatch is
// down does, so the rows do not pile up on the roots' lanes, and none for a root out of the
// workflow or whose tree lingers (record.Stopped), whose tree runs nothing a seed could open or
// tell: its leave ended its steps' waits, and a re-admission keeps nothing of a basis. A read that
// fails is logged, and the next tick reads again.
func (w *workflowRuntime) queueBasisSeedsOfOtherProjects(ctx context.Context) {
	now := time.Now().UTC()
	queued := 0
	if err := store.Transact(ctx, w.pool, func(ctx context.Context, tx pgx.Tx) error {
		gates, err := w.records.GatesOnBasisOfOtherProjects(ctx, tx, w.dispatchProject)
		if err != nil || len(gates) == 0 {
			return err
		}
		keys := make([]string, 0, len(gates))
		for _, gate := range gates {
			keys = append(keys, gate.Issue)
		}
		roots, err := w.records.IssuesOf(ctx, tx, w.dispatchProject, slices.Compact(keys))
		if err != nil {
			return err
		}
		generations := make(map[string]uint64, len(roots))
		for _, root := range roots {
			if !record.Stopped(root) {
				generations[root.Key] = root.Generation
			}
		}
		seeding, err := w.records.QueuedSeedSteps(ctx, tx, w.dispatchProject)
		if err != nil {
			return err
		}
		gates = slices.DeleteFunc(gates, func(gate record.DesignGate) bool {
			seed, ok := basisSeedOf(gate, 0)
			if !ok {
				return false
			}
			_, seeded := seeding[record.SeedStep{Issue: gate.Issue, Kind: seed.OutboxKind(), Step: gate.Step.OrSpec()}]
			return seeded
		})
		queued, err = w.queueBasisSeeds(ctx, tx, gates, generations, now)
		return err
	}); err != nil {
		w.log.Warn("the controller tick could not queue the seeds of the steps resting on an issue of another project; the next tick reads them again", "error", err)
		return
	}
	if queued > 0 {
		w.log.Info("the controller tick queued a seed for each step resting on an issue of another project", "steps", queued)
	}
}

// roleHoldersPublishWindow is how far back the boot looks for a claim change that a release
// before this one made and did not publish (queueRoleHoldersPublish): a claim whose last write is
// older and that does not hold its role is not read. No plan gives the number a reason beyond
// bounding the boot's read. Each issue inside it costs the boot one outbox row and its lane one
// PUT, so a longer window costs a boot one more of each for every issue whose claims last changed
// inside the longer span.
const roleHoldersPublishWindow = 7 * 24 * time.Hour

// queueRoleHoldersPublish queues one role-holder publication for each issue of the project that has
// a claim that holds its role (supervise.HoldsRole), or a claim that changed in the last
// roleHoldersPublishWindow (RecentClaimIssues), in one transaction. Every claim write of this
// release that changes a holder queues its own publication in its own transaction (store's
// putClaim), so this pass recovers no change of this release. It publishes what a release that
// published nothing, or another set, left: a daemon that upgrades from such a release starts over
// sessions that Dispatch has never been told of, or, from a release that left a claim the idle
// release suspended out of the set, over such a claim whose role Dispatch no longer names, and a
// roll forward after a rollback to one finds the claims that release changed. A claim that release
// ended longer than roleHoldersPublishWindow before the roll forward stays listed on Dispatch
// until the next change of a claim on its issue. A boot that cannot write the rows fails the boot,
// as the design-gates pass does, and queueing rather than writing means a Dispatch that is down
// refuses no boot. The lane is woken on commit (enqueueRoleHolders), which before attach reaches
// nothing: the outbox's first sweep runs whatever this pass left.
func (w *workflowRuntime) queueRoleHoldersPublish(ctx context.Context) error {
	now := time.Now().UTC()
	if err := store.Transact(ctx, w.pool, func(ctx context.Context, tx pgx.Tx) error {
		issues, err := w.records.RecentClaimIssues(ctx, tx, w.dispatchProject, now.Add(-roleHoldersPublishWindow))
		if err != nil {
			return err
		}
		for _, issue := range issues {
			if err := w.enqueueRoleHolders(ctx, tx, issue, now); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		return fmt.Errorf("queue the role-holder publications of %s: %w", w.dispatchProject, err)
	}
	return nil
}

// roleHoldersChanged queues the publication of c's issue's role sessions for the ready route
// (api's Options.RoleHoldersChanged), before the claim takes a boot's or a role-regain's ready, in
// a transaction of its own, which owns the commit hook its write registers, so the board lane is
// woken once it commits; it queues none for an issue of another project (enqueueRoleHolders).
// An error is the route's to answer: it refuses the ready with 503, so no task goes first.
func (w *workflowRuntime) roleHoldersChanged(ctx context.Context, c supervise.Claim) error {
	if err := store.Transact(ctx, w.pool, func(ctx context.Context, tx pgx.Tx) error {
		return w.enqueueRoleHolders(ctx, tx, c.Issue, time.Now().UTC())
	}); err != nil {
		return fmt.Errorf("queue the role-holder publication of %s: %w", c.Issue, err)
	}
	return nil
}

// enqueueRoleHolders queues the publication of issue's role sessions in tx
// (store.EnqueueRoleHolders), and wakes the issue's board lane once tx commits, through the commit
// scope of ctx (store.Transact), which every caller opens. An issue of another project
// queues nothing and wakes nothing, since only that project's daemon runs a row keyed by its issue
// (claim.KeyOfProject). That is an ordinary path, not a fault: every ready of the operator's spawn
// of such an issue takes it, so it is passed over here, before the store, and logs nothing. The
// store's own refusal of such a key stands behind it for every other caller.
func (w *workflowRuntime) enqueueRoleHolders(ctx context.Context, tx pgx.Tx, issue string, nextAt time.Time) error {
	if !claim.KeyOfProject(w.dispatchProject, issue) {
		return nil
	}
	if _, err := store.EnqueueRoleHolders(ctx, tx, w.dispatchProject, issue, nextAt); err != nil {
		return err
	}
	store.OnCommit(ctx, func() { w.wakeRoleHolders(issue) })
	return nil
}

// wakeOutbox is the records' wake (projectRecords.wake): it reaches the outbox attach stored, and
// nothing before attach.
func (w *workflowRuntime) wakeOutbox(issue string, kind record.OutboxKind) {
	if r := w.outboxWake.Load(); r != nil {
		r.wake(issue, kind)
	}
}

// wakeRoleHolders wakes the board lane of issue, which runs the issue's role-holder publication:
// the wake the store calls once a claim write that queued the publication commits
// (store.Store.PublishRoleHolders), and the one enqueueRoleHolders registers.
func (w *workflowRuntime) wakeRoleHolders(issue string) {
	w.wakeOutbox(issue, record.OutboxKindRoleHoldersPublish)
}

// wakeClaimRelease wakes the claim lane of issue, which runs the release of the Dispatch claim a
// session the daemon left behind holds: the wake the store calls once a claim write that queued
// that release commits (store.Store.ReleaseLeftSessionClaims).
func (w *workflowRuntime) wakeClaimRelease(issue string) {
	w.wakeOutbox(issue, record.OutboxKindClaimRelease)
}

// stepAgent is the engine's read of the agent of a step where it writes the step's end, the one
// write of the record that names a session or a model (workflow.Config.StepAgent): the session the
// claim's machine published (supervise.Machine.View) and the model that answered last in that
// session (supervise.Machine.LastAnswer). It reaches the supervisor through the outbox attach
// stored, so a fact the boot applies before attach reads nothing, as does a claim this daemon does
// not supervise. It finds the machine without the supervisor's lock (supervisedMachine), since the
// engine reads here inside a fact's transaction, which holds the fact lock that a Create holding
// that lock waits on. Neither read of the machine waits on a decision in flight, so the engine's
// transaction may make them. The session is read on both sides of the model, and a model read while
// the session changed is left out, so the pair never names a model with a session it did not serve;
// the end is the record's one write of either, so that record then names no model.
//
// Both come from the agent's own frames, so each is held here to the form Dispatch holds a step's
// agent text to (steprecord.AgentTextHolds), and one outside it is left out of the record rather
// than sent: Dispatch would refuse the whole record over it, and a space or a newline in it would
// shift the columns of `dispatch steps` or forge a line of it.
//
// The session is named only while the claim holds it (plan E's t-e-54): a claim the boot could not
// suspend can record another claim's session, or one no claim holds, and its step's record would
// show that session as the one at work, as the role-holder publication would (RoleHolders,
// which leaves it out). The check only reads. It asks the machine first (Machine.Admits: no lock,
// no store call), and where the machine has not seen the answer, as after a restart, it reads
// claim_sessions in the fact's own transaction (record.SessionHeld), one select under a
// savepoint on the connection that already holds the fact lock: no store write, and no wait on
// another connection while that lock is held, where the store's hold (HoldSessions) would write
// through the pool. A read that fails names no session, and the record's end then names none.
func (w *workflowRuntime) stepAgent(ctx context.Context, tx pgx.Tx, token claim.Token) workflow.StepAgent {
	r := w.outboxWake.Load()
	if r == nil || r.supervisor == nil {
		return workflow.StepAgent{}
	}
	machine, ok := r.supervisor.supervisedMachine(token)
	if !ok {
		return workflow.StepAgent{}
	}
	view := machine.View()
	session := view.Session
	model := machine.LastAnswer().Model
	if machine.View().Session != session {
		model = ""
	}
	if session != "" && !machine.Admits(session, view.SessionFile) && !w.sessionHeld(ctx, tx, view.Claim) {
		session = ""
	}
	return workflow.StepAgent{Session: w.agentText(token, "session", session), Model: w.agentText(token, "model", model)}
}

// errTotalsBound is the cause that ends a fact's reads of its agents' totals at streamDrainBound
// (readTotals).
var errTotalsBound = errors.New("the read of an agent's calls ran out its bound")

// noTotalsLine is the message of the log line of a read of an agent's totals that gave none.
const noTotalsLine = "workflow: a read of an agent's calls gave no totals"

// readTotals is the engine's read, before a fact's transaction, of the totals of each live launch
// of agents (workflow.Config.ReadTotals). It reaches the supervisor through the outbox attach
// stored, so a fact the boot applies before attach reads nothing.
//
// A claim the daemon does not supervise, or whose machine records no process, is skipped. A launch
// with no connection fails at once. Every other launch is read on a goroutine of its own, and all
// of them share one context. The read's clock (totalsClock) ends that context at streamDrainBound,
// and the timer is stopped once every read has returned. So the whole fact waits at most that
// bound, however many agents it reads.
//
// A read answered by a launch other than the one the machine records is dropped. Each read that
// gives no totals writes one line at once, with its reason and how long it waited on the read's
// clock. Each answer is stamped with that clock's time. It answers the reads that gave totals.
func (w *workflowRuntime) readTotals(ctx context.Context, agents []claim.Token) workflow.FactReads {
	r := w.outboxWake.Load()
	if r == nil || r.supervisor == nil {
		return nil
	}
	clock := w.totalsClock
	if clock == nil {
		clock = supervise.RealClock{}
	}
	started := clock.Now()
	type launchRead struct {
		token      claim.Token
		generation uint64
		conn       runtime.Conn
		totals     runtime.LaunchTotals
		err        error
		at         time.Time
	}
	var launches []*launchRead
	for _, agent := range agents {
		machine, ok := r.supervisor.supervisedMachine(agent)
		if !ok {
			continue
		}
		view := machine.View()
		if view.Locator == nil {
			continue
		}
		conn, ok := r.supervisor.deps.Conns.Conn(agent)
		if !ok {
			w.logNoTotals(agent, view.Generation, "no connection", clock.Now().Sub(started))
			continue
		}
		launches = append(launches, &launchRead{token: agent, generation: view.Generation, conn: conn})
	}
	reads := workflow.FactReads{}
	if len(launches) > 0 {
		bounded, cancel := context.WithCancelCause(ctx)
		defer cancel(nil)
		bound := clock.AfterFunc(streamDrainBound, func() { cancel(errTotalsBound) })
		var read sync.WaitGroup
		for _, launch := range launches {
			read.Go(func() {
				launch.totals, launch.err = launch.conn.ModelTotals(bounded)
				launch.at = clock.Now()
			})
		}
		read.Wait()
		bound.Stop()
		for _, launch := range launches {
			switch {
			case launch.err != nil:
				w.logNoTotals(launch.token, launch.generation, totalsFailure(launch.err), launch.at.Sub(started))
			case launch.totals.Generation != launch.generation:
				w.logNoTotals(launch.token, launch.generation, "another launch answered", launch.at.Sub(started))
			default:
				reads[record.LaunchKey{Claim: launch.token, Generation: launch.generation}] = record.LaunchRead{Totals: launch.totals.Totals, At: launch.at}
			}
		}
	}
	if w.totalsRead != nil {
		w.totalsRead(agents, reads)
	}
	return reads
}

// totalsFailure is the reason a read of a launch's totals that failed with err gave none. A shim
// whose hello did not offer them does not count. A refusal names its words. A read its bound or its
// fact's own context ended had no answer within the bound. That holds for a write the bound cut,
// whose error wraps stream.ErrClosed too (stream's connWriter). Any other closed connection is no
// connection. Any other failed answer is a refusal naming the error.
func totalsFailure(err error) string {
	var refused *stream.RefusedError
	switch {
	case errors.Is(err, stream.ErrNoModelTotals):
		return "the shim does not count"
	case errors.As(err, &refused):
		return "refused: " + refused.Reason
	case errors.Is(err, errTotalsBound), errors.Is(err, context.Canceled), errors.Is(err, context.DeadlineExceeded):
		return "no answer within the bound"
	case errors.Is(err, stream.ErrClosed):
		return "no connection"
	}
	return "refused: " + err.Error()
}

// logNoTotals writes the line of a read of agent's launch at generation that gave no totals, for
// reason, after waited on the read's clock.
func (w *workflowRuntime) logNoTotals(agent claim.Token, generation uint64, reason string, waited time.Duration) {
	w.log.Info(noTotalsLine, "claim", string(agent), "generation", generation, "reason", reason, "waited", waited)
}

// sessionHeld is stepAgent's read of whether c holds the session it records, in the fact's
// transaction tx (record.SessionHeld); false for no transaction and for a read that failed, which
// is logged.
func (w *workflowRuntime) sessionHeld(ctx context.Context, tx pgx.Tx, c supervise.Claim) bool {
	if tx == nil {
		return false
	}
	held, err := record.SessionHeld(ctx, tx, c.Project, c.Token, c.Session, c.SessionFile)
	if err != nil {
		w.log.Warn("legion step record names no session: the read of whether its claim holds it failed", "claim", string(c.Token), "error", err)
	}
	return held
}

// agentText is text when it is in the form of a step's agent text (steprecord.AgentTextHolds), and
// "" when it is not, logged with its length and its first 256 bytes, quoted, so an operator can see
// what the record leaves out without the log carrying text of any length. The text comes from the
// agent's frames, so redact.Bytes reads it whole through the URL rule before the cut: a cut made
// first could end inside a URL's userinfo, before its "@", where the log's rule no longer finds it.
func (w *workflowRuntime) agentText(token claim.Token, field, text string) string {
	if text == "" || steprecord.AgentTextHolds(text) {
		return text
	}
	quoted, _ := redact.Bytes(text, 256)
	w.log.Warn("legion step record leaves out an agent's text outside its form", "claim", string(token), "field", field,
		"bytes", len(text), "text", strconv.Quote(quoted))
	return ""
}

// engineConfig is the workflow engine's configuration from the daemon's and the review App's bot
// login from its boot lease: its own project's production_check is the role that works the checks
// a merge opens (empty, it opens none), its own project's default steps are what an issue whose
// owner gives no plan runs, and its own project's declared experiments are what each issue the
// engine records is drawn for. hookPrompts are the words boot read for the hooks that name a file
// (readBoot), which engineHooks puts in the place of each such hook's path.
func engineConfig(cfg config.Config, reviewAppLogin string, hookPrompts map[string]string) workflow.Config {
	project := cfg.Projects[cfg.Project]
	return workflow.Config{
		Project: cfg.Project, Steps: cfg.Gates.Steps(), ReviewRoundCap: cfg.ReviewRoundCap,
		Linger: cfg.Linger, ProductionCheckBound: cfg.ProductionCheckBound, WorkerSilence: cfg.WorkerSilence,
		ProductionCheckRole: project.ProductionCheck,
		DefaultSteps:        project.RunsByDefault(),
		ReviewAppLogin:      reviewAppLogin,
		RepositoryRenames:   cfg.RepositoryRenames, Hooks: engineHooks(cfg.Hooks, hookPrompts),
		Experiments:  cfg.ExperimentsDeclared(),
		WorkspaceDir: engineWorkspaceDir(cfg),
	}
}

// workflowAdmission is the workflow's admission over records and engine, as openWorkflow builds it
// from cfg, on the daemon's one clock. The state's architect-stalled arms are this admission's
// reading (source.architectStalls), so the state fixtures build theirs with it too
// (TestTheStateFixturesAreTheDaemonsCompositionOfTheirSeeds).
func workflowAdmission(records record.Store, engine *workflow.Engine, cfg config.Config, clock func() time.Time, log *slog.Logger) *admit.Admission {
	admission := admit.New(records, engine, cfg.AdmissionCap, cfg.Project, log)
	// The admission stamps and measures on the same one clock as the engine, so the
	// architect-stalled arms the state serves are judged at the state's own instant.
	admission.UseClock(clock)
	// The project's declared experiments decide what each unit admission records is drawn for.
	// A project whose file writes neither the `memory` block nor an `experiments` key declares
	// the memory experiment all the same, at mode off, whose draw records each new tree at no
	// variant (config.Project.ExperimentsDeclared).
	admission.UseExperiments(cfg.ExperimentsDeclared())
	// `stalled_tree_notice_hours` is the bound the admission pass tells the controller a tree
	// has stopped at: the loader gives six hours to a file that names no key, so the pass
	// always runs under a number somebody chose.
	admission.UseStalledTreeNotice(cfg.StalledTreeNotice)
	// The bounds `worker_silence_minutes` and `worker_background_hours` set are what the tick's
	// silent list is read against (admit's UseWorkerSilence, config.Config.WorkerSilence and
	// config.Config.WorkerBackground).
	admission.UseWorkerSilence(cfg.WorkerSilence, cfg.WorkerBackground)
	// legion.yaml's P0 bound is the bound every pass admits under while no value set while the
	// daemon runs stands (admit's UseP0Bound, config.Config.AdmissionP0Bound).
	admission.UseP0Bound(cfg.AdmissionP0Bound)
	return admission
}

// engineWorkspaceDir is the directory the runtime cfg names starts an issue's role process in,
// which every task the engine composes names (workflow.Config.WorkspaceDir) and every send of a
// worker's task names again (workingCopy): for every role but the reviewer, each runtime's own
// function that places the workspace, sandbox.WorkspaceDir under Kubernetes and tmux.WorkspaceDir
// under the state directory under tmux; for the reviewer, its own clone of the issue
// (workspace.ReviewLocation) under the root each runtime keeps it under, sandbox.TreeRoot on the
// issue's volume and the state directory on the daemon's host, since the reviewer works there and
// no other role does. It is asked for the issue key, the repository it is handed and the role: at
// a composing the repository the issue's record holds and the phase's worker
// (workflow.WorkingCopy), and at a send the one the claim's process works
// (supervise.Claim.WorkingRepository), the zero Repository for a launch that named none, and the
// claim's role. A task on a branch of its own asks it for the name of its working copy,
// <KEY>.<part>, in place of the key: every role, the reviewer included, gets that name's directory
// beside the issue's workspace, in the same directory of workspaces (workspace.Location), because
// the reviewer's adoption of a task's branch takes that task's working copy in the issue's clone
// and nothing is built on the reviewer's own clone. A record that holds no repository, or one that
// does not parse, is not asked of the runtime: no launch of it reaches the runtime
// (specs.workerSpawnSpec refuses it), so its task names the branch alone. The runtime answers the
// zero Repository as its launch does: tmux places such a pane in `<state_dir>/workspaces/<issue>`,
// and the Sandbox runtime refuses it (workspace.Location). A repository the runtime refuses names
// no directory, and the task names the branch alone.
func engineWorkspaceDir(cfg config.Config) workflow.WorkspaceDir {
	root := cfg.StateDir
	place := func(repo ghrepo.Repository, issue string) (string, error) {
		return tmux.WorkspaceDir(cfg.StateDir, repo, issue)
	}
	if cfg.Runtime.Name == "kubernetes" {
		root, place = sandbox.TreeRoot, sandbox.WorkspaceDir
	}
	return func(key string, repo ghrepo.Repository, role claim.Role) string {
		dir, err := place(repo, key)
		_, part, ok := claim.BranchTask(claim.IssueBranch(key))
		if err == nil && role == claim.RoleReviewer && !repo.IsZero() && (!ok || part == "") {
			dir, err = workspace.ReviewLocation(root, repo, key)
		}
		if err != nil {
			return ""
		}
		return dir
	}
}

// engineHooks is the deployment's hooks as the engine runs them (workflow.Hook): each hook's own
// words, from the key where it wrote them and from prompts where it named a file instead, so the
// engine reads no file and holds no path. A deployment that configures no hook gets none.
func engineHooks(hooks []config.Hook, prompts map[string]string) []workflow.Hook {
	if len(hooks) == 0 {
		return nil
	}
	running := make([]workflow.Hook, 0, len(hooks))
	for _, hook := range hooks {
		words := hook.Prompt
		if hook.PromptFile != "" {
			words = prompts[hook.Name]
		}
		running = append(running, workflow.Hook{
			Name: hook.Name, On: hook.On, Moves: hook.Moves, Every: hook.Every,
			Roles: hook.Roles, Prompt: words,
		})
	}
	return running
}

// connect opens Envoy's JetStream and this project's durable consumers, so a missing
// notification stream refuses boot rather than leaving a daemon that reads no events. Boot runs it
// before reconcile, whose Dispatch listing covers only what precedes a consumer created now. It
// connects with nc, the credential readBoot chose (natsConnection): the daemon's service token
// through natsauth.ConnectService, which presents user service and the token the file holds at
// each CONNECT, tries a refused reconnect again rather than closing, and reports those refusals at
// most once a minute; else its seed, or no credential, through natsauth.Connect. Either way it logs
// what the server reports about the connection: every permission it refuses at error, every
// disconnect at warn and every reconnect at info (natsauth.LogEvents), under
// natsauth.ReconnectForever so a reconnect never gives up: a NATS outage mid-run never closes the
// connection for good. A failed attempt here closes whatever it opened and clears it, so a later
// call — this one retried after an unreachable NATS, or after the NATS auth service refused the
// service token (natsauth.Credential.WaitsOut) — starts clean rather than leaking the connection
// this one could not finish setting up. Close comes before natsauth.WithLastError on both failure
// paths, never after: WithLastError only looks once the connection reports itself closed, and
// Close does not clear what the connection last recorded.
func (w *workflowRuntime) connect(ctx context.Context, cfg config.Config, nc natsConnection) error {
	name := natsauth.ConnectionName("legion-daemon "+cfg.Project, cfg.Revision)
	options := []nats.Option{natsauth.LogEvents(w.log), natsauth.ReconnectForever()}
	var conn *nats.Conn
	var err error
	if nc.credential.Source() == natsauth.SourceServiceToken {
		file, setting, _ := nc.credential.ServiceToken()
		conn, err = natsauth.ConnectService(cfg.NatsURLs, file, setting, name, options...)
	} else {
		conn, err = natsauth.Connect(cfg.NatsURLs, nc.seed, name, options...)
	}
	if err != nil {
		return fmt.Errorf("connect Envoy NATS: %w", err)
	}
	w.conn.Store(conn)
	js, err := jetstream.New(conn)
	if err != nil {
		conn.Close()
		w.conn.Store(nil)
		return fmt.Errorf("open Envoy JetStream: %w", natsauth.WithLastError(err, conn))
	}
	w.log.Info("legion workflow boot stage", "stage", "intake")
	logIntakeHandlerLimit(ctx, w.log, cfg)
	heard, err := w.heardAtBoot(ctx)
	if err != nil {
		conn.Close()
		w.conn.Store(nil)
		return err
	}
	// servesNone is whether the live records the boot just read (heardAtBoot) name no repository,
	// as a fresh install's do: the daemon then serves none until an issue names one, and says so
	// once, at info, for an operator to read (dispatch://INFRA-4401 A2). It says it once the
	// consumers are open, so an attempt that fails after the read, whose next attempt reads the
	// records again, says nothing.
	servesNone := len(w.repositories.liveNames()) == 0
	// The give-up bound takes intake's production values (ConsumerSpec's defaults), and a give-up's
	// notice wakes its outbox lane through the records' own lane wake once it commits.
	w.consumers, err = intake.OpenConsumers(ctx, js, w.pool, intake.ConsumerSpec{
		Project: cfg.Project, Repositories: heard, Renames: cfg.RepositoryRenames,
		AckWait: cfg.WorkerRPCTimeout, NakDelay: time.Second, Logger: w.log,
		ReviewPermission: w.reviewerCanWrite, ReviewBody: w.reviewBody,
		PrepareRepository: w.prepareRepository, PrepareArtifact: w.prepareArtifact,
		WakeOutbox: w.wakeOutbox,
		RankWatch:  w.admission.RankWatch,
	})
	if err != nil {
		conn.Close()
		w.conn.Store(nil)
		return natsauth.WithLastError(err, conn)
	}
	if servesNone {
		w.log.Info("workflow: no live record of the project names a repository, so the daemon serves no repository until an issue names one",
			"project", cfg.Project)
	}
	w.bootID = fmt.Sprintf("%d", time.Now().UnixNano())
	return nil
}

// phaseHolds answers supervise's Deps.PhaseHolds from the issue record: a task carries the phase
// and the run (generation) it was queued for, so once the issue is in another phase, or on another
// run, a delivery still queued for that one is finished work and is dropped rather than sent. The
// phase is compared, not the role that works it: one role runs several phases — the implementer
// runs implementing and retro, and the role the project's `production_check` named at the open
// (record.ProductionCheck.Role) runs each look of the check — and a task written for the first is
// not the work of the third. The run is compared because a re-admission can restart the issue in the phase
// it stood in: an operator suspension keeps a claim's queued task (supervise's settle), so without
// it the operator's resume would send the run that is over's task into the new run, ahead of the
// new run's own. A task of no run (generation 0) is held to its phase alone. A task that carries a
// phase entry (Delivery.Entry) is held to it as well: one of an entry below the one its role's
// phases row stands at now is work a later entry has superseded, so it is dropped, which closes the
// window between the outbox's start fence and the delivery.
//
// A delivery of no phase holds here. Only the workflow names one, so an operator's delivery made
// by hand through the API is not dropped for the phase its issue is in: the operator asked for
// it, was answered 200, and dropping it would make the work silently not happen. An architect's
// task belongs to no phase and names none for the same reason. This predicate is not the only
// way a delivery ends: a suspension retires an unconfirmed one that names a phase, the phase it
// is ending (supervise's settle).
//
// Nothing else on the delivery would answer this: the id is rotated by a prompt retry, and the
// task text is the workflow's prose. The phase is typed data, persisted with the delivery, and no
// path rewrites it.
//
// A claim on an issue the daemon does not record holds too. The workflow never deletes an issue,
// so there is no record only for a claim the workflow never made — the operator's own spawn, whose
// issue key need not be an issue key at all. The comparison itself is record.PhaseHolds, which a
// test that wires this answer without a daemon calls too.
//
// One task holds although its issue has left its phase: a task of the retro phase of run g while
// the retro after the close of run g that was running at the close is open (record.RunRetro, its
// Entry set), read with the issue in the same read. The close keeps that retro's turn and sends it
// no task of its own (workflow's retroAtClose, P4 of dispatch://INFRA-5602), so this task is the
// retro's whole work: one the claim holds and no turn has taken yet, its claim booting after a
// resume, queued behind a turn of the agent's own or in a send's backoff, and one a provider error
// took back from the turn that had it, which goes again on the ladder. Dropped, it would leave the
// retro to end at its bound with no rating; held, its turn's completion is the retro's report
// (api's servedRetroRun, on the record's entry). A retro the close started instead (Entry 0) is
// sent its own task of no phase, and the retro phase's task stays dropped, so the agent is not
// handed the retro twice.
//
// A marked merger (supervise.Claim.SignOffMarked) is held to its work's entry too, read in the same
// transaction (signOffEntryHolds): a task or a launch of merging it holds while the issue has moved
// back out of merging and entered it again, signed off or not, is of no work its mark was written
// for, so it is judged left at its admission and at the release of a parked launch.
func (w *workflowRuntime) phaseHolds(ctx context.Context, c supervise.Claim, d supervise.Delivery) (bool, error) {
	var issue *record.Issue
	var retro *record.RunRetro
	var rows []record.PhaseRow
	signOffHolds := true
	if err := store.TransactWith(ctx, w.pool, pgx.TxOptions{AccessMode: pgx.ReadOnly}, func(ctx context.Context, tx pgx.Tx) error {
		var err error
		if issue, err = w.records.Issue(ctx, tx, c.Issue); err != nil || issue == nil {
			return err
		}
		if d.Phase == phase.Retro && d.Generation > 0 && !record.PhaseHolds(issue, d.Phase, d.Generation) {
			if retro, err = w.records.RunRetro(ctx, tx, c.Issue, d.Generation); err != nil {
				return err
			}
		}
		if d.Entry > 0 && d.Phase != "" {
			rows, err = w.records.Phases(ctx, tx, c.Issue)
		}
		if err == nil && c.Role == claim.RoleMerger && d.Phase == phase.Merging && c.SignOffMarked() {
			signOffHolds, err = signOffEntryHolds(ctx, w.records, tx, *issue, c.SignOffMarkEntry)
		}
		return err
	}); err != nil {
		return false, fmt.Errorf("read %s for the phase of its task: %w", c.Issue, err)
	}
	if retro != nil && retro.Open() && retro.Entry > 0 {
		return true, nil
	}
	if !record.PhaseHolds(issue, d.Phase, d.Generation) || !signOffHolds {
		return false, nil
	}
	// A task of an entry its role has left is dropped rather than sent, the rule the outbox's start
	// fence judges a start of that entry by (entryHolds), under the same guard the fence reads it at
	// (the outbox's start): only a task that carries an entry and names a phase is held to it, where
	// the phases rows read above name the role's entry now. It closes the window between that fence's
	// read and the delivery: a move that raises the entry between them leaves the task dropped.
	if d.Entry > 0 && d.Phase != "" && !entryHolds(d.Entry, record.PhaseRowOf(rows, c.Role).Entry) {
		return false, nil
	}
	return true, nil
}

// signOffEntryHolds is whether the merger of issue, read in tx, still stands on entry, given in the
// issue's generation: the entry of the merger's start a sign-off mark was written for
// (supervise.Claim.SignOffMarkEntry). A move back out of merging and each later entry into it
// leave it.
func signOffEntryHolds(ctx context.Context, records record.Store, tx pgx.Tx, issue record.Issue, entry int64) (bool, error) {
	rows, err := records.Phases(ctx, tx, issue.Key)
	if err != nil {
		return false, err
	}
	merger := record.PhaseRowOf(rows, claim.RoleMerger)
	return entry != 0 && merger.Entry == entry && merger.Given.Entry == entry && merger.Given.Generation == issue.Generation, nil
}

// lookHolds answers supervise's Deps.LookHolds from the issue and production check records in one
// read-only transaction: a look's task holds only while the check is open, it is the check look
// names, look is its current look and is open, the issue is out of the workflow, and lookID is
// non-empty and matches the check's current look id (record.ReadLookHolds, record.LookHolds).
func (w *workflowRuntime) lookHolds(ctx context.Context, key string, look supervise.CheckLook, lookID string) (bool, error) {
	var holds bool
	if err := store.TransactWith(ctx, w.pool, pgx.TxOptions{AccessMode: pgx.ReadOnly}, func(ctx context.Context, tx pgx.Tx) error {
		var err error
		holds, err = record.ReadLookHolds(ctx, w.records, tx, key, look, lookID)
		return err
	}); err != nil {
		return false, fmt.Errorf("read %s for the production check look of its task: %w", key, err)
	}
	return holds, nil
}

// retroWakeHolds answers supervise's Deps.RetroWakeHolds from the record: whether the tree root
// key, whose architect's claim holds the task of a retro's wake, still takes that wake
// (workflow.RetroWakeStands, the rule the outbox's start of the wake is fenced on too), at this
// daemon's clock. A root the record does not hold holds the task, as phaseHolds holds a task of an
// issue it does not record.
func (w *workflowRuntime) retroWakeHolds(ctx context.Context, key string) (bool, error) {
	stands := true
	if err := store.TransactWith(ctx, w.pool, pgx.TxOptions{AccessMode: pgx.ReadOnly}, func(ctx context.Context, tx pgx.Tx) error {
		root, err := w.records.Issue(ctx, tx, key)
		if err != nil || root == nil {
			return err
		}
		why, err := workflow.RetroWakeStands(ctx, w.records, tx, *root, w.clockNow())
		stands = why == ""
		return err
	}); err != nil {
		return false, fmt.Errorf("read whether the tree of %s takes a retro's wake: %w", key, err)
	}
	return stands, nil
}

// retroAfterCloseHolds answers supervise's Deps.RetroAfterCloseHolds from the record, in one
// read-only transaction: whether the retro Legion runs as a task of no phase, after the close of
// key or beside its merge, on the run the claim's held task names, is still open
// (record.RunRetro.Open), and the issue takes its task (record.RetroTaskHolds). A todo that takes
// the issue into a new run and a next change's start (workflow's EndOpenRetro, with its cause) and
// the merger's return out of merging (workflow's endRetroAtReturn) each end the retro as stopped
// and stop no claim of the issue, so a
// retro task still waiting on the retro's agent is dropped here rather than sent; a retro its
// report or its bound ended has nothing left to ask either. A run of which the record holds no
// retro is none open, as the outbox's fence of the retro's start reads it (retroHolds). An issue
// the record does not hold holds the task, as phaseHolds holds a task of an issue it does not
// record.
func (w *workflowRuntime) retroAfterCloseHolds(ctx context.Context, key string, run supervise.RetroRun) (bool, error) {
	open := true
	if err := store.TransactWith(ctx, w.pool, pgx.TxOptions{AccessMode: pgx.ReadOnly}, func(ctx context.Context, tx pgx.Tx) error {
		issue, err := w.records.Issue(ctx, tx, key)
		if err != nil || issue == nil {
			return err
		}
		retro, err := w.records.RunRetro(ctx, tx, key, uint64(run))
		open = retro != nil && retro.Open() && record.RetroTaskHolds(*issue, uint64(run))
		return err
	}); err != nil {
		return false, fmt.Errorf("read whether the retro of no phase, after the close or beside the merge, of run %d of %s is open: %w", run, key, err)
	}
	return open, nil
}

// phaseRole answers supervise's Deps.PhaseRole from the issue record: the worker of key's first
// step that takes work (record.Issue.FirstOpenStep, which reads the running steps with the issue),
// which the pod start gate puts first among the starts no request
// raised — deaths, a roles container's restart, a pod an update round replaced
// (dispatch://INFRA-5297/spec R3). An issue in a phase the architect works (admitted, accepting)
// has no phase worker, so the order falls back to claim.Roles there, and so does an issue the
// daemon does not record, which has no phase: the answer is "" for both, as it is for an issue no
// step of which takes work. The gate orders one role first, so of several running steps the first
// in task id order is its.
func (w *workflowRuntime) phaseRole(ctx context.Context, key string) (claim.Role, error) {
	issue, err := w.recordedIssue(ctx, key)
	if err != nil {
		return "", fmt.Errorf("read %s for the role of its phase: %w", key, err)
	}
	if issue == nil {
		return "", nil
	}
	if open, ok := issue.FirstOpenStep(); ok {
		return open.Role, nil
	}
	return "", nil
}

// rootHears answers supervise's Deps.RootHears from the issue record: a root architect's task of a
// run names no phase, so no phase ever drops it, and it waits on the claim until that claim next
// runs — which a park, a hand back to `todo` or a linger can put generations later. The decisions
// such a task names are held by its delivery and told when the turn that takes it starts
// (store's holdKeptDecisions, tellKeptDecisions), so sending it while the tree has nobody to act on
// it would spend a person's decision on an architect no run of the root owns. The answer is the
// workflow's one reading of that question
// (workflow.ArchitectHears), which the hand-over of a released decision reads too, in a short
// read-only transaction of its own: a root that hears is one that is its tree's root, runs, does
// not linger and does not wait in `todo` for its slot.
//
// A claim on an issue the daemon does not record hears, as it holds for the phase: there is no
// record only for a claim the workflow never made.
func (w *workflowRuntime) rootHears(ctx context.Context, c supervise.Claim, _ supervise.Delivery) (bool, error) {
	var hears bool
	if err := store.TransactWith(ctx, w.pool, pgx.TxOptions{AccessMode: pgx.ReadOnly}, func(ctx context.Context, tx pgx.Tx) error {
		root, err := w.records.Issue(ctx, tx, c.Tree)
		if err != nil || root == nil {
			hears = err == nil
			return err
		}
		hears, err = workflow.ArchitectHears(ctx, tx, w.records, *root, w.gatedSteps)
		return err
	}); err != nil {
		return false, fmt.Errorf("read whether the root of %s has an architect to hear its task: %w", c.Tree, err)
	}
	return hears, nil
}

// rootTask answers supervise's Deps.RootTask: what a root architect's held task of a run says now,
// at the moment it is about to be sent. Such a task names the decisions a person made while nobody
// in the root's tree could hear them, and holds those rows on its own delivery until the turn that
// takes it confirms (the claim store's putDelivery, 20261101163106_parked_decisions). An issue it names can
// have left this tree while the task waited — a child a linger handed to Legion, a parked child a
// person's todo orphaned, a grandchild handed over beside its parent — and the tree it stands in
// now is the one that owes the person an answer, not this one.
//
// So this is where such a decision is dropped from the task, in one write: the rows whose issue
// has left the claim's tree lose this delivery's hold (record.Store.ReleaseHeldDecisions), which
// leaves each KEPT for its own tree to name, and the architect of each tree they are now owed to
// is written a fresh catch-up naming them at once, exactly as a hand-over writes one
// (workflow.Engine.CatchUpTheTreesOwed). The decisions whose issue the record still shows in this tree
// stay, in the order the task named them, and the text is written again from them by the wording
// the start that queued the task used (workflow.KeptDecisionsTask), behind the root's own first
// task where the task carried it (workflow.NarrowRootTask). An issue the record does not hold is
// kept rather than dropped: a person's decision is never lost, and this answer drops one only
// where the record says another tree is owed it. The start task names the roots that rest on the
// root's approval apart from its decisions (workflow.ArchitectStart.Resting, dispatch://INFRA-3320
// R8), so a task written again names them again, as the record shows them now
// (workflow.ArchitectStartOf, workflow.NarrowRootTask), and a task left naming no decision still
// names them. A task left naming nothing at all is retired rather than sent, and its delivery's
// write releases whatever it still held.
//
// A task that also carries news of the approved design (supervise.Delivery.News: since #3711 a
// root architect's entry start carries the kept decisions and the news it is owed) is narrowed in
// the start's own text, the one the news follows (record.DeliveryNews.Task), and the narrowed text
// and the news are rendered again by the one render every task of news goes through
// (narrowedNews, designNews, renderNews). So the news it carries is exactly what its text names,
// and no later send renders the text the start wrote, which still names the released decision.
//
// It is the machine that asks, because the machine owns the pending delivery: the hand-over that
// moved the issue commits in a transaction of its own, with no lock on this claim, and a task
// rewritten there would be overwritten by the machine's next write of what memory still held. The
// write here serializes with every fact (intake.SerializeFacts), since it writes the catch-up a
// ready would write, and takes no lock of the daemon's: the machine asks it holding its own.
//
// A resume task of a root a person answered (supervise.Delivery.Resume) is written here as well,
// and at every send of it, not where it was queued: the wait it answers is decoded from the
// delivery, and the gate and the ask mirror are read in this answer's own transaction, so the text
// says how the document stands at this send (resumeTaskNow). The news such a task carries follows
// that text, rendered again after it by the one render (narrowedNews), so its news is what the
// resume text the agent reads is sent with, and no send carries the news under the empty text the
// start queued. A held task a daemon of an earlier release queued carries no such mark, and is
// sent as the text it holds.
//
// Every kept decision and kept approval the task still names is asked again at this send, against
// the gates as the record holds them now (workflow.SupersedingApproval): one that is no longer the
// person's word — a changes request a later approval answered, or an approval a later approval
// replaced or a later changes request cleared — would tell or ask them what they have since
// decided otherwise, so the sentence is dropped (workflow.KeptDecisionsTask), and the row of such a
// decision is deleted in the same write (workflow.ForgetSuperseded). A kept approval the step's
// gate holds while the step stands open is dropped and its row deleted the same way, whichever
// approval opened the step: the person's own, or an ancestor's, beside which the gate keeps the
// person's apart (record.DesignGate.KeptPerson). Nothing is owed for an approval the gate held
// while the step stood open, so no later send asks the architect to request approval again.
//
// A kept approval that the told standing alone withholds (workflow.KeptApprovalWithheld: it still
// stands and the step's gate does not stand open, but the step was told open and a newer version
// owes its digest) is dropped from the task as well, and nothing has ended its row: no later
// decision superseded it, and workflow.ForgetSuperseded forgot nothing. So the same write clears
// this delivery's hold on that row (record.Store.ReleaseHeldApproval), which leaves it KEPT, as a
// start or a ready that composes in that window leaves it (workflow.ParkedDecisionTask). The
// delivery's confirmation deletes every row the delivery holds, so it then deletes no row whose
// approval this task did not name, and once the owed digest reports the approval not current and
// the step is told closed, the next start or ready names it at the version the gate records
// then. No catch-up is written for it: it is owed to this tree still, and a catch-up composed in
// the window would withhold it as this send does. A kept approval that no longer stands is
// dropped while this delivery keeps its hold on that row, which the confirmation deletes.
//
// What stays is written again from the gates as they stand at this send
// (workflow.KeptDecisionsTask), and the task is rewritten wherever the held task does not carry
// that text as this send writes it, not only where an item was dropped: the kept approval's
// sentence names as the latest version the higher of the pair's and the one the step's gate
// records now, so a task held while a newer version was written names that version when it is
// sent, where the step is told closed then. A task that carries the text as this send writes it,
// and drops nothing, is answered with the bytes it holds.
func (w *workflowRuntime) rootTask(ctx context.Context, c supervise.Claim, d supervise.Delivery) (string, []byte, []byte, error) {
	if len(d.Resume) > 0 {
		task, err := w.resumeTaskNow(ctx, c, d)
		if err != nil {
			return "", nil, nil, err
		}
		task, news, err := w.narrowedNews(ctx, c, d, task)
		if err != nil {
			return "", nil, nil, err
		}
		return task, d.Kept, news, nil
	}
	if len(d.Kept) == 0 {
		return d.Task, d.Kept, d.News, nil
	}
	var named record.KeptDecisions
	if err := json.Unmarshal(d.Kept, &named); err != nil {
		return "", nil, nil, fmt.Errorf("decode what the task held for %s names: %w", c.Token, err)
	}
	var stays record.KeptDecisions
	// decided is the kept decisions' own text as this send writes it again
	// (workflow.KeptDecisionsTask). The record every rewrite of a recorded root reads
	// (workflow.NarrowRootTask): the tree's root as the record holds it at the narrowing, and what
	// its first task is derived from, read by the reader every start of a root architect reads it
	// through (workflow.ArchitectStartOf). Every such rewrite names the roots that rest on the
	// root's approval from it (its Resting), and one whose task is of an entry, and so carries the
	// first-task instruction, takes the first task's shape from it too. The reads are made only
	// where the task is rewritten (narrowed): a decision or the kept approval was dropped, or the
	// held task does not carry decided, as when the latest version the kept approval names moved.
	var decided string
	var narrowed bool
	var root *record.Issue
	var start workflow.ArchitectStart
	var left []record.DecisionMark
	if err := store.Transact(ctx, w.pool, func(ctx context.Context, tx pgx.Tx) error {
		if err := intake.SerializeFacts(ctx, tx); err != nil {
			return fmt.Errorf("serialize the narrowing with every fact: %w", err)
		}
		holds, err := w.records.HeldKeptRefs(ctx, tx, c.Token, d.ID)
		if err != nil {
			return err
		}
		stays, left, root = record.KeptDecisions{KeptApproval: named.KeptApproval}, nil, nil
		// A pair a task of an earlier release kept of its `decisions` step names a document no step
		// of this release records, so the rewrite names no approval, as the record's read of the pair
		// leaves it (record.Store.UnclaimedKept).
		// kept for one release: design-gate-rows
		if stays.Step != "" && !stays.Step.Valid() {
			stays.KeptApproval = record.KeptApproval{}
		}
		for _, mark := range named.Decisions {
			if !slices.Contains(holds, mark.Ref) {
				// The row this mark named is not this delivery's any more, and only these take a
				// row a delivery holds: a newer decision on the same reference replaced it, an
				// earlier send released it to the tree its issue moved to, or that tree's start or
				// catch-up claimed or told it once its issue left (this delivery's hold is void
				// there). Either way something else answers the person, and this task names it no
				// longer. What keeps the claim store's put-back (putBackARetakenConfirmation) to
				// its one case is that write's own reading — it puts a row back only where this
				// claim's confirmation told it and the machine is taking that confirmation back —
				// and not this narrowing, which runs at a send and so never at all for a task the
				// root cannot hear yet.
				continue
			}
			issue, err := w.records.Issue(ctx, tx, mark.Issue)
			if err != nil {
				return err
			}
			if issue != nil && issue.Tree != c.Tree {
				left = append(left, mark)
				continue
			}
			stays.Decisions = append(stays.Decisions, mark)
		}
		gates, err := workflow.ForgetSuperseded(ctx, tx, w.records, w.gatedSteps, c.Tree, stays)
		if err != nil {
			return err
		}
		decided, stays = workflow.KeptDecisionsTask(gates, w.gatedSteps, c.Tree, stays)
		// The told standing alone withholds the kept approval from this send, and nothing has ended
		// its row, so this delivery lets go of it: held on, the confirmation would delete a row
		// whose approval the task sent did not name.
		if workflow.KeptApprovalWithheld(gates, w.gatedSteps, c.Tree, named.KeptApproval) {
			if err := w.records.ReleaseHeldApproval(ctx, tx, c.Token, d.ID, c.Tree, named.KeptApproval); err != nil {
				return err
			}
		}
		narrowed = len(stays.Decisions) != len(named.Decisions) || stays.KeptApproval != named.KeptApproval ||
			!strings.Contains(d.Task, decided)
		if narrowed {
			if root, err = w.records.Issue(ctx, tx, c.Tree); err != nil {
				return err
			}
			if root != nil {
				if start, err = workflow.ArchitectStartOf(ctx, tx, w.records, w.gatedSteps, *root); err != nil {
					return err
				}
			}
		}
		if len(left) == 0 {
			return nil
		}
		trees, err := w.records.ReleaseHeldDecisions(ctx, tx, c.Token, d.ID, left)
		if err != nil {
			return err
		}
		return w.engine.CatchUpTheTreesOwed(ctx, tx, trees, time.Now().UTC())
	}); err != nil {
		return "", nil, nil, fmt.Errorf("read what the task held for %s still names of %s's tree: %w", c.Token, c.Tree, err)
	}
	if !narrowed {
		return d.Task, d.Kept, d.News, nil
	}
	// A task that carries the root's own first task keeps it: a decision leaving this tree, or one
	// that is no longer the person's word (workflow.SupersedingApproval), says nothing about whether
	// the tree has been taken up, and a rewrite from the decisions alone would hand a fresh
	// architect the empty task that instruction exists to replace. Which task carries it is the
	// entry the delivery is of, never the task's text (workflow.NarrowRootTask says why). A root
	// the record now shows past admitted under its own power is served no first task, so its
	// rewrite is the decisions' own and the resting roots; with no root recorded there is nothing
	// to write one from either, so the rewrite is the decisions' own alone there, as it always was.
	task := decided
	if root != nil {
		task = workflow.NarrowRootTask(start, d.Entry, decided)
	}
	if task == "" {
		return "", nil, nil, nil
	}
	// A task that names no decision now carries no kept record, which would have this delivery
	// hold what it no longer says: the write above forgot or released each row the task named and
	// this send dropped, but for the row of a kept approval that no longer stands.
	var kept []byte
	if len(stays.Decisions) > 0 || stays.Approved != 0 {
		var err error
		if kept, err = keptJSON(&stays); err != nil {
			return "", nil, nil, fmt.Errorf("encode what the task held for %s still names: %w", c.Token, err)
		}
	}
	task, news, err := w.narrowedNews(ctx, c, d, task)
	if err != nil {
		return "", nil, nil, err
	}
	return task, kept, news, nil
}

// narrowedNews is the narrowed text of d, a root architect's held task (rootTask), with the news
// d carries rendered after it: the news's own text (record.DeliveryNews.Task) becomes task, and the
// one render every task of news goes through (designNews) renders the two again, so the news it
// answers is exactly what the text it answers names. A task that carries no news is task alone.
func (w *workflowRuntime) narrowedNews(ctx context.Context, c supervise.Claim, d supervise.Delivery, task string) (string, []byte, error) {
	if len(d.News) == 0 {
		return task, nil, nil
	}
	carried, err := heldNews(c, d.News)
	if err != nil {
		return "", nil, err
	}
	carried.Task = task
	narrowed := d
	if narrowed.News, err = json.Marshal(carried); err != nil {
		return "", nil, fmt.Errorf("encode the news the narrowed task held for %s carries: %w", c.Token, err)
	}
	narrowed.Task = task
	return w.designNews(ctx, c, narrowed)
}

// resumeTaskNow is the resume task delivery d carries the wait of (supervise.Delivery.Resume),
// written from the record as it stands now: the root's gates and its ask mirror rows, read in one
// transaction, rendered by the one rule (workflow.ResumeAwaitedRootTask), which asks of every
// review it names, a changes request or an approval, whether it is still the person's word
// (workflow.SupersedingApproval), and of every approval request whether the gate's approval
// answered it. A read that fails returns its error, as the kept-decisions answer above does: the
// machine sends nothing then, and the next trigger asks again.
func (w *workflowRuntime) resumeTaskNow(ctx context.Context, c supervise.Claim, d supervise.Delivery) (string, error) {
	var waiting record.Awaiting
	if err := json.Unmarshal(d.Resume, &waiting); err != nil {
		return "", fmt.Errorf("decode the wait the resume task of %s answers: %w", c.Token, err)
	}
	var task string
	if err := store.TransactWith(ctx, w.pool, pgx.TxOptions{AccessMode: pgx.ReadOnly}, func(ctx context.Context, tx pgx.Tx) error {
		var err error
		task, err = workflow.ResumeAwaitedRootTask(ctx, tx, w.records, c.Tree, waiting, w.gatedSteps)
		return err
	}); err != nil {
		return "", fmt.Errorf("read how the gate of %s stands for its resume task: %w", c.Tree, err)
	}
	return task, nil
}

// resumeJSON encodes the wait a resume start answers for the delivery to carry and the claim
// store to persist (supervise.Delivery.Resume). A start that is no resume carries nothing.
func resumeJSON(waiting *record.Awaiting) ([]byte, error) {
	if waiting == nil {
		return nil, nil
	}
	encoded, err := json.Marshal(waiting)
	if err != nil {
		return nil, fmt.Errorf("encode the wait a resume task answers: %w", err)
	}
	return encoded, nil
}

// workingCopy answers supervise's Deps.WorkingCopy: a worker's held task, a phase's or a retro's of
// no phase, after the close or beside the merge (workflow's retroTask opens with the same line),
// with its working copy line written again at the moment it is about to be sent, from the
// repository the process it goes to works (supervise.Claim.WorkingRepository), which the launch
// that started that process recorded: the repository its pod was built from, or that of its spec
// where its place names none.
// The engine composed the line from the issue's record when the start was written, and the task
// is kept as composed (record.PhaseRow.EntryTask, the claim's pending delivery, an outbox row
// waiting for its lane) until a send. A correction of the issue's repository
// (record.Store.CorrectIssueRepository) moves that record at once, before or after the composing,
// and the process only at its next launch: a tmux pane goes on in the workspace of the repository
// the issue left until it is launched again, and nothing makes the new repository's workspace
// before that launch; a pod goes on in its clone until its update round replaces it. So the line
// names the workspace the agent that reads it is in, and a relaunch moves it. The agent is told
// the work moved by the correction sentences in the addressing of each launch after the
// correction (addressingFragment), not by this line: a process launched before the correction
// gets neither until its next launch. The line is the engine's, written under the directory the
// runtime gives that repository (workflow.Engine.WorkingCopyAtSend, engineWorkspaceDir), and for a
// launch that named none under the directory it gives the zero Repository: a tmux pane's
// `<state_dir>/workspaces/<issue>`, and none under Kubernetes, whose line names the branch alone.
//
// A task that carries news of the approved design (supervise.Delivery.News) holds the start's own
// text twice: in its text and in the news, which every send renders the text from again
// (designNews, record.DeliveryNews.Task). Both are written again, so the next render says what
// this send does. Where the line already names that workspace, the bytes the delivery carries
// are answered unchanged.
//
// A claim that records no working repository keeps the task as it is: one that records no
// process, and one whose process an earlier release launched, which recorded none, so the line
// stays as the task was composed until this release launches that claim. A held news the answer
// cannot decode returns its error: the machine sends nothing then, and a later trigger that asks
// of the same held news gets the same error, since nothing here reads a record that could change.
func (w *workflowRuntime) workingCopy(_ context.Context, c supervise.Claim, d supervise.Delivery) (string, []byte, error) {
	if c.WorkingRepository == nil {
		return d.Task, d.News, nil
	}
	task := w.engine.WorkingCopyAtSend(d.Task, c.Issue, *c.WorkingRepository, c.Role)
	if len(d.News) == 0 {
		return task, d.News, nil
	}
	carried, err := heldNews(c, d.News)
	if err != nil {
		return "", nil, err
	}
	own := w.engine.WorkingCopyAtSend(carried.Task, c.Issue, *c.WorkingRepository, c.Role)
	if own == carried.Task {
		return task, d.News, nil
	}
	carried.Task = own
	news, err := json.Marshal(carried)
	if err != nil {
		return "", nil, fmt.Errorf("encode the news the task held for %s carries: %w", c.Token, err)
	}
	return task, news, nil
}

// treeClosable answers supervise's Deps.TreeClosable: a tree a workflow issue backs closes when
// its linger expires, never on an operator's close of its root claim. The machine asks it where
// the close is decided rather than a round trip before it, for the operator's own close and for a
// refused stop of the tree's root, whose refusal then names that close. The workflow's linger
// close is never asked: it holds that same issue record, so asking would refuse exactly the
// closes the workflow is entitled to make. It is not a lock on what it reads: admission and the
// engine commit issue records in their own transactions and take no machine lock, so one can
// still land between this answer and the retire.
func (w *workflowRuntime) treeClosable(ctx context.Context, c supervise.Claim) (bool, error) {
	issue, err := w.recordedIssue(ctx, c.Tree)
	if err != nil {
		return false, fmt.Errorf("read whether a workflow issue backs tree %s: %w", c.Tree, err)
	}
	return issue == nil, nil
}

// recordedIssue reads one issue in a transaction of its own, which is what both supervisor
// predicates need: the machine asks them while holding its own lock, and neither answer may take
// a lock of the daemon's.
func (w *workflowRuntime) recordedIssue(ctx context.Context, key string) (*record.Issue, error) {
	var issue *record.Issue
	err := store.TransactWith(ctx, w.pool, pgx.TxOptions{AccessMode: pgx.ReadOnly}, func(ctx context.Context, tx pgx.Tx) error {
		var err error
		issue, err = w.records.Issue(ctx, tx, key)
		return err
	})
	return issue, err
}

// reconcile takes Dispatch's bounded boot read to admission. Only admission acts on a snapshot:
// a move a human made while the daemon was down carries its own event, which the durable stream
// consumer still holds and delivers with the actor that made it, so nothing here re-derives one.
// The listing is read first, then the notification stream's own current position (target), then
// the Dispatch consumer's own: a message published between the listing and target would land in
// the listing but go uncounted by target, and reading the consumer's position last catches it up
// as far as this call can before deciding what a record behind target must still wait for.
//
// The listing reads every status, not only the workflow's own (todo through retro): Dispatch
// already returns its complete project list in one call (HTTPClient.ListIssues filters it
// client-side, at no extra request cost), and a key currently out of that window — moved to
// backlog, or never past triage — while the daemon was down still needs to be held exactly like
// one still in it, so a replayed event that predates the move it fell out on cannot be admitted
// before the move's own event ever arrives.
func (w *workflowRuntime) reconcile(ctx context.Context) error {
	issues, err := w.dispatch.ListIssues(ctx, w.dispatchProject, nil)
	if err != nil {
		return fmt.Errorf("list Dispatch issues for admission: %w", err)
	}
	refused, leftOut, err := w.reconcileListing(ctx, issues, nil, true)
	if err != nil {
		return err
	}
	// The issues the listing left out on a read of the write of their listed status that failed on
	// Dispatch's side are read again once the boot is over (retryListedWritesOnce).
	w.oweListedWrites(leftOut)
	// The boot's listing is read before the catch-up, the API and the consumers apply any fact, so
	// no applied fact should be newer than it and it should refuse no summary (reconcileListing).
	// A summary it did refuse leaves its issue unrecorded until that issue's next event or the next
	// boot, so each one is said at Info, naming the issue.
	if len(refused) != 0 {
		w.log.Info("workflow: the boot's listing was older than an issue fact the daemon had applied for these issues, so it recorded nothing of them; each waits for its next event or the next boot",
			"issues", refused)
	}
	return nil
}

// reconcileListing applies issues, a Dispatch listing of the project, as reconcile says: the
// boot's whole listing (keep nil, boot set, which also holds the roots the boot's catch-up reads
// out of admission's decision and refills the project's rows of the copy of Dispatch's issues
// where its mark asks for it), or a recovery's (recoverRepositories) or a pass's of the retry after
// the boot (retryListedWritesOnce), scoped to the summaries keep keeps, judged against every
// record, while every summary of the listing is still the walk each chain is read up. Once it
// commits it answers the keys admission found older than an issue fact of theirs the daemon
// applied and so recorded nothing from (admit's Reconcile), for a recovery to keep in the scope of
// its next pass. The boot's listing finds none: it is read after every fact the daemon applied
// before it starts, and before the consumers apply any. It answers too each recorded issue it left
// out of admission on a read of the write of its listed status that failed on Dispatch's side
// (listedWriteLeftOut), with what the retry after the boot owes it, for the boot's reconcile and
// the retry to owe it (oweListedWrites); a recovery's listing takes no recorded issue, so it
// leaves none out.
func (w *workflowRuntime) reconcileListing(ctx context.Context, issues []dispatch.IssueSummary, keep func(records map[string]*record.Issue, summary dispatch.IssueSummary) bool, boot bool) ([]string, map[string]listedWriteOwed, error) {
	// The transaction performs no I/O: what admission reads of a listed issue's repository, the
	// Dispatch chain above a todo issue's parent, and who set the label of a labelled triage root
	// the workflow does not record, are read now, up one walk over the whole listing
	// (listingAncestry); each listed issue's fact carries that chain, or that setter, to admission.
	// The records are what say which arm a summary takes, and what keep judges a summary against,
	// so they are read with that walk once for the whole listing, before any summary is judged.
	var records map[string]*record.Issue
	var walk ancestry
	var err error
	if keep != nil || len(issues) > 0 {
		if records, walk, err = w.listingAncestry(ctx, issues); err != nil {
			return nil, nil, err
		}
	}
	scope := make([]dispatch.IssueSummary, 0, len(issues))
	listed := make([]intake.DispatchIssue, 0, len(issues))
	// leftOut is each recorded issue this listing leaves out of admission on a failed read of the
	// write of its listed status (listedWriteLeftOut), with what the retry after the boot owes it
	// once the listing commits.
	leftOut := map[string]listedWriteOwed{}
	for _, summary := range issues {
		if keep != nil && !keep(records, summary) {
			continue
		}
		// Every kept summary is in scope, an issue left out of admission's decision below too:
		// scope feeds the copy of Dispatch's issues, the claims the boot releases, and the boot
		// refill's check of which keys the listing holds.
		scope = append(scope, summary)
		fact := intake.ListedIssue(summary)
		labelledTriageRoot := fact.LabelledTriageRoot()
		switch {
		// Every recorded issue of the listing is prepared, whatever its status, and so is every
		// todo: admission's reconcile has the engine follow Dispatch's resolution for each issue it
		// holds a record of (admit's applySummary, workflow.Engine.ApplyRepositoryChange), and a
		// correction writes only what a preparation read of GitHub for it. The boot's listing
		// reads GitHub for no repository, so its preparation of a recorded issue Dispatch moved
		// asks for the follow after the boot instead (prepareRecorded), which reads it; a
		// recovery's listing takes no recorded issue, and the retry after the boot
		// (retryListedWritesOnce) takes only the recorded issues a listing left out, whose preparation
		// reads GitHub as an event's does. An unrecorded todo is what admission records, from the
		// repository this reads for it. Only a todo that queues under its parent takes an ancestry
		// (intake.DispatchIssue.QueuesUnderParent), so an issue of any other status gains none: it
		// gains the repository read alone.
		case records[summary.Key] != nil || fact.Status == "todo":
			prepared, err := w.prepareListed(ctx, records, walk, fact, boot)
			if err != nil {
				return nil, nil, fmt.Errorf("prepare the repository of %s for admission: %w", summary.Key, err)
			}
			// What the preparation read: the chain it walked, and what GitHub answered for the
			// repository the issue resolves to, which this listing's own apply acts on: its
			// refusal and the refusal's kind (intake.DispatchIssue.RepositoryRefusal,
			// RepositoryRefusalKind), which refuses an unrecorded issue and leaves a recorded
			// one's change onto that repository waiting on its record, and, for a recorded issue
			// moved onto one, the read its correction writes (intake.DispatchIssue.RepositoryRead).
			// The boot's own listing reads GitHub for no repository, so a recorded issue's fact
			// carries no read there and its change applies nothing until the follow after it. A
			// recorded issue's fact carries the repository its record held at the preparation
			// too (intake.DispatchIssue.PreparedAgainst), which its correction is applied against.
			fact.Ancestry, fact.RepositoryRead = prepared.Ancestry, prepared.RepositoryRead
			fact.RepositoryRefusal, fact.RepositoryRefusalKind = prepared.RepositoryRefusal, prepared.RepositoryRefusalKind
			fact.PreparedAgainst = prepared.PreparedAgainst
			// The listing carries no write id, so a recorded issue's fact is given the one of the
			// status it shows, with the sequence of that status change, where that status is a next
			// change's own todo write the daemon keeps an open identity of (listedWrite), read from
			// the issue's event log up to the listing's sequence, so the engine records it with no
			// move as it does the write's event (workflow's ownNextChangeWrite). A read that failed
			// on Dispatch's side leaves the issue out of admission's decision, its record and its
			// identity as they stand, and owes it to the retry after the boot; every other failed
			// read fails the listing (listedWriteLeftOut says which is which).
			if recorded := records[summary.Key]; recorded != nil {
				change, err := w.listedWrite(ctx, *recorded, fact)
				if w.listedWriteLeftOut(summary.Key, err) {
					leftOut[summary.Key] = listedWriteOwed{seq: summary.LastSeq, inWorkflow: record.InWorkflow(*recorded)}
					continue
				}
				if err != nil {
					return nil, nil, fmt.Errorf("prepare the write of the status the listing shows of %s for admission: %w", summary.Key, err)
				}
				if change != nil && change.WriteID != "" {
					fact.WriteID, fact.WriteSeq = change.WriteID, change.Seq
				}
			}
		case labelledTriageRoot:
			// A labelled triage root the workflow records nothing of, which the arm above takes
			// every recorded one out of. The listing carries no actor, so the setter is read from
			// the log as an event's is; a recorded root a person moved back to triage is never
			// queued again, so its log is not read. A log the daemon cannot read leaves the issue
			// out of admission's decision, so one such issue does not stop the listing: no record,
			// no queue, no handover. That is a log the daemon read and cannot decode, or a page of
			// the log the Dispatch client cannot read (an event whose seq does not decode, or a seq
			// that does not ascend), each a *dispatch.EventLogError. The log is read from sequence
			// 0, and Dispatch never rewrites a log, so every boot, and every pass of a repository
			// recovery whose scope holds the root, leaves the same root out with a line naming the
			// same event until a person moves it out of triage or takes the label off. Every other
			// failed read fails the listing, every refusal of the read included: the boot waits out
			// Dispatch out of reach (dispatch.Unreachable) and reads again, it stops on every other
			// failure and names it (readinessAttempt), and a recovery tries again. The events route
			// answers 200 for a key no issue holds, and it makes its refusals for every request
			// alike (the credential answers, 400 INVALID_QUERY, the no-route 404), so those say
			// nothing about one issue, and to leave the issue out would pass over every labelled
			// triage root in silence. A 5xx can be about one issue: an ask event in its log whose
			// stored payload Dispatch cannot read answers 500 for that log alone, and the boot
			// waits on it until a person moves the issue out of triage or takes the label off,
			// after which the next attempt reads no log for it. An event that still shows the issue
			// an unrecorded labelled triage root reads the log again, and its preparation fails the
			// same way. A move to todo reads no log, and admission takes the root.
			fact.LabelSetter, err = w.labelSetter(ctx, summary.Key)
			if w.leftOutOfListing(summary.Key, err) {
				continue
			}
			if err != nil {
				return nil, nil, fmt.Errorf("prepare who set the label of %s for admission: %w", summary.Key, err)
			}
		}
		listed = append(listed, fact)
	}
	target, err := w.consumers.DispatchTarget(ctx)
	if err != nil {
		return nil, nil, fmt.Errorf("read notification stream target: %w", err)
	}
	position, err := w.consumers.ReconcilePosition(ctx)
	if err != nil {
		return nil, nil, fmt.Errorf("read Dispatch consumer position: %w", err)
	}
	// The reconcile is its own transaction, so it owns the commit hooks its admission and workflow
	// changes register (store.OnCommit), as ApplyFact does for a fact, and it records issues, so it
	// takes the lock every fact applies under: a read of the live records for the repository
	// caches (refreshLive) never publishes over an issue it is recording. It settles the runs its
	// writes end as a fact does (intake.OpenSettlers), before it commits.
	var refused []string
	if err := store.Transact(ctx, w.pool, func(ctx context.Context, tx pgx.Tx) error {
		ctx, settle := intake.OpenSettlers(ctx, w.handlers...)
		if err := intake.SerializeFacts(ctx, tx); err != nil {
			return fmt.Errorf("serialize the reconcile with every fact: %w", err)
		}
		// The boot's whole listing refills the project's rows of the copy of Dispatch's issues
		// where the project's mark asks for it (record.Store.TakeDispatchRefill): the first boot
		// of a project on the release of 20261120055717_dispatch_issue_value_sequences empties
		// the project's rows here, and the mirror below fills them from this listing, so the
		// empty, the fill and the mark's stamp commit together, under the fact lock and before
		// admission's pass, the boot's first decision. A transaction that fails leaves the mark,
		// and the next attempt refills. A recovery's listing is a part of the project, and it
		// never refills. Dispatch deletes no issue and moves none to another project, and the
		// listing is unpaged, so a key the refill removes that the listing does not hold is an
		// anomaly the line below names.
		if boot {
			removed, refilled, err := w.records.TakeDispatchRefill(ctx, tx, w.dispatchProject)
			if err != nil {
				return err
			}
			if refilled {
				inListing := make(map[string]bool, len(scope))
				for _, summary := range scope {
					inListing[summary.Key] = true
				}
				unlisted := make([]string, 0, len(removed))
				for _, key := range removed {
					if !inListing[key] {
						unlisted = append(unlisted, key)
					}
				}
				store.OnCommit(ctx, func() {
					w.log.Info("workflow: the first boot on this release refilled the copy of Dispatch's issues from the listing",
						"project", w.dispatchProject, "removed", len(removed), "written", len(scope), "removedUnlisted", unlisted)
				})
			}
		}
		// The mirror takes every summary, before admission decides anything from it — including a
		// summary admission defers to the Dispatch consumer: a deferred key's listed status is
		// still the freshest thing the daemon holds about it. Each value a summary carries
		// replaces the copy's only where an older reading wrote it or none did
		// (record.Store.PutDispatchIssue), so a listing no newer than an event already applied
		// changes nothing that event wrote. At the boot that refills, no reading of this boot has
		// reached the copy before this listing: the durable consumers start only in serve, after
		// the catch-up that follows this listing, and the API serves only from serve too (run), so
		// the rows the refill emptied are filled from this listing alone.
		if err := blockers.Reconcile(ctx, tx, w.records, w.dispatchProject, scope); err != nil {
			return err
		}
		// Every root the boot's catch-up will read is held out of the decision whether it waits on
		// a person before admission's pass here, until its catch-up has applied what Dispatch
		// recorded while the daemon was down (catchUpAwaiting).
		if boot {
			if err := w.holdForCatchUp(ctx, tx); err != nil {
				return err
			}
			if err := w.releaseParkedClaims(ctx, tx, scope); err != nil {
				return err
			}
		}
		reconcile := w.admission.Reconcile
		if !boot {
			reconcile = w.admission.Recover
		}
		var err error
		if refused, err = reconcile(ctx, tx, listed, target, position); err != nil {
			return err
		}
		return settle(ctx, tx)
	}); err != nil {
		return nil, nil, fmt.Errorf("reconcile admission: %w", err)
	}
	return refused, leftOut, nil
}

// leftOutOfListing says whether err, the failure of a listed issue's preparation, is an event log
// of the issue the daemon cannot read (*dispatch.EventLogError), which leaves the issue out of
// admission's decision, and logs the line that names the issue, the event and its sequence.
func (w *workflowRuntime) leftOutOfListing(key string, err error) bool {
	var unreadable *dispatch.EventLogError
	if !errors.As(err, &unreadable) {
		return false
	}
	w.log.Error("workflow: the listing leaves out of admission an issue whose Dispatch event log cannot be read",
		"issue", key, "event", unreadable.Event, "seq", unreadable.Seq, "error", err)
	return true
}

// deploymentApps is each role the deployment defines with the App its github_app names: the
// implement App for `implement`, the review App otherwise, review being the setting's default.
// It is the map every reader of a role's App hands appauth.AppRoleFor, which stays the one
// decision.
func deploymentApps(roles []config.Role) appauth.DeploymentApps {
	apps := make(appauth.DeploymentApps, len(roles))
	for _, role := range roles {
		app := appauth.Review
		if role.GitHubApp == config.RoleAppImplement {
			app = appauth.Implement
		}
		apps[role.Name] = app
	}
	return apps
}

// identity is the bot a role's commits are authored by: its App's (appauth.AppRoleFor, over the
// deployment's roles), from the lease the token source mints for the owner whose installation
// holds the repository the role works (the identity is fetched once per App and cached). A role
// that neither Legion nor the deployment defines is given no App by AppRoleFor, and its identity
// is that error.
//
// recorded is the repository the issue's record names, and the mint is made for the owner GitHub
// serves it under now (repositories.serving): the record keeps the name it was written under
// until the one-time rename pass writes the pair's `to` over it (renamePass), while after a
// transfer the installation that covers the repository is the owner it moved to's. Taking the
// repository rather than an owner is what keeps that rule here, in
// the one place both callers reach — a launch's spec (specs.SpawnSpec) and a working copy's
// adoption (adoptIdentity) — so neither can mint on an owner the repository has left and fail
// every launch of a tree open at the transfer.
func (w *workflowRuntime) identity(ctx context.Context, role claim.Role, recorded ghrepo.Repository) (runtime.GitIdentity, error) {
	app, err := appauth.AppRoleFor(role, w.deployed)
	if err != nil {
		return runtime.GitIdentity{}, err
	}
	served := w.repositories.serving(recorded)
	lease, err := w.tokens.Token(ctx, app, served.Owner())
	if err != nil {
		return runtime.GitIdentity{}, fmt.Errorf("mint the %s App lease for %s on %s: %w", app, role, served, err)
	}
	return lease.Identity, nil
}

// knownIdentity is the bot identity role's App commits as where the token source already holds
// it (appauth.KnownIdentities: the identity a lease of that App fetched), read with no mint and
// no call to GitHub; false before that App's first lease, and for a token source that answers no
// such read, a test's fake among them. A bot identity is the App's own and no owner's, so it
// needs no repository. A launch's table of every role's identity reads it for the roles of the
// other App than the claim's own (specs.knownIdentity), so it costs that App no mint while the
// daemon knows its identity. A role that acts as no App (appauth.ErrRoleNotDefined) has none.
func (w *workflowRuntime) knownIdentity(role claim.Role) (runtime.GitIdentity, bool) {
	known, ok := w.tokens.(appauth.KnownIdentities)
	if !ok {
		return runtime.GitIdentity{}, false
	}
	app, err := appauth.AppRoleFor(role, w.deployed)
	if err != nil {
		return runtime.GitIdentity{}, false
	}
	return known.KnownIdentity(app)
}

// ensureWorkspace provisions an issue's workspace on the daemon's host when a launch finds it
// missing, not checked out, or still carrying a checkout marker (outbox.ensureWorkspace), through
// the outbox, which orders every provision of the shared clones (provisionLocks). The outbox exists
// from attach on, and attach runs before supervision restores or launches any claim.
func (w *workflowRuntime) ensureWorkspace(ctx context.Context, issue string, repo ghrepo.Repository, defaultBranch string) error {
	if w.outbox == nil {
		return fmt.Errorf("provision the workspace of %s: the workflow's outbox is not attached yet", issue)
	}
	return w.outbox.ensureWorkspace(ctx, issue, repo, defaultBranch)
}

// ensureReviewClone makes the reviewer's own clone of an issue on the daemon's host, or brings the
// one there to head, the head the launch gives the reviewer, at every reviewer launch
// (outbox.ensureReviewClone), through the outbox, which orders it with every other provision of
// the shared clone it is made from.
func (w *workflowRuntime) ensureReviewClone(ctx context.Context, issue string, repo ghrepo.Repository, defaultBranch, head string) error {
	if w.outbox == nil {
		return fmt.Errorf("provision the review clone of %s: the workflow's outbox is not attached yet", issue)
	}
	return w.outbox.ensureReviewClone(ctx, issue, repo, defaultBranch, head)
}

// enqueueOutbox writes outbox rows of issue, due now, in one transaction of its own, which owns
// the commit hook that write registers (projectRecords, store.OnCommit) so each row's lane is
// woken as it commits — exactly as the re-hold of a notice does (reholdNotice). It is what
// supervision's update-round sweep and its stall backstop write their notices, their asks and
// their issue message through (plan.enqueue), and the narrowest thing that gives
// supervision an outbox at all: rows to write, and no engine, no admission and no Dispatch client
// behind it. Rows given together land together or not at all, so a stall is never half told.
//
// It answers whether it wrote them. Supervision builds its rows from a claim's issue with no
// record read, and a claim of another project's issue, which the operator's spawn makes under
// this daemon's token, is in its sweeps as every claim is: a row keyed by that issue is one only
// that project's daemon runs (claim.KeyOfProject). So for such an issue it writes nothing, logs
// nothing and answers false, and each caller says what it did instead; the store's refusal of
// such a key (projectRecords.ownsKey) is never reached from here.
func (w *workflowRuntime) enqueueOutbox(ctx context.Context, issue string, payloads ...record.OutboxPayload) (bool, error) {
	return w.enqueueOutboxRows(ctx, issue, "", payloads)
}

// enqueueOutboxOnce records the event and queues the notice in the same transaction.
// Another daemon using the same event ID cannot queue a second notice.
func (w *workflowRuntime) enqueueOutboxOnce(ctx context.Context, issue, eventID string, notice record.Notice) (bool, error) {
	return w.enqueueOutboxRows(ctx, issue, eventID, []record.OutboxPayload{notice})
}

func (w *workflowRuntime) enqueueOutboxRows(ctx context.Context, issue, eventID string, payloads []record.OutboxPayload) (bool, error) {
	if !claim.KeyOfProject(w.dispatchProject, issue) {
		return false, nil
	}
	rows := make([]record.OutboxRow, 0, len(payloads))
	for _, payload := range payloads {
		row, err := record.NewOutboxRow(issue, payload, time.Now().UTC())
		if err != nil {
			return false, fmt.Errorf("enqueue a %s row of %s: %w", payload.OutboxKind(), issue, err)
		}
		rows = append(rows, row)
	}
	written := false
	if err := store.Transact(ctx, w.pool, func(ctx context.Context, tx pgx.Tx) error {
		if eventID != "" {
			fresh, err := w.records.MarkProcessed(ctx, tx, terminalSource, eventID)
			if err != nil || !fresh {
				return err
			}
		}
		for _, row := range rows {
			if err := w.records.Enqueue(ctx, tx, row); err != nil {
				return fmt.Errorf("enqueue a %s row of %s: %w", row.Kind, issue, err)
			}
		}
		written = true
		return nil
	}); err != nil {
		return false, err
	}
	return written, nil
}

// sweptFact is one fact a sweep of supervision read and the id it is applied under. It is held
// here, beside the two that use it, because the sweep that mints them and applySweepFacts are
// both this package's (silence.go's tellSilentPhaseWorkers).
type sweptFact struct {
	ID   string
	Fact intake.Fact
}

// applySweepFacts applies each fact of one sweep of supervision that this daemon has not
// applied already, and is the whole of what supervision is given of the workflow for that
// (supervision.applySweepFacts), as enqueueOutbox above is the whole of what it is given of the
// outbox. Every such fact is read off the supervisor's claims, so all of them are applied under
// the source a claim's own terminal facts take (terminalSource); their ids share none of its
// ids, and processed_events is keyed on the pair. Each fact is applied on its own, as every
// fact applies, and the first error is returned once every other fact of the batch has had its
// turn: one silence the store refused is no reason to leave the rest of the sweep unapplied.
//
// Which ids are applied already is read first, in one read-only transaction outside the fact lock
// (intake.Applied), and that read is the point of taking the batch rather than one fact at a
// time. A sweep runs every minute over every claim, and a claim that is silent and stays silent
// mints the same id at every sweep for ever, since the id is the claim token and a last step
// that does not move. The reading this work was filed for found hundreds of claims with a last
// step more than an hour old (dispatch://INFRA-3163), and without this read the pass would open
// a transaction for each of them every minute on the one advisory lock every fact of the daemon
// takes (intake.ApplyFact), each one only to be told the fact was applied already.
//
// A failure of that read takes the whole sweep down with it, no fact of it applied, so it is
// logged here in the register the failure of one apply below is logged in: its caller discards
// the error (tellSilentPhaseWorkers) on the strength of every failure being logged where it
// failed, and a sweep that vanished without a line would make that false.
func (w *workflowRuntime) applySweepFacts(ctx context.Context, facts []sweptFact) error {
	ids := make([]string, 0, len(facts))
	for _, fact := range facts {
		ids = append(ids, fact.ID)
	}
	applied, err := intake.Applied(ctx, w.pool, terminalSource, ids)
	if err != nil {
		w.log.Warn("the workflow could not read which facts of a sweep of supervision are applied already; none of the sweep is applied and it is read again at the next sweep",
			"facts", len(facts), "error", err)
		return err
	}
	var first error
	for _, fact := range facts {
		if applied[fact.ID] {
			continue
		}
		if _, err := intake.ApplyFact(ctx, w.pool, terminalSource, fact.ID, fact.Fact, w.handlers...); err != nil {
			w.log.Warn("the workflow could not apply a fact a sweep of supervision read; it is read again at the next sweep",
				"id", fact.ID, "error", err)
			if first == nil {
				first = err
			}
		}
	}
	return first
}

func (w *workflowRuntime) newOutbox(publisher outboxNotices, sup *supervisor, trees outboxTrees, steps []record.DesignStep, tools map[string]string, controllerLaunched bool) *outbox {
	runner := newOutbox(w.pool, w.records, w.dispatch, publisher, sup, trees, w.tokens, w.handlers,
		steps, w.projectID, w.dispatchProject, w.stateDir, w.githubAPI, w.repositories, tools, controllerLaunched, w.log)
	runner.putProjectController, runner.controllerP0 = w.putProjectController, w.controllerP0
	return runner
}

// attach gives the workflow what only supervision has: the outbox, built on its supervisor and
// its runtime, and the deployment's budget limits, which a failed claim's fact carries to the
// workflow engine (applyTerminal). The pace a paced catch-up's wake line names is the
// supervisor's own (supervise.WakePace, the rate and the burst the machines are held to), which
// the outbox reads through that supervisor where it writes the line (wakeRan); the pacer both
// lanes wait in — the workflow's catch-up through its catchUpPacing, the machines at their gate —
// was built before either of them (run). The outbox's two reads of one pull
// request, the merge-queue read and the second read of a conflicting head, read GitHub through
// this runtime's own read of a pull request, apply its answer as every read of this runtime does,
// the base's rules read with it on a conflicting answer, and wait this runtime's wait before they
// read again (readPullRequest, applyMergeability, mergeStateWait); a second read whose last
// attempt read no answer hands the head to this runtime's merge-state reader to follow
// (queueMergeStateFollow). The outbox's branch create runs the private-name rules boot compiled
// (privateNameRules). All are set before the records' wake can reach the outbox
// (outboxWake). Whether an issue still holds its workspace, which a repository kept for an
// unrecorded issue is answered while (keptRepository), is read from the runtime (workspaceHeldBy),
// and so is the rule the end of an issue's pod runs the rename pass under, the outbox's podEnded,
// which also drops that repository (podEndsOn). The outbox judges each queued merge-forward
// message by the deployment this runtime's running engine holds (workflow.Engine.Deployment),
// whichever daemon wrote the row; a runtime a test builds with no engine leaves the outbox the
// zero deployment.
func (w *workflowRuntime) attach(supervision *supervision) {
	w.log.Info("legion workflow boot stage", "stage", "outbox")
	w.outbox = w.newOutbox(supervision.plan.listener.publisher(supervision.cfg.EnvoyURL),
		supervision.supervisor, supervision.supervisor.store, supervision.cfg.Gates.Steps(),
		supervision.plan.tools, supervision.cfg.ControllerLaunch == config.ControllerLaunchDaemon)
	w.outbox.hold, w.outbox.beforeStartTask = supervision.plan.holdOutbox, supervision.plan.beforeStartTask
	w.outbox.beforeStatusWrite, w.outbox.failFinish = supervision.plan.beforeOutboxStatusWrite, supervision.plan.failOutboxFinish
	w.outbox.issueLocks = w.issueLocks
	w.dropConsumedEvent = supervision.plan.dropConsumedEvent
	w.outbox.readPullRequest, w.outbox.applyMergeability, w.outbox.mergeStateWait = w.readPullRequest, w.applyMergeability, w.mergeStateWait
	w.outbox.queueMergeStateFollow = w.queueMergeStateFollow
	w.outbox.privateNameRules = supervision.plan.privateNameRules
	w.outbox.podEnded = w.podEndsOn(supervision.supervisor.deps.Runtime)
	w.outbox.prepareHandover = w.prepareHandover
	w.outbox.sweepEvery = w.outboxSweep
	w.outbox.engine = w.engine
	if w.engine != nil {
		w.outbox.deployment = w.engine.Deployment()
	}
	w.outbox.catchUps = w.catchUps
	w.outboxWake.Store(w.outbox)
	w.limits = supervision.supervisor.deps.Limits
	supervision.supervisor.OnDurableState(w.claimDurableState)
	supervision.applySweepFacts = w.applySweepFacts
	supervision.openRuns = w.openRuns
	if w.pauses != nil {
		// The flag is read again at each sweep (decision 18), so a pause made or ended through a
		// daemon of an earlier release during an upgrade, which takes no project hold, reaches this
		// daemon's machines within one sweep.
		w.outbox.refreshPause = w.pauses.service.Refresh
	}
	w.attachIdleRelease(supervision)
	w.workspaceHeld = workspaceHeldBy(supervision.supervisor.deps.Runtime, w.stateDir)
}

// openRuns is, for each of issues that holds one, the run of a step that started and has not
// ended whose start wrote the latest moment, read in one read-only transaction: what the silence
// sweep keys an idle owner's fact on (supervision.openRuns, ownersSilent).
func (w *workflowRuntime) openRuns(ctx context.Context, issues []string) (map[string]record.IssueStepRun, error) {
	open := make(map[string]record.IssueStepRun, len(issues))
	err := store.TransactWith(ctx, w.pool, pgx.TxOptions{AccessMode: pgx.ReadOnly}, func(ctx context.Context, tx pgx.Tx) error {
		runs, err := w.records.StepRuns(ctx, tx, issues)
		if err != nil {
			return err
		}
		for _, run := range runs {
			if run.Run != record.RunOpen {
				continue
			}
			if kept, ok := open[run.Issue]; !ok || run.StartedAt.After(kept.StartedAt) {
				open[run.Issue] = run
			}
		}
		return nil
	})
	return open, err
}

// messageMarked is workflow.Config.MessageMarked: the claim token's machine is told the mark a
// listener's report left on it in the store, so that a wake of the claim waiting in the pacing's
// second queue moves to the message queue (supervise.MessageMarked). It reaches the supervisor
// attach stored, and nothing before attach: a report applied before then is one the boot's own
// read of the claim finds marked.
func (w *workflowRuntime) messageMarked(token claim.Token, mark time.Time) {
	if r := w.outboxWake.Load(); r != nil {
		r.supervisor.post(token, supervise.MessageMarked{Claim: token, At: mark})
	}
}

// workspaceHeldBy is whether an issue holds its workspace under rt: its Sandbox, where rt keeps
// one per issue (issuePods, the Kubernetes runtime's), and otherwise the workspace directory a
// daemon on its own host provisions for the issue and repo under stateDir (workspace.Location).
//
// Its one reader, keptRepository, asks it of an issue the workflow does not record. IssueSandbox
// answers a Sandbox its store holds absent only where a release kept it with the issue's volume
// (ReleaseIssue) or where it is going: being deleted, or taken by the runtime's own delete. The
// store authorizes neither the release nor the close of an issue it holds no row of
// (store.IssueRelease, store.IssueSuspension). So such an issue's Sandbox answers present for as
// long as it lives, until a delete takes it with the workspace on it.
func workspaceHeldBy(rt runtime.Runtime, stateDir string) func(issue string, repo ghrepo.Repository) bool {
	if pods, ok := rt.(issuePods); ok {
		return func(issue string, _ ghrepo.Repository) bool {
			_, present := pods.IssueSandbox(issue)
			return present
		}
	}
	return func(issue string, repo ghrepo.Repository) bool {
		_, err := workspaceDir(stateDir, repo, issue)
		return err == nil
	}
}

// workspaceDir is the workspace directory a daemon on its own host provisions for issue and repo
// under stateDir (workspace.Location), "" where Location names none, and what os.Stat answers for
// it, Location's refusal where it names none. Each caller keeps its own rule for what that means:
// a held workspace (workspaceHeldBy) and a rename the pass keeps an issue from (workspaceKeep).
func workspaceDir(stateDir string, repo ghrepo.Repository, issue string) (string, error) {
	location, err := workspace.Location(stateDir, repo, issue)
	if err != nil {
		return "", err
	}
	_, err = os.Stat(location.Dir)
	return location.Dir, err
}

// idleRelease is the deployment's idle release, and whether the deployment releases pods at all:
// `runtime: kubernetes` with a non-zero idle_minutes. The idle tick (attachIdleRelease) and the
// backstop a pause's stop arms (releaseBackstop) both read it.
func idleRelease(cfg config.Config) (config.IdleReleaseConfig, bool) {
	k := cfg.Runtime.Kubernetes
	if cfg.Runtime.Name != "kubernetes" || k == nil || !k.IdleRelease.Releases() {
		return config.IdleReleaseConfig{}, false
	}
	return k.IdleRelease, true
}

// attachIdleRelease wires the idle tick, and leaves it off unless the deployment releases pods
// (idleRelease), over a runtime that can say whether an issue's pod runs the image the
// configuration names and whether it still holds the issue's Sandbox (issuePods).
//
// The repository reading the rule's repository hold rests on is supervision's
// (podRepositoryDrifted), which reads the pod through the runtime and the record through the
// plan's own reader (plan.recordedRepository), set before supervision was built, so the hold is
// never left reading an issue whose record nothing can answer for.
//
// The idle view's record half — what the record holds of each claim's role, which the reminder
// hold asks of a claim that works the open phase (record.PhaseOwed) — is the workflow's record
// read in the view's own transaction (record.FillIdleClaims), handed to the store here since the
// store cannot import record (store.IdleRecords).
func (w *workflowRuntime) attachIdleRelease(supervision *supervision) {
	release, ok := idleRelease(supervision.cfg)
	if !ok {
		return
	}
	podRuntime, ok := supervision.supervisor.deps.Runtime.(issuePods)
	if !ok {
		w.log.Warn("idle release: the runtime reads no issue pod, so no pod is released")
		return
	}
	w.idlePeriod, w.idleStore, w.idleRuntime = release.Idle(), supervision.supervisor.store, podRuntime
	w.idleStore.ReadIdleRecordsWith(func(ctx context.Context, tx pgx.Tx, issue string, standing pods.StepStanding, claims []pods.IdleClaim) error {
		return record.FillIdleClaims(ctx, w.records, tx, record.IssueStanding(issue, standing), claims)
	})
	// The cancel and the arm of a role's backstop read the claim that works its step in Go, since
	// the backstop each acts on is OwnsBackstop's one rule over that worker, and the store cannot
	// import record either, so the daemon hands in the same reader the daemon's own arm uses
	// (store.WorkerClaimReader, record.ReadWorkerClaim).
	w.idleStore.ReadWorkerClaimWith(func(ctx context.Context, tx pgx.Tx, project, issue string, role claim.Role) (claim.Token, error) {
		return record.ReadWorkerClaim(ctx, w.records, tx, project, issue, role)
	})
	w.idleRepositoryDrifted = supervision.podRepositoryDrifted
	w.outbox.backstop = releaseBackstop(supervision.cfg)
	// The idle rule for a pod with no live claim runs, so it ends a start's wait for a pod built
	// before the start's role (outbox.idleReleases).
	w.outbox.idleReleases = true
}

// replayTerminal applies the ready or failure fact of every stored claim in either state that no
// daemon applied: one whose live apply (terminal) failed, or whose fact a daemon's stop cut off
// after the claim's state was written. Nearly all were applied when they happened, and ApplyFact
// would take the fact lock only to find so, so the replay reads which are applied in one query
// (intake.Applied) and applies only the rest, one at a time as every fact applies.
//
// The read and each fact get budget of their own, on ctx, the daemon's lifetime, rather than one
// budget shared by the whole replay. A fact may wait its turn on the lock behind a live one (a
// restored claim's failure, a daemon of another project on the same database), so a replay of
// hundreds of facts takes as long as they take, and the boot never exits on their count; a
// Postgres that never answers still ends the boot within one wait for a connection and one budget
// (below), and the daemon's stop ends the replay. supervision.start runs it before any hello is
// admitted.
//
// Each budget counts from the moment its transaction holds a connection of the pool, and the wait
// for that connection has replayAcquire of its own (store.BoundAfterAcquire). Counted from before
// that wait, a budget was the pool queue's bound as well: the live failures of the restored claims
// apply beside the replay, each on a connection of its own, and the replay's read waited behind
// them for one of the pool's few connections until its budget ran out ("read which supervise facts
// are applied: context deadline exceeded after 5.012s", TestAReplayOfHundredsOfUnappliedFacts
// BesideLiveFailuresOutlastsItsBudget on main's CI).
func (w *workflowRuntime) replayTerminal(ctx context.Context, claims []supervise.Claim, budget time.Duration) error {
	var terminal []supervise.Claim
	var ids []string
	for _, c := range claims {
		if (c.State != supervise.StateReady && c.State != supervise.StateFailed) || c.Role == claim.RoleController {
			continue
		}
		terminal = append(terminal, c)
		ids = append(ids, terminalEventID(c, c.State))
	}
	read, cancel := store.BoundAfterAcquire(ctx, replayAcquire, budget)
	applied, err := intake.Applied(read, w.pool, terminalSource, ids)
	cancel()
	if err != nil {
		return fmt.Errorf("replay the stored claims' terminal facts: %w", err)
	}
	var unapplied []supervise.Claim
	for i, c := range terminal {
		if !applied[ids[i]] {
			unapplied = append(unapplied, c)
		}
	}
	if len(unapplied) > 0 {
		w.log.Info("legion daemon is replaying the terminal facts no daemon applied", "count", len(unapplied), "terminalClaims", len(terminal))
	}
	for _, c := range unapplied {
		fact, cancel := store.BoundAfterAcquire(ctx, replayAcquire, budget)
		err := w.applyTerminal(fact, c, c.State)
		cancel()
		if err != nil {
			return err
		}
	}
	return nil
}

// replayAcquire is how long each read and fact of the boot's terminal replay waits for a
// connection of the pool before its budget starts (replayTerminal). The pool turns over as each
// transaction ends, so thirty seconds is a queue many writes deep, against writes of milliseconds;
// a Postgres that gives no connection at all still ends the boot within it and the budget.
const replayAcquire = 30 * time.Second

// Each retry of the boot fact waits twice the last, from bootRetryFirst to at most bootRetryMax.
const (
	bootRetryFirst = time.Second
	bootRetryMax   = 30 * time.Second
)

// runBooted applies this boot's fact (booted), then the repair of the owners' acceptances a
// release before left (repairOwnersAcceptances), beside the serving API, retrying every failure — a
// timeout included — on a backoff, each logged at ERROR, until both land or the daemon stops. Both
// are keyed by the boot, so a retry after a commit whose answer was lost is a duplicate, not a
// second census or repair. Only the daemon's stop leaves them unapplied, and the next boot applies
// its own.
func (w *workflowRuntime) runBooted(ctx context.Context, bootID int64) {
	retryUntilApplied(ctx, w.log, bootRetryFirst, bootRetryMax, func(ctx context.Context) error {
		if err := w.booted(ctx, bootID); err != nil {
			return err
		}
		return w.repairOwnersAcceptances(ctx, bootID)
	})
}

// retryUntilApplied runs apply until it succeeds or ctx ends, waiting first, then twice as long up
// to most, between attempts, and logging each failure at ERROR. A failure once ctx has ended is the
// stop, and logs nothing.
func retryUntilApplied(ctx context.Context, log *slog.Logger, first, most time.Duration, apply func(context.Context) error) {
	wait := first
	for attempt := 1; ; attempt++ {
		err := apply(ctx)
		if err == nil || ctx.Err() != nil {
			return
		}
		log.Error("legion daemon could not apply its boot; retrying", "attempt", attempt, "retryIn", wait, "error", err)
		timer := time.NewTimer(wait)
		select {
		case <-ctx.Done():
			timer.Stop()
			return
		case <-timer.C:
		}
		wait = min(2*wait, most)
	}
}

// booted tells the workflow of this boot (intake.DaemonBooted), once every stored claim has its
// machine and the terminal facts are replayed: it starts, through the outbox's start, every claim
// that owns its issue's current phase and that the daemon or its own exit suspended.
func (w *workflowRuntime) booted(ctx context.Context, bootID int64) error {
	fact := intake.DaemonBooted{Boot: bootID}
	if _, err := intake.ApplyFact(ctx, w.pool, "daemon", fmt.Sprintf("boot:%s:%d", w.dispatchProject, bootID), fact, w.handlers...); err != nil {
		return fmt.Errorf("apply the boot of %s: %w", w.dispatchProject, err)
	}
	return nil
}

// repairOwnersAcceptances applies the repair of the acceptances a release before this one left
// with no owner at work (intake.OwnersAcceptanceRepair, workflow's ownersAcceptanceRepair): a run
// that release started under the architect above the issue, and an owner it left failed with no
// start queued. It runs after the boot fact, so it reads the runs and claims that fact settled,
// and it is applied under an id of the boot, so each boot applies it once.
func (w *workflowRuntime) repairOwnersAcceptances(ctx context.Context, bootID int64) error {
	id := fmt.Sprintf("owners-acceptance-repair:%s:%d", w.dispatchProject, bootID)
	if _, err := intake.ApplyFact(ctx, w.pool, "daemon", id, intake.OwnersAcceptanceRepair{}, w.handlers...); err != nil {
		return fmt.Errorf("repair the owners' acceptances of %s a release before left: %w", w.dispatchProject, err)
	}
	return nil
}

// repairCutoverMergers applies the boot's one-time repair of the mergers the `awaiting_merge`
// cutover left stopped (intake.CutoverMergerRepair, workflow's cutoverMergerRepair), under the
// one event id the project keeps for it, so processed_events records that it ran and a later
// boot's apply is a duplicate that repairs nothing (dispatch://INFRA-3274/spec R2). run applies
// it after the listing's reconcile and the roots' catch-up and before the consumers start, so no
// wake of the boot comes before it. A duplicate runs no handler, and the boot still writes its one
// record of the repair (R2), so this logs it: the repair owed a start to no merger.
func (w *workflowRuntime) repairCutoverMergers(ctx context.Context) error {
	result, err := intake.ApplyFact(ctx, w.pool, "daemon", "cutover-merger-repair:"+w.dispatchProject, intake.CutoverMergerRepair{}, w.handlers...)
	if err != nil {
		return fmt.Errorf("apply the cutover merger repair of %s: %w", w.dispatchProject, err)
	}
	if result.Duplicate {
		w.log.Info("cutover merger repair: owed a start to 0 mergers; the repair ran at an earlier boot", "count", 0, "issues", []string{})
	}
	return nil
}

// openUncountedRuns gives each run no start of this release counted, which an issue of the
// project stands in at the boot, an open row in step_starts (workflow's OpenUncountedRuns), in one
// transaction of its own under the lock every fact applies under. run runs it before the listing's
// reconcile, the boot's first admission pass, and before any fact, so each fact's settle ends such
// a run as an open run, and a fact its agent's request applies waits for that agent's stream
// first. It queues nothing, and a boot that runs again opens nothing; it logs how many runs it
// opened when it opened any, once its transaction has committed. It logs too, at every boot and
// zero included, how many issues stand on a sign-off the backfill could not prove
// (record.Store.UnprovedSignOffs); the start each owes is named when it is written with no mark.
func (w *workflowRuntime) openUncountedRuns(ctx context.Context) error {
	if err := store.Transact(ctx, w.pool, func(ctx context.Context, tx pgx.Tx) error {
		if err := intake.SerializeFacts(ctx, tx); err != nil {
			return fmt.Errorf("serialize the open of the uncounted runs with every fact: %w", err)
		}
		opened, err := w.engine.OpenUncountedRuns(ctx, tx)
		if err != nil {
			return err
		}
		if opened != 0 {
			store.OnCommit(ctx, func() { w.log.Info("opened the runs a start of an earlier release began", "count", opened) })
		}
		unproved, err := w.records.UnprovedSignOffs(ctx, tx, w.dispatchProject)
		if err != nil {
			return err
		}
		store.OnCommit(ctx, func() { w.log.Info(unprovedSignOffsLine, "count", unproved) })
		return nil
	}); err != nil {
		return fmt.Errorf("open the runs of %s no start of this release counted: %w", w.dispatchProject, err)
	}
	return nil
}

// unprovedSignOffsLine is the boot's count of the issues that stand on a sign-off an earlier
// release made that the backfill could prove neither owed nor used: the merger's start each owes
// gets no sign-off mark, while a waiting message or a charged death still puts it first.
const unprovedSignOffsLine = "sign-offs an earlier release made that the records prove neither owed nor used; the merger's start each owes receives no sign-off mark"

// repairOpenChecks runs the boot's pass over the project's open production checks
// (workflow.Engine.RepairOpenChecks) in one transaction of its own under the lock every fact
// applies under. run runs it beside openUncountedRuns, before the listing's reconcile, the boot's
// first admission pass, and before any fact, so no leave the reconcile applies from the listing,
// no re-entry and no start row of this boot reads a check before it. It closes no check; it logs
// how many looks it gave an id and how many checks it gave a generation when it gave any, once
// its transaction has committed, and never a look id or a task.
func (w *workflowRuntime) repairOpenChecks(ctx context.Context) error {
	if err := store.Transact(ctx, w.pool, func(ctx context.Context, tx pgx.Tx) error {
		if err := intake.SerializeFacts(ctx, tx); err != nil {
			return fmt.Errorf("serialize the repair of the open production checks with every fact: %w", err)
		}
		looks, generations, err := w.engine.RepairOpenChecks(ctx, tx)
		if err != nil {
			return err
		}
		if looks != 0 || generations != 0 {
			store.OnCommit(ctx, func() {
				w.log.Info("gave open production check looks a look id and a new task, and open checks the generation they opened at",
					"looks", looks, "generations", generations)
			})
		}
		return nil
	}); err != nil {
		return fmt.Errorf("repair the open production checks of %s: %w", w.dispatchProject, err)
	}
	return nil
}

// terminal applies a claim's ready or failure as it happens, on a context the daemon's stop does
// not end: the fact is the supervisor's observation of a claim that has already reached that
// state, so it is worth landing even while the daemon is going down, and nothing of the stop can
// make it untrue.
//
// No deadline ends it either: the fact waits its turn on the fact serializer (intake.ApplyFact's
// one advisory lock) for as long as the facts queued ahead of it take, and is applied once the
// serializer is free. That lock is a queue behind every fact, and intake gives a message at least
// ten minutes for the same wait (intake.HandlerLimitFor), so a wait of tens of seconds is load and
// not a fault; and an error here ends the workflow (w.failed) and with it the daemon, so a bound
// would turn a slow queue into a restart, which is what started INFRA-3169. The wait still ends
// when the real work ahead of it ends: every connection of the daemon's pool carries the idle
// bound (internal/store's idleBound, 30 s), so a holder of the serializer that sits in its
// transaction with no statement running loses its connection, and the lock with it — the
// transaction nobody ended, which INFRA-3169 measured. The boot's bound stays the boot's own:
// replayTerminal gives each fact it replays a budget (bootTimeout, daemon.go), since a boot that
// waits on a Postgres that never answers would hang with nothing logged.
//
// A bounded attempt retried until it lands, as runBooted applies the boot's fact, was the other
// way, and a safe one: the fact's event id (terminalEventID) makes a retry whose first attempt
// committed a duplicate that applies nothing (ApplyFact's MarkProcessed). It was not taken for two
// reasons. Only a timeout could be retried, since every other error ends the workflow and must
// go on doing so, so the retry would have to sort what pgx returns into a deadline's errors and
// the rest; with no deadline, every error this call returns is a real failure. And an attempt
// that gives up leaves the lock's queue, so its retry waits behind every fact that came in the
// meantime, and a queue that stays longer than one attempt would never let the fact through.
func (w *workflowRuntime) terminal(c supervise.Claim, state supervise.ClaimState) {
	// A machine calls this inside its own decision, on its own goroutine and beside its siblings,
	// so the fact is applied under a hold mark of this call's own (store.ForConcurrentWorker). The
	// context carries no deadline and no cancellation, for the reasons above.
	ctx := store.ForConcurrentWorker(context.Background())
	if err := w.applyTerminal(ctx, c, state); err != nil {
		w.log.Error("apply supervision terminal fact", "claim", c.Token, "state", state, "error", err)
		select {
		case w.failed <- err:
		default:
		}
	}
}

// claimDurableState is the daemon's one durable-state callback, because a supervisor keeps one
// (supervisor.OnDurableState): a claim's ready and its failure are workflow facts (terminal), and
// the same transitions measure a released pod's resume — its replacement pod is up at the first
// ready, and the woken role took its work at the first turn (podResume).
func (w *workflowRuntime) claimDurableState(c supervise.Claim, state supervise.ClaimState) {
	w.podResume(c, state)
	if state == supervise.StateReady || state == supervise.StateFailed {
		w.terminal(c, state)
	}
}

// applyTerminal applies a claim's ready or failure as a workflow fact. The daemon's own controller
// (`controller: daemon`) holds a claim on no issue, so neither is a workflow fact for it: its
// relaunch is the controller keeper's (controllerKeeper).
//
// The ready carries the sentence the claim's untold record of what its last let-go ended is told
// in (supervise.RelaunchSentence, intake.ClaimReady.Relaunch), read from the claim the ready
// wrote, so an architect's catch-up opens with it (workflow's QueueCatchUp). A record that
// still tells here beside an abandoned session still to tell is one of the fresh session's own
// processes (supervise's forgetStored), and the catch-up opens with its sentence as it would for
// any claim. The boot's replay of a ready reads the stored claim, whose record is persisted, and
// carries what is still untold.
//
// The failure carries what a notice of it says beside the sentence: the cause the site that
// failed the claim chose, the claim's budgets as that failure left them, and the limits those
// budgets ran out against, which this runtime took from the supervisor at attach. The boot's
// replay of a failure no daemon applied builds the fact here too (replayTerminal), from the
// stored claim, which carries its cause and its counters across the restart.
func (w *workflowRuntime) applyTerminal(ctx context.Context, c supervise.Claim, state supervise.ClaimState) error {
	if c.Role == claim.RoleController {
		return nil
	}
	var fact intake.Fact
	switch state {
	case supervise.StateReady:
		ready := intake.ClaimReady{Issue: c.Issue, Role: c.Role, Claim: intake.NamedClaim(c), Launch: c.Generation}
		if c.EndedWork.Tells() {
			ready.Relaunch = supervise.RelaunchSentence(c.EndedWork)
		}
		fact = ready
	case supervise.StateFailed:
		// Everything the claim persists about its end (intake.ClaimFailedOf).
		fact = intake.ClaimFailedOf(c, w.limits)
	default:
		return fmt.Errorf("claim %s has non-terminal workflow state %s", c.Token, state)
	}
	_, err := intake.ApplyFact(ctx, w.pool, terminalSource, terminalEventID(c, state), fact, w.handlers...)
	if err != nil {
		return fmt.Errorf("apply %s for %s: %w", state, c.Token, err)
	}
	return nil
}

// terminalSource is the source a claim's ready or failure fact is applied under, and
// terminalEventID its event: one per launch (the claim's generation) and state, so the live apply
// and every boot's replay of the same terminal state are one fact.
const terminalSource = "supervise"

func terminalEventID(c supervise.Claim, state supervise.ClaimState) string {
	return fmt.Sprintf("supervise:%s:%d:%s", c.Token, c.Generation, state)
}

// consumerHandlers are the handlers the intake consumers apply each fact they deliver with: the
// workflow's own, or, under a test's dropConsumedEvent, one handler that asks it once of each fact
// and runs the workflow's own unless it drops the fact. A dropped fact is still applied as a fact —
// acknowledged, and its processed_events row written in its transaction — with no handler acting
// on it, which is how a test reads what the daemon does with an event it missed.
func (w *workflowRuntime) consumerHandlers() []intake.Handler {
	if w.dropConsumedEvent == nil {
		return w.handlers
	}
	return []intake.Handler{droppingHandlers{handlers: w.handlers, drop: w.dropConsumedEvent}}
}

// droppingHandlers runs handlers on each fact drop does not drop, in order, and combines their
// results as intake.ApplyFact combines those of the handlers it is given (intake.ApplyHandlers).
type droppingHandlers struct {
	handlers []intake.Handler
	drop     func(intake.Fact) bool
}

func (h droppingHandlers) Apply(ctx context.Context, tx pgx.Tx, fact intake.Fact) (intake.Result, error) {
	if h.drop(fact) {
		return intake.Result{}, nil
	}
	return intake.ApplyHandlers(ctx, tx, fact, h.handlers)
}

// OpenFact and SettleFact are intake.Settler's: they open and settle each settler among handlers, as
// intake.OpenSettlers does for the handlers ApplyFact is given, so the wrap hides none of them from a
// fact, dropped or not.
func (h droppingHandlers) OpenFact(ctx context.Context) context.Context {
	for _, handler := range h.handlers {
		if settler, ok := handler.(intake.Settler); ok {
			ctx = settler.OpenFact(ctx)
		}
	}
	return ctx
}

func (h droppingHandlers) SettleFact(ctx context.Context, tx pgx.Tx) error {
	for _, handler := range h.handlers {
		if settler, ok := handler.(intake.Settler); ok {
			if err := settler.SettleFact(ctx, tx); err != nil {
				return err
			}
		}
	}
	return nil
}

// run drains intake and the outbox until ctx ends. Intake ending, or a terminal fact that could not
// be applied, returns its error so serve stops the daemon: a daemon that answers its API while it
// reads no events or has lost a held or worker-died fact looks healthy and does nothing.
func (w *workflowRuntime) run(ctx context.Context) error {
	group, running := errgroup.WithContext(ctx)
	// Every loop below runs beside the others for the life of the process, so each takes a hold
	// mark of its own for the pool (store.ForConcurrentWorker): on one shared mark the first loop
	// to open a transaction would have the pool refuse every other loop its first connection,
	// while on a mark apiece each is refused only the second connection it asks for while holding
	// one (store.ErrNestedAcquire). The intake marks each message it hands a loop of its own
	// (intake's consumeMessage), and the outbox each of its lanes (outbox.runLane).
	group.Go(func() error {
		if err := w.consumers.Run(store.ForConcurrentWorker(running), w.consumerHandlers()...); err != nil {
			// A terminal close's cause is the connection's alone (natsauth.WithLastError).
			return fmt.Errorf("workflow intake stopped: %w", natsauth.WithLastError(err, w.conn.Load()))
		}
		return nil
	})
	group.Go(func() error {
		w.outbox.Run(store.ForConcurrentWorker(running))
		return nil
	})
	group.Go(func() error {
		w.pollHoldRelease(store.ForConcurrentWorker(running))
		return nil
	})
	group.Go(func() error {
		w.refreshRepositories(store.ForConcurrentWorker(running))
		return nil
	})
	group.Go(func() error {
		w.reconnectWatchdog(store.ForConcurrentWorker(running))
		return nil
	})
	group.Go(func() error {
		w.tickController(store.ForConcurrentWorker(running))
		return nil
	})
	group.Go(func() error {
		w.tickEntrySweep(store.ForConcurrentWorker(running))
		return nil
	})
	if w.rates != nil {
		group.Go(func() error {
			w.rates.run(running)
			return nil
		})
	}
	group.Go(func() error {
		w.wakeAtLingerDeadlines(store.ForConcurrentWorker(running))
		return nil
	})
	group.Go(func() error {
		w.readDeliveryRank(store.ForConcurrentWorker(running))
		return nil
	})
	group.Go(func() error {
		// The start read is the daemon's one read of every issue in the workflow: it covers the
		// deliveries GitHub made while the daemon was down, which nothing redelivers.
		w.readIssuesAtStart(store.ForConcurrentWorker(running))
		return nil
	})
	group.Go(func() error {
		w.readHandedOff(store.ForConcurrentWorker(running))
		return nil
	})
	group.Go(func() error {
		w.readMergeStates(store.ForConcurrentWorker(running))
		return nil
	})
	group.Go(func() error {
		w.tickIdle(store.ForConcurrentWorker(running))
		return nil
	})
	group.Go(func() error {
		w.tickWakes(store.ForConcurrentWorker(running))
		return nil
	})
	group.Go(func() error {
		w.releaseReadied(store.ForConcurrentWorker(running))
		return nil
	})
	group.Go(func() error {
		// A notice the listener accepted but could not forward is queued again (outbox.rehold).
		// Each re-hold runs on the subscription's own goroutine, beside every lane of the outbox,
		// so it takes a mark of its own rather than the one this goroutine waits on.
		sub, err := subscribeNoticeExceptions(w.conn.Load(), func(data []byte) {
			if err := w.outbox.rehold(store.ForConcurrentWorker(running), data); err != nil {
				w.log.Error("role-lane exception not re-held", "error", err)
			}
		})
		if err != nil {
			return err
		}
		<-running.Done()
		return sub.Unsubscribe()
	})
	group.Go(func() error {
		select {
		case err := <-w.failed:
			return fmt.Errorf("workflow supervision fact: %w", err)
		case <-running.Done():
			return nil
		}
	})
	return group.Wait()
}

// defaultHoldPollInterval is pollHoldRelease's production ticker period.
const defaultHoldPollInterval = 2 * time.Second

// defaultHoldWarnAfter and defaultHoldWarnEvery bound the watchdog log a hold that has not
// released gets: a Dispatch event whose transaction always fails (an unmet precondition, a
// programming bug) holds the ack floor below it until the intake gives the event up, no sooner
// than an hour after its first failure (intake's giveUpDue), and nothing else says why a labeled
// root waits that long.
const (
	defaultHoldWarnAfter = 2 * time.Minute
	defaultHoldWarnEvery = 5 * time.Minute
)

// positionReader is pollHoldRelease's only dependency on the Dispatch consumer: reading its
// current position. A test substitutes one that fails on demand to prove the poll logs and
// retries rather than silently ending the hold.
type positionReader interface {
	DispatchPosition(ctx context.Context) (intake.DispatchConsumerPosition, error)
}

// pollHoldRelease is the boot-owned release: while
// admission holds anything back, it re-reads the Dispatch consumer's own position on a ticker and
// applies each changed reading as a synthetic fact, independent of any message delivery. A quiet
// stream after its last backlog message delivers nothing further to trigger a release the old
// per-delivery hook depended on, and Ack() does not wait for the server: a position read taken
// immediately after a delivery's own ack can still see the previous one. This ticker is what
// eventually observes the ack once JetStream has applied it, bounded by its own period, and what
// closes a hold nothing will ever redeliver — the recreated-consumer and outbox-lag cases alike.
// A failed read or a failed apply is logged and retried on the next tick — last only adopts a
// position once ApplyFact for it has actually committed, so an unchanged reading after either
// kind of failure is retried rather than skipped as already seen; the hold never ends on the
// strength of an error.
// The event id folds in the project and this boot (bootID): processed_events is one table
// shared by every project's daemon, and a stream a later boot recreates would otherwise repeat an
// earlier boot's (ack floor, idle) pairs and have its own release swallowed as a duplicate of one
// that ran under the old boot. It folds in the hold too, admission's count of its holds and the
// target the hold waits for: a repository's recovery can hold again in the same boot (the boot's
// hold is not the only one), and its release can read the same (ack floor, idle) as an earlier
// hold's, which would otherwise be applied as that earlier release's duplicate, or skipped as
// the reading last applied, and the hold never released.
func (w *workflowRuntime) pollHoldRelease(ctx context.Context) {
	w.pollHoldReleaseWith(ctx, w.consumers)
}

func (w *workflowRuntime) pollHoldReleaseWith(ctx context.Context, reader positionReader) {
	interval := w.holdPollInterval
	if interval <= 0 {
		interval = defaultHoldPollInterval
	}
	warnAfter, warnEvery := w.holdWarnAfter, w.holdWarnEvery
	if warnAfter <= 0 {
		warnAfter = defaultHoldWarnAfter
	}
	if warnEvery <= 0 {
		warnEvery = defaultHoldWarnEvery
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	var last intake.DispatchConsumerPosition
	var lastHold uint64
	haveLast := false
	var heldSince, warnedAt time.Time
	wasHeld := false
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
		if !w.admission.Held() {
			haveLast, heldSince, warnedAt = false, time.Time{}, time.Time{}
			if wasHeld {
				// The hold just cleared: a record a held key's own recording put down between an
				// earlier release's commit and its commit hook (which cleared pending) may still be
				// sitting in the waiting line, held back by that same release's own promote, which
				// ran before pending was actually cleared. One more pass, now that pending is
				// provably empty, promotes it without waiting on an unrelated fact to notice. A
				// fresh, never-reused event id (a closing pass never repeats a boot's own position
				// reading) keeps ApplyFact from treating it as the duplicate of whatever position
				// last released the hold. A failure is retried on the poll's own schedule, same as
				// a failed position apply: wasHeld only clears once the pass actually succeeds.
				if err := w.promoteAfterHoldClears(ctx); err != nil {
					w.log.Warn("apply the post-release promote failed", "error", err)
					continue
				}
			}
			wasHeld = false
			continue
		}
		wasHeld = true
		if heldSince.IsZero() {
			heldSince = time.Now()
		}
		position, err := reader.DispatchPosition(ctx)
		if err != nil {
			w.log.Error("read Dispatch consumer position for a held release", "error", err)
			continue
		}
		// This never releases on the strength of the timer — only a Reached position does that,
		// through the ApplyFact below — so a stuck hold stays stuck, but an operator now sees why:
		// the target it is waiting for and its current ack floor. Not the stream sequence stuck
		// behind that floor: the notification stream also carries GitHub subjects interleaved with
		// Dispatch's, so ack_floor+1 can name a message that has nothing to do with this hold.
		if waiting := time.Since(heldSince); waiting >= warnAfter && time.Since(warnedAt) >= warnEvery {
			warnedAt = time.Now()
			w.log.Warn("admission: a hold has not released", "waiting", waiting.Round(time.Second),
				"target", w.admission.Target(), "ack_floor", position.AckFloorStream)
		}
		hold := w.admission.Holds()
		if haveLast && position == last && hold == lastHold {
			continue
		}
		eventID := fmt.Sprintf("dispatch-position:%s:%s:%d:%d:%d:%t", w.dispatchProject, w.bootID, hold, w.admission.Target(), position.AckFloorStream, position.Idle)
		if _, err := intake.ApplyFact(ctx, w.pool, "dispatch", eventID, position, w.handlers...); err != nil {
			w.log.Warn("apply Dispatch consumer position failed", "error", err)
			continue
		}
		last, lastHold, haveLast = position, hold, true
	}
}

// defaultReconnectPollInterval is reconnectWatchdog's ticker period.
const defaultReconnectPollInterval = 10 * time.Second

// defaultReconnectWarnEvery bounds how often reconnectWatchdog logs while NATS has not
// reconnected. natsauth.ReconnectForever never gives up, and natsauth.LogEvents logs a
// disconnect and a reconnect once each, so a non-auth failure that keeps repeating — a server
// that accepts the TCP connection but never completes the protocol handshake, say — retries
// silently behind that one "NATS connection lost" line, in RECONNECTING, with nothing further to
// say so. A fatal server -ERR still closes the connection and exits loud (natsauth.LogEvents'
// ClosedCB, workflow.connect's own failure path), and so does a seed's, or no credential's,
// repeated authorization failure. The service token's connection retries a repeated authorization
// failure instead (natsauth.ConnectService: natscred.Service sets nats.go's IgnoreAuthErrorAbort),
// since the NATS auth service refuses a token while it cannot read the key set of the token's
// issuer, so it too can go on forever retrying, never closing, never reconnecting, with only its
// refusal report, at most once a minute, to say so. This watchdog covers the case
// ReconnectForever otherwise leaves silent, forever retrying, never closing, never reconnecting,
// and reports the token's refused reconnects while they last as well.
const defaultReconnectWarnEvery = 3 * time.Minute

// connStatus is reconnectWatchdog's only dependency on *nats.Conn: a test substitutes a fake that
// reports disconnected, with a LastError, on demand.
type connStatus interface {
	IsConnected() bool
	LastError() error
}

// reconnectWatchdog logs a warn once the downtime since conn last connected reaches
// reconnectWarnEvery, and every reconnectWarnEvery after that while conn stays disconnected —
// never on the first poll that merely finds it down, which would log a downtime near zero and
// make this almost as noisy as nats.go's own reconnect wait. Each warn names the downtime so far
// and conn's own LastError, usually empty during a plain refused dial (nats.go clears its own
// last-seen error on every failed attempt) and naming the failure's own cause while a handshake
// keeps failing (nats.go leaves that one in place across attempts), so an operator reading the
// log sees that NATS has been down, for how long, and why when nats.go has anything to say,
// instead of just the one disconnect line a reconnect that keeps failing never reaches a
// reconnected or a closed line to follow.
func (w *workflowRuntime) reconnectWatchdog(ctx context.Context) {
	w.reconnectWatchdogWith(ctx, w.conn.Load())
}

func (w *workflowRuntime) reconnectWatchdogWith(ctx context.Context, conn connStatus) {
	interval := w.reconnectPollInterval
	if interval <= 0 {
		interval = defaultReconnectPollInterval
	}
	warnEvery := w.reconnectWarnEvery
	if warnEvery <= 0 {
		warnEvery = defaultReconnectWarnEvery
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	var disconnectedSince, warnedAt time.Time
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
		if conn.IsConnected() {
			disconnectedSince, warnedAt = time.Time{}, time.Time{}
			continue
		}
		if disconnectedSince.IsZero() {
			disconnectedSince = time.Now()
		}
		downtime := time.Since(disconnectedSince)
		if downtime < warnEvery || (!warnedAt.IsZero() && time.Since(warnedAt) < warnEvery) {
			continue
		}
		// The last error by its class (natsconn.ConnectionClass): a failed redial's names the server
		// by its host and port.
		w.log.Warn("NATS has not reconnected", "downtime", downtime.Round(time.Second).String(), "error", natsconn.ConnectionClass(conn.LastError()))
		warnedAt = time.Now()
	}
}

// firstControllerTick is how soon after the runtime starts it applies its first ControllerTick:
// a daemon restarted more often than the interval would otherwise never tick at all. A runtime's
// controllerFirstWake, set only by a test, replaces it.
const firstControllerTick = time.Minute

// tickController applies a ControllerTick fact once shortly after the runtime starts
// (firstControllerTick, or the interval when that is shorter) and then every controllerWake, so
// admission wakes the controller even when no event arrives: the last tree finishing, a tree
// waiting on a refused root claim, or a quiet day would otherwise leave the controller idle and the
// daily report unposted until the next wake. Each tick's event id is its
// own (the project, this boot, and the tick's time), since processed_events is shared by every
// project's daemon. A failed apply is logged, and the next tick tries again. A test's
// controllerTicks, when set, is the one source of ticks.
func (w *workflowRuntime) tickController(ctx context.Context) {
	if w.controllerTicks != nil {
		for {
			select {
			case <-ctx.Done():
				return
			case at := <-w.controllerTicks:
				w.applyControllerTick(ctx, at)
			}
		}
	}
	interval := w.controllerWake
	if interval <= 0 {
		interval = time.Hour
	}
	delay := firstControllerTick
	if w.controllerFirstWake > 0 {
		delay = w.controllerFirstWake
	}
	first := time.NewTimer(min(delay, interval))
	defer first.Stop()
	select {
	case <-ctx.Done():
		return
	case at := <-first.C:
		w.applyControllerTick(ctx, at)
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case at := <-ticker.C:
			w.applyControllerTick(ctx, at)
		}
	}
}

// entrySweepInterval is how often the daemon converges the phase entries with no fact of its
// project arriving (tickEntrySweep). The difference a sweep closes is a role waiting for work
// its record already names, so a minute is short enough that no worker waits long for it, and
// each run is one admission read of the project's issues, slots and line facts, which every pass
// already makes (the pass rule on admit's Admission.Apply).
const entrySweepInterval = time.Minute

// entrySweepPeriod is the period tickEntrySweep runs at: override, the runtime's own entrySweep
// that a test shortens, where one is set, and entrySweepInterval where none is, which is what
// the shipped binary runs. It is a function of its own so a test reads the period a daemon with
// no override sweeps at, and not the constant alone.
func entrySweepPeriod(override time.Duration) time.Duration {
	if override > 0 {
		return override
	}
	return entrySweepInterval
}

// tickEntrySweep applies an intake.EntrySweep fact every entrySweepPeriod (entrySweepInterval,
// or the runtime's own entrySweep, which a test shortens), so a role behind the entry its phases
// row names is sent that entry's work, and the controller is woken for a stalled root architect,
// even where nothing else happens in the project: an admission pass runs on the facts the pass
// rule names (admit's Admission.Apply), and a quiet project raises none. Each run's event id is
// its own — the word, the project, this boot and the run's time — since processed_events is
// shared by every project's daemon. A failed apply is logged, and the next run tries again, as
// applyControllerTick does.
//
// The same tick queues the reconcile of each tree's news of its approved design that
// record.OwedNews owes and no queued row will reconcile (queueOwedDesignNews): the backstop for
// news no fact queued a row for, which queues nothing while the project is paused, as the gate of
// the entry sweep's fact answers no then. A failed pass is logged, and the next tick tries again.
func (w *workflowRuntime) tickEntrySweep(ctx context.Context) {
	ticker := time.NewTicker(entrySweepPeriod(w.entrySweep))
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case at := <-ticker.C:
			w.applyEntrySweep(ctx, at)
			if err := w.queueOwedDesignNews(ctx); err != nil {
				w.log.Warn("queue the reconcile of the news each tree is owed failed", "error", err)
			}
		}
	}
}

// applyEntrySweep applies one sweep, when one is owed. The fact itself reads nothing before it:
// every handler decides inside the fact's own transaction, and what the sweep judges is the
// daemon's own record. What runs before it is the gate — the very selections the sweep's pass
// acts on, asked as the one question this package has of them (admit's OwesEntryWork), in a
// read-only transaction of its own and outside the fact lock: whether any role of this project is
// owed the work of the entry its phases row names (the selection admit's resumeSlottedWorkers
// sends the work of), or, where none is, whether an arm of the stall reading holds for a slotted
// root's architect that no wake has told the controller yet (the wakes that pass sends after its
// sends). So a stall alone runs a sweep within a period of the arm holding, in a project where no
// other fact arrives, and once its wake is told the gate is shut again. The fact takes the one
// lock every fact takes and writes a row of processed_events. The gate asks admission whether
// work is due and workflow whether a technical review's merge-state wait expired.
// A read that fails is logged. The next run asks again.
func (w *workflowRuntime) applyEntrySweep(ctx context.Context, at time.Time) {
	owed, err := w.owesEntryWork(ctx)
	if err != nil {
		w.log.Warn("read whether any role is owed the work of its phase entry failed", "error", err)
		return
	}
	if !owed {
		return
	}
	eventID := fmt.Sprintf("entry-sweep:%s:%s:%d", w.dispatchProject, w.bootID, at.UnixNano())
	if _, err := intake.ApplyFact(ctx, w.pool, "entry-sweep", eventID, intake.EntrySweep{}, w.handlers...); err != nil {
		w.log.Warn("apply the entry sweep failed", "error", err)
	}
}

// owesEntryWork reads both reasons for applying the sweep in one read-only transaction.
func (w *workflowRuntime) owesEntryWork(ctx context.Context) (bool, error) {
	var owed bool
	err := store.TransactWith(ctx, w.pool, pgx.TxOptions{AccessMode: pgx.ReadOnly}, func(ctx context.Context, tx pgx.Tx) error {
		var err error
		owed, err = w.admission.OwesEntryWork(ctx, tx)
		if err != nil || owed {
			return err
		}
		owed, err = workflow.HasDeferredReviewDue(ctx, tx, w.records, w.dispatchProject, time.Now().UTC())
		return err
	})
	return owed, err
}

// promoteAfterHoldClears applies one synthetic DispatchConsumerPosition fact, its event id never
// reused, once nothing is held: Admission.Apply routes any DispatchConsumerPosition straight to
// release, which — with pending now provably empty — promotes exactly as a normal promote() would,
// picking up any candidate a held key's own recording left waiting behind it. The position's
// own values do not matter here: caughtUp is false whenever pending is empty, so release only
// reaches its own promoteHolds call, never re-applies a summary.
func (w *workflowRuntime) promoteAfterHoldClears(ctx context.Context) error {
	eventID := fmt.Sprintf("dispatch-position:%s:%s:closing:%d", w.dispatchProject, w.bootID, time.Now().UnixNano())
	_, err := intake.ApplyFact(ctx, w.pool, "dispatch", eventID, intake.DispatchConsumerPosition{}, w.handlers...)
	return err
}

// claimReady records an architect whose claim is ready, for releaseReadied to release the notices
// waiting for a later attempt that it owns (outbox.releaseWaiting): a relaunched architect is told
// what it missed at once, ahead of what follows. The ready route calls it before it answers the
// agent, so it only records the claim and wakes the release.
func (w *workflowRuntime) claimReady(c supervise.Claim) {
	if c.Role != claim.RoleArchitect {
		return
	}
	w.readied.add(c.Token)
}

// taskConfirmed applies the fact that a role's agent took the work the daemon gave it
// (supervise's Deps.TaskConfirmed): admission decides on it whether a root whose architect owed
// that task now waits on a person (workflow's ReconcileAwaiting), which otherwise waits for the
// next tick. The machine calls it inside its own decision, so the fact is applied on a goroutine
// of its own, bounded by readyReleaseTimeout; a failure is logged and not the daemon's end, since
// the tick decides the same thing again.
func (w *workflowRuntime) taskConfirmed(c supervise.Claim) {
	if c.Issue == "" || c.Role == claim.RoleController {
		return
	}
	go func() {
		// This goroutine runs beside the machine that started it and every other, so it takes a
		// hold mark of its own (store.ForConcurrentWorker).
		ctx, cancel := context.WithTimeout(store.ForConcurrentWorker(context.Background()), readyReleaseTimeout)
		defer cancel()
		fact := intake.TaskConfirmed{Issue: c.Issue, Role: c.Role, Generation: c.Generation}
		id, delivery := fmt.Sprintf("task-confirmed:%s:%d", c.Token, c.Generation), ""
		if p := c.Pending; p != nil {
			id, delivery = fmt.Sprintf("task-confirmed:%s:%s", c.Token, p.ID), p.ID
		}
		_, err := intake.ApplyFact(ctx, w.pool, "supervise", id, fact, w.handlers...)
		if err != nil {
			w.log.Warn("apply the confirmation of a task", "claim", c.Token, "error", err)
		}
		if w.taskConfirmedApplied != nil {
			w.taskConfirmedApplied(c.Token, delivery, err)
		}
	}()
}

// sessionLost applies the fact that a claim forgot its recorded session, for cause (supervise's
// Deps.SessionLost): the workflow tells the issue and its architect. The machine tells it at the
// forget, before it spawns the fresh agent that takes the session's place, with the claim as the
// forget left it, so c.Abandoned.Session is the session forgotten, which the fact carries. The
// event id names that session, so one forget of a session is one fact, however many launches
// forget it: the forget is in memory alone until the fresh agent's launch writes the claim, and a
// daemon stop between the two — a fresh spawn waiting on its pod, say — leaves the claim recording
// the session, which the next boot's launch forgets again at a generation of its own. That second
// fact is marked applied already (intake.ApplyFact), so nobody is told twice. Telling only after
// the claim is written would not do: the fact commits on a goroutine of its own
// (applySessionFact), so a stop between the write and the tell would tell nobody at all.
func (w *workflowRuntime) sessionLost(c supervise.Claim, cause supervise.SessionLoss, detail string) {
	w.applySessionFact(c, fmt.Sprintf("session-lost:%s:%s", c.Token, c.Abandoned.Session),
		intake.SessionLost{Issue: c.Issue, Role: c.Role, Claim: intake.NamedClaim(c), Detail: detail, Cause: cause, Session: c.Abandoned.Session},
		"apply a claim's lost session", false)
}

// sessionStoreFault applies the fact that a start could not reach the session store at all
// (supervise's Deps.SessionStoreFault): the workflow tells the issue and the controller. The
// machine decides how often this is called — at the first such start, then hourly — so each call
// is a report, and the event id names the moment rather than the launch.
func (w *workflowRuntime) sessionStoreFault(c supervise.Claim, detail string) {
	w.applySessionFact(c, fmt.Sprintf("session-store-fault:%s:%d", c.Token, time.Now().UnixNano()),
		intake.SessionStoreFault{Issue: c.Issue, Role: c.Role, Detail: detail}, "apply a session store fault", false)
}

// startAtRefused tells the owning architect that the shim refused to start a next change's working
// copy at its branch (supervise's Deps.StartAtRefused), in one `next-change-workspace` notice with
// the shim's words: a person or the architect resolves the branch by the refusal's ways out, and
// the task waits for that, charged nothing. It answers nil only once the notice's row has
// committed, in its own transaction under ctx, the machine's claim-write deadline, since the
// machine marks the task told on that answer alone. An error is the notice's enqueue failing, and
// the task's next refusal tells again.
//
// Each task is told once (startAtRefusedSource): the notice's transaction marks the claim and the
// task (startAtRefusedKey), and a mark that stands already enqueues nothing and answers nil. The
// machine's own mark (supervise's StartAt.Told) reaches the store only with the delivery's next
// write, so a machine rebuilt over a row that never held it, after the store refused that write for
// good, or a daemon that stopped between the notice's commit and that write, asks for the telling
// again.
func (w *workflowRuntime) startAtRefused(ctx context.Context, c supervise.Claim, d supervise.Delivery, reason string) error {
	if c.Issue == "" || c.Role == claim.RoleController {
		return nil
	}
	row, err := record.NewOutboxRow(c.Issue, startAtRefusedNotice(c, d, reason), time.Now().UTC())
	if err != nil {
		return err
	}
	if err := store.TransactWith(ctx, w.pool, pgx.TxOptions{}, func(ctx context.Context, tx pgx.Tx) error {
		fresh, err := w.records.MarkProcessed(ctx, tx, startAtRefusedSource, startAtRefusedKey(c, d))
		if err != nil || !fresh {
			return err
		}
		return w.records.Enqueue(ctx, tx, row)
	}); err != nil {
		return fmt.Errorf("queue the notice that %s's working copy did not start at its branch: %w", c.Token, err)
	}
	return nil
}

// startAtRefusedSource is the processed-events source of a task whose refused start the owning
// architect was told of (startAtRefused), keyed by startAtRefusedKey.
const startAtRefusedSource = "start-at-refused"

// startAtRefusedKey names d, a task of claim c whose start the shim refused, for startAtRefusedSource:
// the claim's token, the task's generation and phase entry, and the branch it starts at. Its
// delivery id is not part of it: the id can change while the task stays the same (supervise's
// rotateTaskID), and every rewrite of the task keeps these four (rewritePending).
func startAtRefusedKey(c supervise.Claim, d supervise.Delivery) string {
	return fmt.Sprintf("%s:%d:%d:%s", c.Token, d.Generation, d.Entry, d.StartAt.Bookmark)
}

// startAtRefusedNotice is the owning architect's notice of a start the shim refused: which role's
// task waits, at which branch, and the shim's words as the daemon keeps a far side's text.
func startAtRefusedNotice(c supervise.Claim, d supervise.Delivery, reason string) record.Notice {
	return record.Notice{Kind: "next-change-workspace", Role: c.Role, Phase: d.Phase,
		Reason: fmt.Sprintf("The %s's task of the next change of %s, written before the change's working copy was started at %s, waits. Its shim did not start the working copy there. The shim answered: %s",
			c.Role, c.Issue, d.StartAt.Bookmark, storetext.FarSideError(reason))}
}

// branchStarted reads whether the issue's mark that a start of its working copy at its branch
// ran stands at d's generation (supervise's Deps.BranchStarted, record.Issue.BranchStartedGeneration):
// the send of a task of a next change written before the generation's start at the branch ran
// reads it before its start and starts nothing where it stands, since another task of the
// generation started the working copy and a worker may have worked in it since. It reads in its
// own transaction under ctx, the machine's claim-write bound.
// A claim of the controller, which works no checkout, and one of no issue read no mark and answer
// false, as startAtRefused tells nobody of them; so does an issue with no record.
func (w *workflowRuntime) branchStarted(ctx context.Context, c supervise.Claim, d supervise.Delivery) (bool, error) {
	if c.Issue == "" || c.Role == claim.RoleController {
		return false, nil
	}
	var started bool
	if err := store.TransactWith(ctx, w.pool, pgx.TxOptions{AccessMode: pgx.ReadOnly}, func(ctx context.Context, tx pgx.Tx) error {
		issue, err := w.records.Issue(ctx, tx, c.Issue)
		started = err == nil && issue != nil && issue.BranchStartedGeneration >= d.Generation
		return err
	}); err != nil {
		return false, fmt.Errorf("read whether %s's working copy started at its branch in generation %d: %w", c.Issue, d.Generation, err)
	}
	return started, nil
}

// markBranchStarted raises the issue's mark to d's generation once the send of a task of a next
// change, written before the generation's start at the branch ran, started the working copy there
// (supervise's Deps.MarkBranchStarted, record.Store.MarkBranchStarted), before that task's prompt.
// It answers nil only once the mark has committed, in its own transaction under ctx, the machine's
// claim-write bound, since the send's prompt goes on that answer alone. The store's statement only
// raises the mark, so the write each later send of the task makes again, and a late one of an
// earlier generation, changes nothing. A claim of the controller and one of no issue write no mark.
func (w *workflowRuntime) markBranchStarted(ctx context.Context, c supervise.Claim, d supervise.Delivery) error {
	if c.Issue == "" || c.Role == claim.RoleController {
		return nil
	}
	if err := store.TransactWith(ctx, w.pool, pgx.TxOptions{}, func(ctx context.Context, tx pgx.Tx) error {
		return w.records.MarkBranchStarted(ctx, tx, c.Issue, d.Generation)
	}); err != nil {
		return fmt.Errorf("mark that %s's working copy started at its branch in generation %d: %w", c.Issue, d.Generation, err)
	}
	return nil
}

// claimWriteRefused applies the fact that the store refused a claim write for good (supervise's
// Deps.ClaimWriteRefused): the workflow tells the architect that providerErrorRunReached's rule
// names and the controller (workflow's claimWriteRefused). The machine tells it inside the refused
// decision, once for each refusal, with the claim as memory held it; the event id names the claim,
// the refused claim's generation, the SQLSTATE and the constraint, so a second refusal with the
// same key, made again at the next window or by the next boot's machine over the same row, tells
// nobody. A claim whose every write is refused makes that second refusal at each probe interval, so
// it is read as applied first (intake.Applied) and opens no fact transaction, which would wait on
// the daemon's one fact lock only to skip it. A refusal the store made in Go has no SQLSTATE, and
// its rule word stands in the constraint's place (supervise.RowRefusedError.Rule), so its id has an
// empty SQLSTATE between two colons. The controller's own claim and a claim with no issue are told
// to nobody (applySessionFact): the refusal's line in the machine's log is the whole of its record.
func (w *workflowRuntime) claimWriteRefused(r supervise.WriteRefusal) {
	c := r.Claim
	w.applySessionFact(c, fmt.Sprintf("claim-write-refused:%s:%d:%s:%s", c.Token, c.Generation, r.SQLState, r.Constraint),
		intake.ClaimWriteRefused{Issue: c.Issue, Role: c.Role, Tree: c.Tree, Store: r.Store, Stored: r.Stored, Refused: c.State,
			Generation: c.Generation, SQLState: r.SQLState, Constraint: r.Constraint},
		"apply a claim write the store refused", true)
}

// applySessionFact applies one of the facts a machine tells inside its own decision — the two
// session facts and a refused claim write — on a goroutine of its own, bounded by
// readyReleaseTimeout, so none of them waits for the database. A failure is logged and is not the
// daemon's end — the report is a report, and what it describes has already been decided. A claim
// on no issue, the daemon's own controller, has nobody to tell. repeats is a fact whose id the
// machine tells again and again: one already applied is read so first (intake.Applied), outside
// the fact lock, and not applied again.
func (w *workflowRuntime) applySessionFact(c supervise.Claim, id string, fact intake.Fact, what string, repeats bool) {
	if c.Issue == "" || c.Role == claim.RoleController {
		return
	}
	go func() {
		// This goroutine runs beside the machine that started it and every other, so it takes a
		// hold mark of its own (store.ForConcurrentWorker).
		ctx, cancel := context.WithTimeout(store.ForConcurrentWorker(context.Background()), readyReleaseTimeout)
		defer cancel()
		// A read that fails decides nothing: the apply below skips an applied id under the lock.
		if repeats {
			if applied, err := intake.Applied(ctx, w.pool, "supervise", []string{id}); err == nil && applied[id] {
				return
			}
		}
		if _, err := intake.ApplyFact(ctx, w.pool, "supervise", id, fact, w.handlers...); err != nil {
			w.log.Warn(what, "claim", c.Token, "error", err)
		}
	}()
}

// providerErrorRunReached tells who must know that a role's turns keep ending in a provider error
// (supervise's Deps.ProviderErrorRunReached), and it is one of the two places that say who that is,
// with the provider-errors paragraph of docs/site/src/content/docs/legion/troubleshooting.md, which
// changes with it:
//
//   - a run of a phase worker's claim tells the architect that owns the issue and the project's
//     controller;
//   - a run of the tree root's architect's own claim tells the controller alone (tellsArchitect);
//   - a run of a child's own architect's claim tells the architect above that child
//     (record.NoticeStartsAtParent) and the controller.
//
// The machine counts the run and decides when to tell, and this names the notice kind, since
// supervise records nothing of internal/record. An architect is told in a notice row, which the
// notice executor delivers, waking it where its pod was released (deliverNotice,
// wakeForDelivery): narrowing the work the provider keeps refusing is the architect's. The
// controller is told in a row of its own, since compacting the agent's session or starting that
// agent in a fresh session is the controller's; admission's own check stops a second controller
// notice while one still waits in the outbox (TellController). The two rows are one transaction.
// The machine calls it inside its own decision, so the notices are queued on a goroutine of their
// own, bounded by readyReleaseTimeout; a failure is logged and is not the daemon's end, since the
// run goes on and the task is sent again either way.
func (w *workflowRuntime) providerErrorRunReached(c supervise.Claim, reason string) {
	if c.Issue == "" || w.admission == nil {
		return
	}
	notice := record.Notice{Kind: record.ProviderErrorsNotice, Role: c.Role, Reason: reason}
	// The tree root's architect's own run tells no architect. The architect copy would reach the
	// failing claim itself, since no architect stands above the root (OwningIssue's walk from the
	// root ends at the root). Waking a session whose provider keeps refusing it adds one more
	// failing turn, and compacting or refreshing that session is the controller's work, which the
	// controller's notice already carries. A child's own architect's run does tell an architect:
	// the notice's walk starts at the child's parent (record.NoticeStartsAtParent), so the
	// architect above the child hears it, which is who can narrow that child's work.
	tellsArchitect := !claim.IsTreeArchitect(c.Role, c.Issue, c.Tree)
	// Only the controller's notice names the claim, and only where it is not the role's own token
	// (record.Notice.Claim, intake.NamedClaim): the claim is the key of admission's check for a
	// waiting notice (record.NoticePerClaim), since two claims can hold one role of an issue (record.WorkerClaim).
	told := record.ControllerNotice(notice)
	told.Claim = intake.NamedClaim(c)
	go func() {
		// This goroutine runs beside the machine that started it and every other, so it takes a
		// hold mark of its own (store.ForConcurrentWorker). The notices are their own transaction,
		// so it owns the commit hook their writes register (projectRecords, store.OnCommit), as
		// ApplyFact does for a fact's rows: each row's lane is woken once the two commit.
		ctx, cancel := context.WithTimeout(store.ForConcurrentWorker(context.Background()), readyReleaseTimeout)
		defer cancel()
		if err := store.Transact(ctx, w.pool, func(ctx context.Context, tx pgx.Tx) error {
			if tellsArchitect {
				row, err := record.NewOutboxRow(c.Issue, notice, time.Now().UTC())
				if err != nil {
					return err
				}
				if err := w.records.Enqueue(ctx, tx, row); err != nil {
					return err
				}
			}
			return w.admission.TellController(ctx, tx, told, c.Issue)
		}); err != nil {
			w.log.Warn("queue the provider-errors notices of a run of provider errors", "claim", c.Token, "tellsArchitect", tellsArchitect, "error", err)
		}
	}()
}

// releaseReadied releases, until ctx ends, the waiting notices of the architects claimReady
// recorded: each wake takes every architect recorded since the last one, in one release.
func (w *workflowRuntime) releaseReadied(ctx context.Context) {
	for {
		architects, ok := w.readied.take(ctx)
		if !ok {
			return
		}
		if len(architects) == 0 {
			continue
		}
		release, cancel := context.WithTimeout(ctx, readyReleaseTimeout)
		err := w.outbox.releaseWaiting(release, architects...)
		cancel()
		if err != nil && ctx.Err() == nil {
			w.log.Error("release the notices waiting for ready architects", "architects", architects, "error", err)
		}
	}
}

// closeNATS closes the workflow's Envoy NATS connection and nothing else, so run can close it at
// the stop's budget without waiting for the rest of stop. It is safe on a nil runtime, as stop is,
// and safe to call more than once and from any goroutine: nats.Conn.Close is idempotent, and the
// connection is read through an atomic pointer.
func (w *workflowRuntime) closeNATS() {
	if w == nil {
		return
	}
	if conn := w.conn.Load(); conn != nil {
		conn.Close()
	}
}

// stop stamps the boot the runtime still answers for (stampRecordedBoot), a boot that returns
// before it is ready, while the store is still open, then closes the workflow's connections
// (closeNATS) and ends every token_command its token manager still runs (appauth.Manager.Close),
// waiting for each to exit, so a command waiting on a person's approval does not outlive the
// daemon. Each return of run before it takes the boot over (takeBoot) calls it before it closes
// the store.
func (w *workflowRuntime) stop() {
	if w == nil {
		return
	}
	w.stampRecordedBoot()
	w.closeNATS()
	if closer, ok := w.tokens.(interface{ Close() }); ok {
		closer.Close()
	}
	if w.ownsTransport {
		// An owned counter must not outlive this workflow in a later boot or test.
		githubrest.SetTransport(nil)
	}
}
