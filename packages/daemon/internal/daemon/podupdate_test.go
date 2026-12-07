package daemon

// The update-round sweep: a running issue pod whose configuration has drifted is replaced once
// every worker the round asks has done the steps of its update message (supervise.UpdateTask)
// and answered, no turn runs and no claim's activity report holds the round (roundEnd.holding),
// or at the round's bound whatever they said (podupdate_bound_test.go holds the bound). These
// tests drive the real supervision — real machines over a real Postgres, with the runtime faked —
// one sweep at a time, as the orphan sweep's tick calls it, and read what the store, the runtime
// and the outbox then hold. The rig's clock is held, so every test here that moves no clock
// decides before the round's bound.
//
// Each rig seeds one issue's claims in Postgres, restores them as a boot does, and ticks by hand:
// the sweep reads the claims the store holds, so a tick sees exactly what the previous tick's
// decisions wrote. The outbox is the daemon's own (workflowRuntime.enqueueOutbox), so a notice or
// a message the sweep writes is a real row of the real table.

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/sjawhar/legion/daemon/internal/api"
	"github.com/sjawhar/legion/daemon/internal/claim"
	"github.com/sjawhar/legion/daemon/internal/config"
	"github.com/sjawhar/legion/daemon/internal/ghrepo"
	"github.com/sjawhar/legion/daemon/internal/intake"
	"github.com/sjawhar/legion/daemon/internal/notify"
	"github.com/sjawhar/legion/daemon/internal/phase"
	"github.com/sjawhar/legion/daemon/internal/record"
	"github.com/sjawhar/legion/daemon/internal/runtime"
	"github.com/sjawhar/legion/daemon/internal/runtime/fake"
	"github.com/sjawhar/legion/daemon/internal/runtime/sandbox"
	"github.com/sjawhar/legion/daemon/internal/store"
	"github.com/sjawhar/legion/daemon/internal/supervise"
	"github.com/sjawhar/legion/daemon/internal/testwait"
	"github.com/sjawhar/legion/daemon/internal/wait"
	"github.com/sjawhar/legion/daemon/internal/workflow"
)

const (
	podUpdateProject = "legion"
	podUpdateIssue   = "LEGION-484"
	// podUpdatePod is the pod every role of the issue runs in, as a sandbox locator records it.
	podUpdatePod = "9d3f0c7a-2b41-4a39-9f6b-6c1d0a7e5b22"
	// podUpdateRound is what the sweep names the round of that pod.
	podUpdateRound = "pod:" + podUpdatePod
	// podUpdateGrace is the round's bound, as legion.yaml's pod_update_grace_minutes sets it: the
	// shipped thirty minutes. The rig's clock is held, so a round reaches its bound only where a
	// test moves the clock there (podUpdateBound).
	podUpdateGrace = 30 * time.Minute
	// podUpdateRepo is the repository the issue's record holds and the pod was built from: the
	// two agree, as they do for every issue no correction has moved, so the sweep reads no
	// repository reason (groupDrift). A test that moves the record scripts both.
	podUpdateRepo = "acme/widgets"
	// podUpdateSilence is the next, as legion.yaml's worker_silence_minutes sets it: how long a
	// phase worker's last recorded step may be in the past before the silence sweep reads that
	// worker as one nothing will prompt (config.Config.WorkerSilence). It is the shipped default.
	podUpdateSilence = 30 * time.Minute
	// podUpdateDrift is the drift the fake runtime reports for the issue's pod: the ServiceAccount
	// moved, a kind that breaks a pod, so it opens a round at once (breaking). A pod whose drift
	// only drains opens no round at all (TestADrainingDriftOpensNoRound), so every test of what a
	// round does scripts a drift that breaks.
	podUpdateDrift = "account default, now legion-worker"
	// podUpdateKeptDrift is a drift of the kind a launch keeps the pod for and starts its role
	// degraded in: the operator's volume holding that role's overlay moved, so a pod built before
	// the move cannot carry the file the role's Oh My Pi would be told to read. The launch starts
	// the role as the pod was built instead (the Sandbox runtime's relaunch), so the role runs
	// without that overlay — and can still push and answer. The overlays drain, so alone they open
	// no round; a test scripts this text as a reason of a kind that breaks (drifts), so the round it
	// opens is one that replaces the pod.
	podUpdateKeptDrift = "role_config_files.architect /etc/legion-operator-extra/fallback.yml (unset), now volume operator-roles from ConfigMap legion-operator-roles items []"
	// podUpdateReplacementPod is the pod the issue's roles come back in once something replaced
	// the pod a round was open over: a different uid, which is the one evidence that the pod went.
	podUpdateReplacementPod = "4c7e1b60-8d92-4f03-a1c5-73b0e2d9f481"
	// podUpdatePreviousPod is a pod of this issue that is already gone: the one a claim retired
	// before the live ones still records a round over.
	podUpdatePreviousPod = "f1a9c3d7-5e84-4b20-9c61-0d8a7f26b4e3"
	// podUpdateTwoReasons is what a round records when two keys of its pod drifted at once,
	// which carries ", " inside it.
	podUpdateTwoReasons = "image legion-worker:v19.50.0, now legion-worker:v19.51.0"
)

// podUpdateStart is where the rig's clock stands when a test begins, and what a round seeded on a
// claim records as its own clock.
var podUpdateStart = time.Date(2026, 10, 29, 9, 0, 0, 0, time.UTC)

// podUpdateRole is one role claim a test seeds: the state the store holds it in, whether an agent
// has run for it (a session), whether it records a process in the issue's pod, and the plugin
// contract its registration declared. round, reasons, repository and signalled seed an update
// round the store already holds on the claim, as an earlier tick or an earlier release left it,
// repository being the one the round's pod was built from (supervise.Claim.UpdateRepository), with
// the sweep's ask of it already published (supervise.Claim.UpdateTaskedAt) unless unasked says it
// is not; left is the round the claim left when the daemon started it again in another pod than
// that round's own, as the launch records it (supervise's leftPodRoundAt); pod names a pod of its
// own, for a claim that records one the rest of the issue has left behind; suspendedBy is who
// suspended a claim seeded suspended; serving is the issue generation of the last confirmed task
// this claim retired, zero for a claim that has retired none, which is what says which run of the
// issue its worker is on (supervise.Claim.ServingRun, which the silence sweep reads); given is the
// phase entry the claim was last given work of (supervise.Claim.GivenEntry), which a start weighs
// against the entry its role's phases row names (workflow.OwedEntry).
type podUpdateRole struct {
	role        claim.Role
	state       supervise.ClaimState
	session     bool
	inPod       bool
	contract    int
	round       string
	reasons     string
	repository  string
	signalled   bool
	unasked     bool
	left        string
	pod         string
	suspendedBy supervise.SuspendSource
	serving     uint64
	given       int64
}

// readyWorker is the ordinary case: a registered worker of the issue's pod, on this daemon's
// contract.
func readyWorker(role claim.Role) podUpdateRole {
	return podUpdateRole{role: role, state: supervise.StateReady, session: true, inPod: true, contract: api.DaemonAPIVersion()}
}

type podUpdateRig struct {
	t       *testing.T
	ctx     context.Context
	s       *supervision
	sup     *supervisor
	rt      *fake.Runtime
	pool    *store.Pool
	records record.Store
	clock   *heldClock
	conns   *fake.Conns
	workers map[claim.Role]*fake.Conn
	tokens  map[claim.Role]claim.Token
	// st is the daemon's store over the same Postgres, which the outbox runner a test builds for
	// the lifecycle lane needs (silence_test.go's drain, outbox.trees), and through which a test
	// writes what only a session's own route writes (its step, its activity report).
	st *store.Store
	// logs is what the sweep itself wrote, which is where a round the store refused to take a
	// notice for is reported (tellUpdateStalled), and where the workflow engine of the facts this
	// supervision applies writes its own record (workflow's warnOnCommit). The machines keep
	// their own quiet logger.
	logs *syncBuffer
	// log is that logger, kept so a rig that builds a second engine writes into the same buffer.
	log *slog.Logger
	// engine is the workflow engine of the facts this supervision applies (podUpdateWorkflow),
	// which composes the task the silence repair sends (resumeTaskOf).
	engine *workflow.Engine
	// listener is the Envoy listener the rig's role-message lane publishes to (runLane): every
	// role topic has a live holder until a test names the ones that have none (setAbsent), as the
	// real listener refuses a topic nobody holds (notify.ErrNoHolder).
	listener *holderPublisher
	// lane is the outbox's own executor of the rig's update-ask rows (runLane), over the rig's
	// supervisor, so an ask reaches a session and marks its claim as the daemon's do
	// (supervise's Machine.PublishUpdateAsk).
	lane *outbox
	// asked is every update-ask row the sweep has written, by id, with its issue, kept once
	// read: the lane deletes each row it finishes, as the outbox does, and asks reads every row
	// ever written. second is every issue secondIssue seeded beside the rig's own: a case of two
	// issues reads each issue's asks (asksOn), and asks answers the rig's own issue's.
	asked  map[int64]askedRow
	second map[string]bool
	// keptSince is when the API server made the issue's Sandbox, where that Sandbox owns the
	// issue's kept volume, as a pod's launcher session reads it (sandbox's keptVolumeSince), and
	// the zero time while the issue's pods have volumes of their own. While it is set, the start of
	// a role into a pod through startInPod, displacedInto, startsFreshInto, retriesInto or wakesInto
	// asks the store what that pod's launcher asks (launcherStarts); intoPod,
	// relaunchedUnregistered and runParkedLaunch ask nothing.
	keptSince time.Time
	// wakePace builds the rig's wake pacing on its clock (podUpdateRigOptions.wakePace), which a
	// restart builds afresh, as a restarted daemon builds its one pacer anew; nil is the pacing
	// off.
	wakePace func(supervise.Clock) supervise.WakePace
	// pod is what the issue's live pod was built without and the plan-slot drift its runtime
	// answers (podUpdateRigOptions.pod), which a restart keeps: the pod is the store's and the
	// cluster's, and the plan the store's, not the daemon's memory, so the second daemon's runtime
	// answers them too.
	pod podFacts
}

// askedRow is one update-ask row the rig has read, decoded, and the issue it was written on.
type askedRow struct {
	issue string
	ask   record.UpdateAsk
}

func newPodUpdateRig(t *testing.T, roles ...podUpdateRole) *podUpdateRig {
	t.Helper()
	return newPodUpdateRigWith(t, podUpdateRigOptions{}, roles...)
}

// podUpdateRigOptions is what a rig's machines are built with beyond its claims. The zero value is
// newPodUpdateRig's.
//
// beforeDecision runs on each claim's feed before its machine decides an event the feed took
// (supervisor.beforeDecision), as overrides.beforeDecision runs in production. It is set before the
// boot restores the first machine, because the feeds read it with no lock; a later restart carries
// it to the next daemon's feeds (restart). nil runs nothing.
//
// wakePace builds the wake pacing every machine is built with (supervise.Deps.WakePace) on the
// rig's clock, as run builds the daemon's one pacer on the machines' clock and openSupervision
// hands it to its machines. A machine takes its deps when the boot restores it, so the pacing is
// built before that, as beforeDecision is set. nil is the pacing off: every launch runs where it
// is raised.
//
// paused is the project's pause flag every machine reads (supervise.Deps.Paused), as
// openSupervision hands the daemon's pause service to its machines: the open pause's id, or
// false while the project runs. It is set before the boot restores the first machine, as the
// pacing is. nil is a project that is never paused.
//
// pod is what the issue's live pod was built without, as the runtime the sweep reads answers it
// (runtime.IssuePodRoles, runtime.IssuePodTaskBranches, runtime.IssuePodMergedHeads and
// runtime.PlanSlotsDrift, podRolesRuntime): each role or slot the pod lacks, with that pod's uid,
// the uid of a pod that lacks task-branch adoption, the contract the pod records its maker at, and
// the pod's drift from the slots the issue's plan names. It is set before the supervision is
// built, so no launch the boot restores reads another runtime. The zero value is a pod built with
// every role and with task-branch adoption by this daemon, with no plan-slot drift.
//
// pauseStopped is the stop transaction a project pause's suspension ends in
// (supervise.Deps.PauseStopped), as openSupervision hands the daemon's projectPause.stopped to its
// machines. It is set before the boot restores the first machine, as paused is. nil writes a
// pause's stop through the plain claim write.
//
// reviewerPods is the Sandbox runtime's reading of the contract the issue's live pod records,
// built over the rig's runtime: with it the supervision holds the reviewer floor rule the daemon
// ships (newReviewerPods over sandboxContracts) and every machine holds a reviewer's task by it
// (supervise.Deps.DeliveryWaits), as openSupervision wires them, set before the boot restores the
// first machine, since a machine takes its deps then. nil holds no reviewer, as before this rule.
type podUpdateRigOptions struct {
	beforeDecision func(claim.Token, supervise.Event)
	wakePace       func(supervise.Clock) supervise.WakePace
	paused         func() (int64, bool)
	pod            podFacts
	pauseStopped   func(context.Context, supervise.Claim, supervise.PauseStop) error
	reviewerPods   func(*fake.Runtime) func(issue string) (sandbox.PodContract, bool)
}

// newPodUpdateRigWith is newPodUpdateRig with the machines built with opts.
func newPodUpdateRigWith(t *testing.T, opts podUpdateRigOptions, roles ...podUpdateRole) *podUpdateRig {
	t.Helper()
	ctx := context.Background()
	pool := isolatedOutboxPool(t)
	dsn := pool.Config().ConnString()
	tokens := map[claim.Role]claim.Token{}
	claims := make([]supervise.Claim, 0, len(roles))
	for _, role := range roles {
		token := mustClaimToken(t, podUpdateIssue, role.role)
		tokens[role.role] = token
		c := supervise.Claim{
			Token: token, Project: podUpdateProject, Tree: podUpdateIssue, Issue: podUpdateIssue, Role: role.role,
			Generation: 1, State: role.state, PluginContract: role.contract, SuspendedBy: role.suspendedBy,
			ServingGeneration: role.serving, GivenEntry: role.given,
		}
		if role.session {
			c.Session = "ses_" + string(role.role)
			c.SessionFile = "/sessions/" + string(role.role) + ".jsonl"
		}
		if pod := role.pod; pod != "" || role.inPod {
			if pod == "" {
				pod = podUpdatePod
			}
			c.Locator = podUpdateLocator(token, podUpdateIssue, pod)
		}
		if role.round != "" {
			opened := podUpdateStart
			c.UpdateRound, c.UpdateReasons, c.UpdateOpenedAt = role.round, role.reasons, &opened
			if role.repository != "" {
				c.UpdateRepository = ghrepo.MustParse(role.repository)
			}
			c.UpdateLeftRound = role.left
			if !role.unasked {
				c.UpdateTaskedAt = &opened
			}
			if role.signalled {
				signalled := podUpdateStart
				c.UpdateSignalledAt = &signalled
			}
		}
		claims = append(claims, c)
	}
	seedWorkflowTree(t, dsn, podUpdateProject, record.Issue{
		Key: podUpdateIssue, Repo: podUpdateRepo, DefaultBranch: "main", GitHubRepo: podUpdateRepo,
		Project: "LEGION", Tree: podUpdateIssue, Title: "The update round", Phase: phase.Implementing,
		Generation: 1, Status: "in_progress", HandedOver: true, Rank: "U",
	}, claims...)

	st, err := store.Open(ctx, dsn)
	if err != nil {
		t.Fatalf("open the store: %v", err)
	}
	t.Cleanup(st.Close)
	clock := &heldClock{at: podUpdateStart}
	rt := fake.NewRuntime()
	rt.Now = clock.Now
	conns := fake.NewConns()
	records := record.NewStore()
	sup := newSupervisor(ctx, st, podUpdateProject, t.TempDir(), quietLogger())
	sup.beforeDecision = opts.beforeDecision
	// The supervision is built before the machines are, because the machines are handed one of
	// its answers: which roles a launch installs no plugin for, which only the daemon's own
	// configuration knows (supervise.Deps.NoPluginInstall). A test that moves a role onto another
	// backend writes rig.s.cfg, and the closure reads it when a registration asks.
	logs := &syncBuffer{}
	log := slog.New(slog.NewJSONHandler(logs, nil))
	// The workflow's own outbox, record reads and fact handlers, which is everything supervision
	// is given of the workflow: the rows a sweep writes, the repository an issue's record holds
	// now, and the facts the silence sweep applies.
	w := podUpdateWorkflow(pool, records, clock, log)
	swept := opts.pod.over(rt)
	s := &supervision{
		// The rig's claims run in an issue pod, so its configuration is a Kubernetes
		// deployment's: that is what the Claude Code role's exemption from the stale-plugin
		// lane is read from, beside the role's backend (noPluginInstall).
		cfg: config.Config{Project: "LEGION", Runtime: config.Runtime{Name: "kubernetes"},
			PodUpdateGrace: podUpdateGrace, WorkerSilence: podUpdateSilence},
		log: log,
		// The plan carries every answer the workflow lends supervision, the repository an
		// issue's record holds among them, so a supervision this rig relaunches keeps it: it
		// copies the plan (podUpdateRig.restart).
		plan: plan{clock: clock, project: podUpdateProject, pluginRelaunchable: true, orphanSweep: orphanSweepInterval,
			enqueue: w.enqueueOutbox, recordedRepository: recordedRepositoryOf(w.recordedIssue)},
		runtime: swept, supervisor: sup,
		applySweepFacts: w.applySweepFacts,
		refreshGate:     supervise.NewRefreshGate(0),
	}
	// The runtime's launches read the update round over a pod they would keep through the
	// supervision, bound once it exists and before any machine is restored, as the daemon's boot
	// binds the Sandbox runtime's (plan.launchRounds).
	rt.RoundPodEnds = s.roundPodEndsAtLaunch
	var pace supervise.WakePace
	if opts.wakePace != nil {
		pace = opts.wakePace(clock)
	}
	sup.deps = supervise.Deps{
		// Every launch is built from the issue's record, as the daemon's own specs builds one:
		// the repository the record names now and its default branch, which is what a pod is
		// provisioned from (recordSpecs). The runtime is the one the sweep reads, as the daemon
		// hands its one runtime to both: a start's fence and the resume's end of a pause's holds
		// read the roles a pod lacks through it (runtime.IssuePodRoles).
		Runtime: swept, Conns: conns, Store: st, Specs: recordSpecs{read: w.recordedIssue}, Clock: clock, Log: quietLogger(),
		// The store's read of a launch's activity report, as openSupervision wires it: what a
		// relaunch records the background work it ended from (supervise's recordEnd).
		ClaimActivity:  st.ClaimActivity,
		Limits:         supervise.Limits{LaunchFailures: 2, PromptFailures: 2, PromptRetires: 2},
		Timeouts:       supervise.Timeouts{Boot: time.Second, RegistrationIntervals: 2, RPC: time.Second, Probe: time.Second, Stop: time.Second, LaunchBackoff: time.Millisecond},
		PluginContract: api.DaemonAPIVersion(),
		// This daemon can relaunch a stale process onto a plugin, as the supervision's own plan
		// says it can: a registration's relaunch and its refusal are decided by this field alone
		// (staleRegistration), and a rig that left it false would accept every stale registration
		// whatever the rest of the rule says.
		PluginRelaunchable: true,
		NoPluginInstall:    func(c supervise.Claim) bool { return noPluginInstall(s.cfg, c) },
		RefreshGate:        supervise.NewRefreshGate(0),
		WakePace:           pace,
		Paused:             opts.paused,
		PauseStopped:       opts.pauseStopped,
		// A firing timer and a prompt's send take a hold mark of their own, as openSupervision
		// sets for the daemon, so the guard sees the machines as it does in production.
		Worker: store.ForConcurrentWorker,
	}
	if opts.reviewerPods != nil {
		s.reviewerPods = newReviewerPods(rt, sandboxContracts(), log)
		s.reviewerPods.pods = opts.reviewerPods(rt)
		sup.deps.DeliveryWaits = s.reviewerPods.waits
	}
	t.Cleanup(sup.stop)
	stored, err := sup.Claims(ctx)
	if err != nil {
		t.Fatalf("read the seeded claims: %v", err)
	}
	if _, err := sup.restore(ctx, stored); err != nil {
		t.Fatalf("restore the seeded claims: %v", err)
	}
	// The rig's own calls — its sweeps, ticks and reads — run on a hold mark of their own, as the
	// orphan sweep's goroutine does in production (store.ForConcurrentWorker(s.supervisor.ctx)),
	// while the supervisor keeps the unmarked base context production gives it. On an unmarked
	// context the pool refuses nothing, so a sweep that asked it for a second connection under a
	// held one would pass every test of this rig (INFRA-3169). That mark is the rig's one
	// sequential flow's: a goroutine a test starts beside it takes worker() instead.
	rig := &podUpdateRig{t: t, ctx: store.ForConcurrentWorker(ctx), s: s, sup: sup, rt: rt, pool: pool, records: records, clock: clock, conns: conns,
		workers: map[claim.Role]*fake.Conn{}, tokens: tokens, st: st, logs: logs, log: log, engine: w.engine,
		listener: &holderPublisher{}, asked: map[int64]askedRow{},
		second: map[string]bool{}, wakePace: opts.wakePace, pod: opts.pod}
	rig.lane = &outbox{project: podUpdateProject, notices: rig.listener, supervisor: sup, log: log}
	for _, role := range roles {
		if !role.session {
			continue
		}
		conn := fake.NewConn()
		conns.Register(tokens[role.role], conn)
		rig.workers[role.role] = conn
	}
	// The pod every claim records was built from the repository the record holds, which is the
	// issue that has not been moved: the sweep reads the two as one and adds no reason.
	for _, token := range tokens {
		rt.ScriptPodRepository(token, podUpdateRepo)
	}
	// A role seeded as having answered its round answered from a turn whose end sent the report
	// that nothing of its own runs, as signal writes for an answer a test makes. Without it the
	// round would wait for that role's report until its bound (backgroundClaims). It is written
	// after the restore, onto the launch the restore left the claim at.
	for _, role := range roles {
		if role.round != "" && role.signalled {
			rig.reportsNothingRunning(role.role)
		}
	}
	// A round seeded on a claim was opened by an earlier daemon over drift that breaks the pod,
	// and the pod still has it: the runtime answers that drift for the claim's pod and for the
	// issue's pod read by the issue alone. A round found open at the boot over drift that only
	// drains ends with no replacement at its first reading (endRoundOverDrainingDrift), so a test
	// of what such a round does once it goes on starts from drift that breaks; a test of that end
	// scripts drift that drains over this (driftsBy, ScriptIssuePodDrift). A round the project's
	// controller asked for (requestedPodUpdateReasons) was opened over no drift, so its pod has
	// none.
	for _, role := range roles {
		if role.round == "" || controllerAskedRound(role.reasons) {
			continue
		}
		seeded := breaking(cmp.Or(role.reasons, podUpdateDrift))
		rt.ScriptPodDrift(tokens[role.role], seeded...)
		rt.ScriptIssuePodDrift(podUpdateIssue, seeded...)
	}
	return rig
}

// podUpdateWorkflow is the workflow as these tests give it to supervision: the rig's own pool
// and records, and one handler, a real engine over those same records. The engine alone is
// handler enough for the facts this supervision applies, which are the silence sweep's: its
// handler reads the record and writes its start row and its notice itself. Production runs
// admission as a second handler, which promotes the waiting line on the facts its pass rule
// names (admit's Apply, promote); this rig admits nothing and holds no line, so that pass would
// read an empty waiting line and decide nothing (workflow.(*Engine).workerSilent). The engine
// runs on the rig's clock, so the record it writes measures a silence from the moment the test
// moved the clock to, and on the rig's logger, so the line it writes beside the notice is in
// the buffer the test reads.
func podUpdateWorkflow(pool *store.Pool, records record.Store, clock *heldClock, log *slog.Logger) *workflowRuntime {
	engine := workflow.New(records, workflow.Config{Project: podUpdateProject, Repositories: testRepositories,
		Steps: config.DesignGateRootIssues.Steps(), Clock: clock.Now}, log)
	return &workflowRuntime{pool: pool, records: records, dispatchProject: "LEGION", log: log, engine: engine, handlers: []intake.Handler{engine}}
}

// podUpdateLocator is one role process in an issue pod, as the Sandbox runtime records it. The
// issue names the pod's Sandbox, which every role claim of that issue shares.
func podUpdateLocator(token claim.Token, issue, pod string) *runtime.Locator {
	return &runtime.Locator{
		Runtime: runtime.RuntimeSandbox, Claim: token, Incarnation: runtime.SandboxIncarnation(pod, 1),
		Sandbox: &runtime.SandboxLocator{
			Namespace: "legion", Name: "legion-" + strings.ToLower(issue), PodUID: pod,
			Container: runtime.IssuePodContainer, Generation: 1,
		},
	}
}

// drifts scripts the runtime to report reasons for every claim of the issue that records a
// process, which is what a pod built from a configuration the runtime has moved past answers. Each
// text is a reason of a kind that breaks (breaking), so the round opens; driftsBy scripts reasons
// of any kind.
func (r *podUpdateRig) drifts(texts ...string) {
	r.t.Helper()
	r.driftsBy(breaking(texts...)...)
}

// driftsBy is drifts with each reason's own kind.
func (r *podUpdateRig) driftsBy(reasons ...runtime.DriftReason) {
	r.t.Helper()
	for _, token := range r.tokens {
		r.rt.ScriptPodDrift(token, reasons...)
	}
}

// breaking is each of texts as a reason of a kind that breaks a pod, the ServiceAccount's, which
// opens a round at once: the drift every test of what a round does is scripted with. A text that
// already opens on runtime.BreakingDrift, as a round records a breaking reason, is scripted
// without it, since the round's record writes the mark from the kind (runtime.DriftReasons.String).
// No texts is no drift.
func breaking(texts ...string) []runtime.DriftReason {
	if len(texts) == 0 {
		return nil
	}
	reasons := make([]runtime.DriftReason, len(texts))
	for i, text := range texts {
		reasons[i] = runtime.DriftReason{Kind: runtime.DriftAccount, Text: strings.TrimPrefix(text, runtime.BreakingDrift)}
	}
	return reasons
}

// recordedReasons is the reasons a round records for texts scripted through drifts (breaking): each one
// a reason of a kind that breaks, so each starts with the marker runtime.BreakingDrift.
func recordedReasons(texts ...string) string {
	return runtime.DriftReasons(breaking(texts...)).String()
}

// worker is the context of a goroutine a test starts beside the rig's own calls — a machine's
// Handle, a lane's execute — with a hold mark of its own (store.ForConcurrentWorker), as each of
// production's goroutines takes. On r.ctx the two would share one mark: the goroutine's
// transaction would set it, and the pool would refuse the rig's next read a second connection it
// does not hold (store.ErrNestedAcquire).
func (r *podUpdateRig) worker() context.Context {
	return store.ForConcurrentWorker(r.ctx)
}

// tick is one orphan sweep: the claims as the store holds them now, put to the sweep.
func (r *podUpdateRig) tick() {
	r.t.Helper()
	claims, err := r.sup.Claims(r.ctx)
	if err != nil {
		r.t.Fatalf("read the claims for the sweep: %v", err)
	}
	r.s.reconcilePodUpdates(r.ctx, claims)
}

// claimOf is the claim as its machine holds it, which is what the next tick reads from the store.
func (r *podUpdateRig) claimOf(role claim.Role) supervise.Claim {
	r.t.Helper()
	m, ok := r.sup.Machine(r.tokens[role])
	if !ok {
		r.t.Fatalf("%s is not supervised", role)
	}
	return m.Claim()
}

// awaitClaim waits for role's claim to satisfy want, which the sweep's posts reach through each
// machine's own queue.
func (r *podUpdateRig) awaitClaim(role claim.Role, what string, want func(supervise.Claim) bool) supervise.Claim {
	r.t.Helper()
	testwait.Eventually(r.t, fmt.Sprintf("%s: %s", role, what), func() bool { return want(r.claimOf(role)) })
	return r.claimOf(role)
}

// awaitRound waits for the round the sweep opens to be recorded on role's claim. The sweep's ask
// goes at a later tick, on the reading that finds the round recorded (supervision.askRound), so
// this waits for no ask; awaitAsked does.
func (r *podUpdateRig) awaitRound(role claim.Role, round string) supervise.Claim {
	r.t.Helper()
	return r.awaitClaim(role, "the update round "+round, func(c supervise.Claim) bool {
		return c.UpdateRound == round
	})
}

// awaitAsked is awaitAskedOf on role's claim.
func (r *podUpdateRig) awaitAsked(role claim.Role, round string) supervise.Claim {
	r.t.Helper()
	token, ok := r.tokens[role]
	if !ok {
		r.t.Fatalf("the rig has no %s", role)
	}
	return r.awaitAskedOf(token, round)
}

// awaitAskedOf sweeps until the claim of token records round and the mark of an ask of it that
// reached a session (supervise.Claim.UpdateTaskedAt), running the role-message lane after each
// sweep: the sweep enqueues the ask, and the lane's row publishes it and marks the claim (runLane,
// supervise's Machine.PublishUpdateAsk), which nothing else does. A sweep can queue the ask after
// the lane last ran, as it does for a claim whose machine records its round late, so a wait that
// swept alone would wait for good for a mark only the lane writes. The token may name a claim
// of an issue the rig's roles do not name (secondIssue). A role whose topic has no holder is
// never marked; awaitAskQueued waits for its row instead.
func (r *podUpdateRig) awaitAskedOf(token claim.Token, round string) supervise.Claim {
	r.t.Helper()
	marked := func() bool {
		c := r.machineClaim(token)
		return c.UpdateRound == round && c.UpdateTaskedAt != nil
	}
	// landing is the first poll, which leaves a decision the last sweep posted the time to land
	// (awaitSwept).
	landing := true
	testwait.Eventually(r.t, fmt.Sprintf("%s: the ask of the update round %s to reach its session", token, round), func() bool {
		if marked() {
			return true
		}
		if landing {
			landing = false
			return false
		}
		r.tick()
		r.runLane()
		return marked()
	})
	return r.machineClaim(token)
}

// awaitAskQueued sweeps until the outbox holds an update-ask row of round for role, and returns
// it. It runs no lane, so the row is the one the sweep enqueued and nothing has published yet.
func (r *podUpdateRig) awaitAskQueued(role claim.Role, round string) record.OutboxRow {
	r.t.Helper()
	var queued record.OutboxRow
	found := func() bool {
		for _, row := range r.rows(record.OutboxKindUpdateAsk) {
			var ask record.UpdateAsk
			if err := json.Unmarshal(row.Payload, &ask); err != nil {
				r.t.Fatalf("decode update ask %d: %v", row.ID, err)
			}
			if ask.Role == role && ask.Round == round {
				queued = row
				return true
			}
		}
		return false
	}
	landing := true
	testwait.Eventually(r.t, fmt.Sprintf("%s: an ask of the update round %s queued", role, round), func() bool {
		if found() {
			return true
		}
		if landing {
			landing = false
			return false
		}
		r.tick()
		return found()
	})
	return queued
}

// roleTopic is the Envoy topic of role's claim, which the round's ask to that role goes to.
func (r *podUpdateRig) roleTopic(role claim.Role) string {
	return notify.RoleTopicPrefix + string(r.tokens[role])
}

// runLane runs every update-ask row the outbox holds through the rig's lane, oldest first, as
// the role-message lane runs them, and deletes each row it finishes, as the outbox does
// (FinishOutbox). Each run starts with every machine of the rig's roles settled (settleAll), as
// the lane's rows meet them between sweeps; a row that still meets a machine's lock held (a post of
// the sweep's landing, or a decision of a claim secondIssue seeded) answers a wait and is run
// again, as the lane runs a waiting row again. Every row here is delivered or finds no holder,
// which both finish the row, so any other error fails the test.
func (r *podUpdateRig) runLane() {
	r.t.Helper()
	for _, row := range r.rows(record.OutboxKindUpdateAsk) {
		r.runAsk(row)
	}
}

// runAsk runs one update-ask row through the rig's lane until it finishes, and deletes it then.
// The rows the outbox holds are read into asks first, so a row this deletes is still counted.
func (r *podUpdateRig) runAsk(row record.OutboxRow) {
	r.t.Helper()
	r.asks()
	testwait.Eventually(r.t, fmt.Sprintf("update ask %d to finish", row.ID), func() bool {
		r.settleAll()
		err := r.lane.execute(r.ctx, row)
		if errors.Is(err, wait.ErrWaiting) {
			return false
		}
		if err != nil {
			r.t.Fatalf("run update ask %d: %v", row.ID, err)
		}
		return true
	})
	if _, err := r.pool.Exec(r.ctx, "delete from outbox where id = $1", row.ID); err != nil {
		r.t.Fatalf("finish update ask %d: %v", row.ID, err)
	}
}

// awaitSwept waits for role's claim to satisfy want, sweeping between the polls, and is how
// every wait for something only a sweep brings about is written: in this rig no sweep happens
// unless a test calls for one, so a condition the sweep alone decides never arrives while a
// wait merely polls for it. One tick is not enough on its own, as it is not for the replacement
// (awaitReplacement): the sweep reads the claims live and through the deciding mask
// (masked), so a claim whose machine is still settling a decision at that read counts as not
// having answered, and what the round would have decided is left to the next sweep. Nothing is
// given up by the sweeps this makes: the rig's clock is held, so no round's bound is crossed by
// sweeping again, and a claim the sweep has asked is not asked again (supervision.askRound).
//
// The first poll sweeps nothing. A decision the last sweep made is posted to each claim's
// machine and handled there (supervisor.post), so it is in flight rather than undecided, and the
// poll leaves it the time to land: each sweep this makes reads the claims as the last sweep's
// decisions left them, as the daemon's sweeps a minute apart do. A round the last sweep ended is
// read as over while its end is on its way (podUpdateEnded), so a sweep over a half landed end
// decides nothing of that round again. A wait for what a sweep has already decided is
// awaitClaim's, as is one for what a posted event or a direct call brings about.
//
// A settleAll before each tick was tried here in place of that skipped poll, as the more
// deterministic shape, and it is not: it makes this rig's own
// TestPodUpdateTellsItsWorkerNothingHoweverTheRoundEnds time out in every subtest, where the
// skipped poll passes it 100 times out of 100. settleAll nests its own bounded wait per machine
// inside this one, and a sweep that reads only fully settled machines does not reach the
// decision these waits are for.
func (r *podUpdateRig) awaitSwept(role claim.Role, what string, want func(supervise.Claim) bool) supervise.Claim {
	r.t.Helper()
	// landing is the first poll, which leaves a decision the last sweep posted the time to land.
	landing := true
	testwait.Eventually(r.t, fmt.Sprintf("%s: %s", role, what), func() bool {
		if want(r.claimOf(role)) {
			return true
		}
		if landing {
			landing = false
			return false
		}
		r.tick()
		return want(r.claimOf(role))
	})
	return r.claimOf(role)
}

// signal is the worker answering ready_for_update, as api's claims/ready-for-update posts it
// (answersWithoutReport), and then the activity report the answering turn's end sends. The
// worker answers from inside the turn the round's ask started, after Oh My Pi acknowledged that
// ask, so the answer waits for the machine to have handled each acknowledgement it is owed
// (supervise.PromptAcked). Answered while one is still in flight, the machine decides that
// acknowledgement after the answer, and a sweep that reads it then masks the answer (masked)
// and asks the runtime nothing, which CI run 41563218953 is the reproduction of.
//
// After the answer, signal writes the activity report that the answering turn's end sends in
// production: nothing of the worker's own runs (reportsNothingRunning). In production every
// answer comes from a turn whose end sends such a report, and before its bound a round waits for
// a claim with a process in its pod that has sent no report since its last turn started
// (backgroundClaims, dispatch://INFRA-4203 R1). Without the report, every round this rig's
// answers end early would hold to its bound.
func (r *podUpdateRig) signal(role claim.Role, head string) {
	r.t.Helper()
	r.answersWithoutReport(role, head)
	r.reportsNothingRunning(role)
}

// handle drives one event into a claim's machine and waits for it, as the daemon's own sources do.
func (r *podUpdateRig) handle(role claim.Role, ev supervise.Event) {
	r.t.Helper()
	m, ok := r.sup.Machine(r.tokens[role])
	if !ok {
		r.t.Fatalf("%s is not supervised", role)
	}
	if err := m.Handle(r.ctx, ev); err != nil {
		r.t.Fatalf("%s handled %T: %v", role, ev, err)
	}
}

// endTurn is the worker's turn over as Oh My Pi reports it: the agent_end, and behind it the
// result of the prompt whose turn it was, which is what retires that task (promptResulted). A
// turn whose end leaves the prompt outstanding retires nothing, so a test that waits for a task
// to go ends the turn this way.
func (r *podUpdateRig) endTurn(role claim.Role, delivery string) {
	r.t.Helper()
	token := r.tokens[role]
	r.handle(role, supervise.StreamTurnEnd{Claim: token})
	r.handle(role, supervise.StreamPromptResult{Claim: token, DeliveryID: delivery, AgentInvoked: true})
}

// startInPod is the daemon starting a role into pod: with the issue's own pod, the launch keeps
// the drifted pod a round holds rather than replacing it where it stands, so the process it
// returns is in that same pod and the role is a worker of the round all the same, running
// degraded there — the pod carries neither the overlay nor the enrollment a pod created now is
// built with. With the pod that replaced the issue's own, it is the next role the workflow
// starts after the pod went, which was never in the round's pod and never in its round. The
// role registers and readies from whichever it is, as any other worker does.
func (r *podUpdateRig) startInPod(role claim.Role, pod string) {
	r.t.Helper()
	token := r.tokens[role]
	m, ok := r.sup.Machine(token)
	if !ok {
		r.t.Fatalf("%s is not supervised", role)
	}
	conn := fake.NewConn()
	r.conns.Register(token, conn)
	r.workers[role] = conn
	// A claim the boot restored with no process of its own is launch_uncertain until its release
	// settles it, which is what the daemon's own unfinished-launch path does before it launches
	// (releaseUnfinishedClaim, launchUnfinished).
	if r.claimOf(role).State == supervise.StateLaunchUncertain {
		if _, err := m.ReleaseUncertainLaunch(r.ctx); err != nil {
			r.t.Fatalf("release the %s's unfinished launch: %v", role, err)
		}
	}
	r.rt.ScriptSpawn(fake.SpawnResult{Locator: *podUpdateLocator(token, podUpdateIssue, pod)})
	r.launcherStarts(pod)
	r.handle(role, supervise.RequestSpawn{Claim: token})
	r.registerInto(role, pod)
}

// launcherStarts is what the launcher of pod asks of the store at a role's start there, before the
// role runs, where the issue's Sandbox owns a kept volume (keptSince): the record of a role's start
// in a pod of a kept volume, which records pod with its volume (sandbox's launchers.recordKeptPod,
// store.StartKeptPod). It asks nothing where the issue's pods have volumes of their own.
func (r *podUpdateRig) launcherStarts(pod string) {
	r.t.Helper()
	if r.keptSince.IsZero() {
		return
	}
	if err := r.st.StartKeptPod(r.ctx, podUpdateProject, podUpdateIssue, pod, r.keptSince); err != nil {
		r.t.Fatalf("the launcher of pod %s asked the store to record its start in a pod of the kept volume: %v", pod, err)
	}
}

// displacedInto is the role's process ending with the pod it ran in and the daemon starting the
// role again in pod: the runtime's verdict that the process ended with a pod that is gone
// (runtime.Observation), which relaunches the claim on its own session wherever the runtime
// builds the pod. It is how a role of a dead pod really comes back in the one that replaced it,
// and so the one path that writes what that claim left behind in its round
// (supervise's leftPodRoundAt).
func (r *podUpdateRig) displacedInto(role claim.Role, pod string) {
	r.t.Helper()
	token := r.tokens[role]
	ended := r.claimOf(role).Locator
	if ended == nil {
		r.t.Fatalf("the %s records no process to end with its pod", role)
	}
	conn := fake.NewConn()
	r.conns.Register(token, conn)
	r.workers[role] = conn
	r.rt.ScriptResume(fake.SpawnResult{Locator: *podUpdateLocator(token, podUpdateIssue, pod)})
	r.launcherStarts(pod)
	r.handle(role, supervise.RuntimeObservation{Observation: runtime.Observation{
		Locator: *ended, Kind: runtime.Gone, At: r.clock.Now(), Displaced: true,
	}})
	r.registerInto(role, pod)
}

// registerInto is the walk from a started process to a ready worker, which every launch of a
// role in these tests takes, and the check that it came up in the pod the caller started it in.
func (r *podUpdateRig) registerInto(role claim.Role, pod string) {
	r.t.Helper()
	token := r.tokens[role]
	generation := r.claimOf(role).Generation
	for _, ev := range []supervise.Event{
		supervise.StreamHello{Claim: token, Generation: generation},
		supervise.RequestRegister{Claim: token, Generation: generation, Session: "ses_" + string(role),
			SessionFile: "/sessions/" + string(role) + ".jsonl", CapabilityHash: []byte(role), PluginContract: api.DaemonAPIVersion()},
		supervise.RequestReady{Claim: token, Generation: generation, Session: "ses_" + string(role)},
	} {
		r.handle(role, ev)
	}
	if c := r.claimOf(role); c.State != supervise.StateReady || podOf(c.Locator) != pod {
		r.t.Fatalf("the %s is %s at %+v, want it ready in pod %s", role, c.State, c.Locator, pod)
	}
}

// rows is every outbox row of kind the sweep wrote, oldest first.
func (r *podUpdateRig) rows(kind record.OutboxKind) []record.OutboxRow {
	r.t.Helper()
	query, err := r.pool.Query(r.ctx, "select id, kind, issue, payload from outbox where kind = $1 order by id", string(kind))
	if err != nil {
		r.t.Fatalf("read the %s rows: %v", kind, err)
	}
	defer query.Close()
	var rows []record.OutboxRow
	for query.Next() {
		var row record.OutboxRow
		if err := query.Scan(&row.ID, &row.Kind, &row.Issue, &row.Payload); err != nil {
			r.t.Fatalf("read a %s row: %v", kind, err)
		}
		rows = append(rows, row)
	}
	if err := query.Err(); err != nil {
		r.t.Fatalf("read the %s rows: %v", kind, err)
	}
	return rows
}

// notices is every update-stalled controller notice the sweep wrote, oldest first.
func (r *podUpdateRig) notices() []record.ControllerNotice {
	r.t.Helper()
	var notices []record.ControllerNotice
	for _, row := range r.rows(record.OutboxKindControllerNotice) {
		var notice record.ControllerNotice
		if err := json.Unmarshal(row.Payload, &notice); err != nil {
			r.t.Fatalf("decode controller notice %d: %v", row.ID, err)
		}
		if row.Issue != podUpdateIssue {
			r.t.Fatalf("controller notice %d is on %s, want %s", row.ID, row.Issue, podUpdateIssue)
		}
		notices = append(notices, notice)
	}
	return notices
}

// messages is the body of every message the sweep wrote on the issue, oldest first, decoded as
// the outbox decodes its row.
func (r *podUpdateRig) messages() []string {
	r.t.Helper()
	var bodies []string
	for _, row := range r.rows(record.OutboxKindDispatchMessage) {
		payload, err := record.DecodeOutboxPayload(row)
		if err != nil {
			r.t.Fatalf("decode message %d: %v", row.ID, err)
		}
		bodies = append(bodies, payload.(record.MessagePost).Body)
	}
	return bodies
}

func (r *podUpdateRig) replacements() []fake.Call {
	return r.rt.CallsOf("ReplacePod")
}

// awaitReplacement sweeps until the pod has been replaced n times, and is how every assertion
// that a replacement happened reads the count. One tick is not enough on its own:
// completePodUpdate reads the group live and through the deciding mask (masked), so a claim
// whose machine is still settling a decision at that read counts as not having answered, the
// replacement is deferred, and the round is simply decided by the next sweep instead
// (podupdate.go's completePodUpdate). Nothing is lost by that deferral and the round stays open,
// so a test that reads the count once, immediately after the tick that follows the last answer,
// asserts a race rather than the rule: it passes only when no machine happens to be deciding at
// that moment, which CI run 41340112838 is the reproduction of. Sweeping until the count is
// reached asks the question the rule answers — the pod is replaced once every worker the round
// asks has answered — without asking it of one particular sweep. An assertion that a replacement
// has *not* happened needs no such wait and keeps reading the count once, since no deferral can
// turn nothing-yet into a replacement. Either failure names the count and what the caller waited
// for: the wait's, the number of replacements it swept for, and the check below it, the number
// read against the number wanted.
func (r *podUpdateRig) awaitReplacement(n int, what string) []fake.Call {
	r.t.Helper()
	testwait.Eventually(r.t, fmt.Sprintf("%d replacement(s) of the pod %s", n, what), func() bool {
		if len(r.replacements()) >= n {
			return true
		}
		r.tick()
		return len(r.replacements()) >= n
	})
	calls := r.replacements()
	if len(calls) != n {
		r.t.Fatalf("the pod was replaced %d times %s, want %d", len(calls), what, n)
	}
	return calls
}

// The round's early end: before its bound, the pod is replaced only once every claim that blocks
// the round has answered, no turn runs and no claim's activity report holds it (roundEnd.holding).
// A claim with no session — a role nothing has ever launched — blocks nothing.
func TestPodUpdateReplacesThePodOnlyOnceEveryBlockingClaimHasAnswered(t *testing.T) {
	t.Parallel()
	rig := newPodUpdateRig(t,
		readyWorker(claim.RoleImplementer),
		readyWorker(claim.RoleTester),
		podUpdateRole{role: claim.RolePlanner, state: supervise.StateQueued},
	)
	rig.drifts(podUpdateDrift)

	rig.tick()

	for _, role := range []claim.Role{claim.RoleImplementer, claim.RoleTester} {
		c := rig.awaitRound(role, podUpdateRound)
		if want := recordedReasons(podUpdateDrift); c.UpdateReasons != want {
			t.Errorf("%s UpdateReasons = %q, want %q", role, c.UpdateReasons, want)
		}
		if c.Pending != nil {
			t.Errorf("%s pending = %+v, want no task: the round's ask is a message on the role's topic", role, c.Pending)
		}
	}
	if c := rig.claimOf(claim.RolePlanner); c.UpdateRound != "" {
		t.Errorf("the planner, which never had a worker, is in round %q; want none", c.UpdateRound)
	}
	if calls := rig.replacements(); len(calls) != 0 {
		t.Fatalf("ReplacePod called %d times before any worker answered", len(calls))
	}

	rig.signal(claim.RoleImplementer, "a1b2c3d")
	rig.tick()

	if calls := rig.replacements(); len(calls) != 0 {
		t.Fatalf("ReplacePod called %d times while the tester had not answered", len(calls))
	}
	if c := rig.claimOf(claim.RoleImplementer); c.UpdateHead != "a1b2c3d" {
		t.Errorf("the implementer's reported head = %q, want a1b2c3d", c.UpdateHead)
	}

	rig.signal(claim.RoleTester, "")
	rig.tick()

	calls := rig.replacements()
	if len(calls) != 1 {
		t.Fatalf("ReplacePod called %d times once every worker answered, want once", len(calls))
	}
	if calls[0].Pod.Locator == nil || calls[0].Pod.Locator.Sandbox.PodUID != podUpdatePod {
		t.Fatalf("ReplacePod called with %+v, want a process of pod %s", calls[0].Pod, podUpdatePod)
	}
	for _, role := range []claim.Role{claim.RoleImplementer, claim.RoleTester} {
		rig.awaitClaim(role, "its round to end with the replacement", func(c supervise.Claim) bool {
			return c.UpdateRound == "" && c.UpdateSignalledAt == nil
		})
	}
}

// A claim that left an *earlier* round is no claim of this round that has left. Its own pod died
// while a round was open over it, the daemon started it again in the pod this issue runs in now,
// and this round's open has not reached it yet: it still records the round it left, and it holds
// this round's pod exactly as any claim the round has not asked does. So the replacement waits
// for it, the next sweep's post asks it, and the pod goes only once it has answered.
//
// The predicate is asked about the round being decided for this case alone (supervise's
// Claim.LeftPodRound, read here by waitingClaims). Asked about the claim's own round instead —
// "has it left the round it records" — such a claim waits for nothing, and this sweep deletes the
// disk of a pod holding work the round asked nobody to push: the claim had been told nothing, so
// it had pushed nothing.
//
// The group's two claims are the issue's implementer and tester because the sweep reads the
// issue's open round from the first claim in token order (openPodRound), and the implementer's
// token sorts first: the round being decided is the one over the pod both claims run in, which
// is what makes the tester's recorded round the earlier one.
func TestPodUpdateWaitsForAClaimThatLeftAnEarlierRound(t *testing.T) {
	t.Parallel()
	previous := supervise.PodRound(podUpdatePreviousPod)
	rig := newPodUpdateRig(t,
		// The implementer is a worker of this pod's round and has answered it.
		podUpdateRole{role: claim.RoleImplementer, state: supervise.StateReady, session: true, inPod: true,
			contract: api.DaemonAPIVersion(), round: podUpdateRound, reasons: podUpdateDrift, signalled: true},
		// The tester came up in this pod out of the round over the pod before it, which it left
		// unanswered, and no post of this round has reached it.
		podUpdateRole{role: claim.RoleTester, state: supervise.StateReady, session: true, inPod: true,
			contract: api.DaemonAPIVersion(), round: previous, reasons: podUpdateDrift, left: previous},
	)
	rig.drifts(podUpdateDrift)

	rig.tick()

	if calls := rig.replacements(); len(calls) != 0 {
		t.Fatalf("the pod was replaced %d times while the round had asked the tester nothing; the disk it holds carries work no worker was told to push",
			len(calls))
	}
	c := rig.awaitRound(claim.RoleTester, podUpdateRound)
	if c.UpdateLeftRound != "" {
		t.Errorf("the tester in this round left %q, want the earlier round's record cleared with it", c.UpdateLeftRound)
	}

	rig.signal(claim.RoleTester, "a1b2c3d")
	rig.tick()

	calls := rig.awaitReplacement(1, "once the claim the round had not reached answered")
	if calls[0].Pod.Locator == nil || calls[0].Pod.Locator.Sandbox.PodUID != podUpdatePod {
		t.Fatalf("ReplacePod called with %+v, want a process of pod %s", calls[0].Pod, podUpdatePod)
	}
}

// A drift the kept-pod rule leaves a role degraded for — here the operator's volume holding that
// role's overlay, moved — is still a drift the round replaces the pod for, and the role the daemon
// starts into that kept pod is still a worker of the round. It registers from the pod it was
// started in, is asked the round like every other worker, holds the replacement back until it
// answers, and ends the round when it does. A role that never registered would leave the round
// waiting on the very pod it was opened to replace.
func TestPodUpdateEndsTheRoundOnceTheRoleStartedIntoTheKeptPodAnswers(t *testing.T) {
	t.Parallel()
	rig := newPodUpdateRig(t,
		readyWorker(claim.RoleImplementer),
		podUpdateRole{role: claim.RoleArchitect, state: supervise.StateQueued},
	)
	rig.drifts(podUpdateKeptDrift)

	rig.tick()

	rig.awaitRound(claim.RoleImplementer, podUpdateRound)
	if c := rig.claimOf(claim.RoleArchitect); c.UpdateRound != "" {
		t.Fatalf("the architect, which no launch has started, is in round %q; want none", c.UpdateRound)
	}

	// The launch keeps the drifted pod and starts the architect in it, degraded: the pod carries
	// neither the overlay the role's configuration now names nor what a pod created now is built
	// with, and the role runs there until this round replaces the pod.
	rig.startInPod(claim.RoleArchitect, podUpdatePod)
	rig.tick()

	degraded := rig.awaitRound(claim.RoleArchitect, podUpdateRound)
	if want := recordedReasons(podUpdateKeptDrift); degraded.UpdateReasons != want {
		t.Errorf("the degraded architect was asked for %q, want the drift its pod was kept for %q", degraded.UpdateReasons, want)
	}

	rig.signal(claim.RoleImplementer, "a1b2c3d")
	rig.tick()

	if calls := rig.replacements(); len(calls) != 0 {
		t.Fatalf("ReplacePod called %d times while the degraded architect had not answered", len(calls))
	}

	rig.signal(claim.RoleArchitect, "e4f5a6b")
	rig.tick()

	calls := rig.awaitReplacement(1, "once the degraded architect answered")
	if calls[0].Pod.Locator == nil || calls[0].Pod.Locator.Sandbox.PodUID != podUpdatePod {
		t.Fatalf("ReplacePod called with %+v, want a process of the kept pod %s", calls[0].Pod, podUpdatePod)
	}
	for _, role := range []claim.Role{claim.RoleImplementer, claim.RoleArchitect} {
		rig.awaitClaim(role, "its round to end with the replacement", func(c supervise.Claim) bool {
			return c.UpdateRound == "" && c.UpdateSignalledAt == nil
		})
	}
}

// A worker answers from inside a turn, and that turn ends a moment later. The replacement waits
// for it: no role process is ended mid-turn.
func TestPodUpdateHoldsTheReplacementWhileAClaimIsWorking(t *testing.T) {
	t.Parallel()
	rig := newPodUpdateRig(t,
		podUpdateRole{role: claim.RoleImplementer, state: supervise.StateWorking, session: true, inPod: true, contract: api.DaemonAPIVersion()},
		readyWorker(claim.RoleTester),
	)
	rig.drifts(podUpdateDrift)

	rig.tick()
	rig.awaitRound(claim.RoleTester, podUpdateRound)
	rig.signal(claim.RoleImplementer, "a1b2c3d")
	rig.signal(claim.RoleTester, "a1b2c3d")
	rig.tick()

	if calls := rig.replacements(); len(calls) != 0 {
		t.Fatalf("ReplacePod called %d times while the implementer ran a turn", len(calls))
	}
	if c := rig.claimOf(claim.RoleImplementer); c.UpdateRound != podUpdateRound {
		t.Fatalf("the implementer's round = %q, want it still open while it works", c.UpdateRound)
	}

	rig.handle(claim.RoleImplementer, supervise.StreamTurnEnd{Claim: rig.tokens[claim.RoleImplementer]})
	rig.tick()

	rig.awaitReplacement(1, "once the turn ended")
}

// A claim the round has asked and that an operator's suspension holds pins the round past its
// bound: only a person can end that wait, and nobody can say whether its workspace holds
// unpushed work. The pod is not replaced, and the controller is told once, at the bound itself —
// not before it, and not a bound after the last answer — naming the suspension, which is what
// brings the operator (dispatch://INFRA-2981 R5, R6; verification's c-no-stall). The notice
// lists every claim the round asks, each with whether it answered, and the store takes the row.
func TestPodUpdateToldOnceAtTheBoundOfARoundAnOperatorsSuspensionHolds(t *testing.T) {
	t.Parallel()
	rig := newPodUpdateRig(t,
		podUpdateRole{role: claim.RoleImplementer, state: supervise.StateSuspended, session: true,
			contract: api.DaemonAPIVersion(), suspendedBy: supervise.SuspendedByOperator},
		readyWorker(claim.RoleTester),
	)
	rig.drifts(podUpdateDrift, "disk")

	rig.tick()
	rig.awaitRound(claim.RoleTester, podUpdateRound)
	rig.awaitRound(claim.RoleImplementer, podUpdateRound)

	// The tester answers five minutes before the bound. The notice's clock is the bound from the
	// round's opening, so that answer moves it nowhere.
	rig.clockAt(podUpdateBound.Add(-5 * time.Minute))
	rig.signal(claim.RoleTester, "a1b2c3d")
	rig.tick()
	rig.clockAt(podUpdateBound.Add(-time.Minute))
	rig.tick()

	if notices := rig.notices(); len(notices) != 0 {
		t.Fatalf("at %s, a minute before the bound %s, the controller was told %d times, want none", rig.clock.Now(), podUpdateBound, len(notices))
	}
	if calls := rig.replacements(); len(calls) != 0 {
		t.Fatalf("at %s ReplacePod was called %d times with an operator-suspended claim pinning the round", rig.clock.Now(), len(calls))
	}

	rig.clockAt(podUpdateBound)
	rig.tick()

	notices := rig.notices()
	if len(notices) != 1 {
		t.Fatalf("at the bound %s the controller was told %d times, want once", rig.clock.Now(), len(notices))
	}
	notice := notices[0]
	if notice.Kind != record.UpdateStalledNotice || notice.Update == nil {
		t.Fatalf("the notice is %+v, want an update-stalled notice carrying its round", notice)
	}
	if notice.Update.Round != podUpdateRound || notice.Update.Pod != podUpdatePod {
		t.Errorf("the notice names round %q of pod %q, want %q of %q", notice.Update.Round, notice.Update.Pod, podUpdateRound, podUpdatePod)
	}
	if want := recordedReasons(podUpdateDrift, "disk"); notice.Update.Reasons != want {
		t.Errorf("the notice names reasons %q, want %q", notice.Update.Reasons, want)
	}
	if !strings.Contains(notice.Reason, "An operator suspended") || !strings.Contains(notice.Reason, string(claim.RoleImplementer)) {
		t.Errorf("the notice says %q, want it to name the operator's suspension of the implementer", notice.Reason)
	}
	wantWaiting(t, notice, map[claim.Role]bool{claim.RoleImplementer: false, claim.RoleTester: true})
	wantNoRefusedNotice(t, rig)

	rig.clockAt(podUpdateBound.Add(time.Hour))
	rig.tick()
	rig.tick()

	if notices := rig.notices(); len(notices) != 1 {
		t.Fatalf("at %s the controller had been told %d times, want once per round", rig.clock.Now(), len(notices))
	}
	if calls := rig.replacements(); len(calls) != 0 {
		t.Fatalf("at %s, an hour past the bound, ReplacePod was called %d times under an operator's suspension", rig.clock.Now(), len(calls))
	}
}

// A round the controller's suspension of two agents holds past the bound is told once, at the
// bound, and the notice names the holder and who resumes the agents: the controller, whose holds
// are resumes it makes itself, where a notice that called them the operator's would send it to
// the operator with a finding ask. Nothing in it says "operator", since no operator holds either
// agent. The walk's line names each hold the same way.
//
// The negative control is the notice's old text, "An operator suspended … until the operator
// resumes each of them" for every hold, which this test refuses.
func TestPodUpdateNamesTheControllersHoldsInTheNotice(t *testing.T) {
	t.Parallel()
	rig := newPodUpdateRig(t,
		podUpdateRole{role: claim.RoleImplementer, state: supervise.StateSuspended, session: true,
			contract: api.DaemonAPIVersion(), suspendedBy: supervise.SuspendedByController},
		podUpdateRole{role: claim.RoleReviewer, state: supervise.StateSuspended, session: true,
			contract: api.DaemonAPIVersion(), suspendedBy: supervise.SuspendedByController},
		readyWorker(claim.RoleTester),
	)
	rig.drifts(podUpdateDrift)

	rig.tick()
	rig.awaitRound(claim.RoleTester, podUpdateRound)
	rig.awaitRound(claim.RoleImplementer, podUpdateRound)
	rig.awaitRound(claim.RoleReviewer, podUpdateRound)
	rig.signal(claim.RoleTester, "a1b2c3d")
	rig.clockAt(podUpdateBound)
	rig.tick()

	if calls := rig.replacements(); len(calls) != 0 {
		t.Fatalf("at the bound %s ReplacePod was called %d times under the controller's holds", podUpdateBound, len(calls))
	}
	notices := rig.notices()
	if len(notices) != 1 {
		t.Fatalf("at the bound %s the controller was told %d times, want once", podUpdateBound, len(notices))
	}
	if rows := rig.rows(record.OutboxKindNotice); len(rows) != 0 {
		t.Fatalf("the sweep wrote %d architect notices, want none: the controller alone is told of a held round", len(rows))
	}
	reason := notices[0].Reason
	for _, want := range []string{
		"The controller suspended implementer (suspended), reviewer (suspended). The controller can resume them.",
		"The daemon does not replace the pod until a resume lifts each of these suspensions.",
	} {
		if !strings.Contains(reason, want) {
			t.Errorf("the notice says %q, want it to say %q", reason, want)
		}
	}
	if strings.Contains(strings.ToLower(reason), "operator") {
		t.Errorf("the notice says %q, which names the operator for holds the controller placed", reason)
	}
	wantWaiting(t, notices[0], map[claim.Role]bool{claim.RoleImplementer: false, claim.RoleReviewer: false, claim.RoleTester: true})
	wantNoRefusedNotice(t, rig)

	lines := loggedLines(t, rig.logs.String(), "a suspension that only a resume lifts holds this update round")
	if len(lines) == 0 {
		t.Fatalf("the walk logged no line of the hold, want one naming each hold")
	}
	held, _ := lines[0]["held"].([]any)
	if want := []any{"the controller's suspension holds implementer", "the controller's suspension holds reviewer"}; !slices.Equal(held, want) {
		t.Errorf("the walk's line names the holds %v, want %v", held, want)
	}
}

// A failed claim runs no process and no turn on the pod, and the round asks it nothing, so the
// round does not wait for it: once every other claim has answered and no turn and no claim's
// activity report holds the round (roundEnd.holding), the pod is replaced and the round is over.
// This is the first contract-46 roll's shape: a planner failed at contract 41, which records no
// round, beside three workers at contract 45 that each answered. Held for the planner, the round
// would never end, and every answered worker's next task would wait behind it.
func TestPodUpdateReplacesThePodWithoutWaitingForAFailedClaim(t *testing.T) {
	t.Parallel()
	behind := supervise.PodUpdateContract - 1
	answering := []claim.Role{claim.RoleImplementer, claim.RoleReviewer, claim.RoleTester}
	roles := []podUpdateRole{{role: claim.RolePlanner, state: supervise.StateFailed, session: true, contract: 41}}
	for _, role := range answering {
		roles = append(roles, podUpdateRole{role: role, state: supervise.StateReady, session: true, inPod: true, contract: behind})
	}
	rig := newPodUpdateRig(t, roles...)
	rig.drifts(podUpdateDrift)

	rig.tick()
	for _, role := range answering {
		rig.awaitRound(role, podUpdateRound)
		rig.signal(role, "")
	}
	if planner := rig.claimOf(claim.RolePlanner); planner.State != supervise.StateFailed || planner.UpdateSignalledAt != nil {
		t.Fatalf("the planner = %s with answer %v, want it failed and never answering", planner.State, planner.UpdateSignalledAt)
	}

	rig.tick()

	rig.awaitReplacement(1, "once every claim but the failed one answered")
	for _, role := range answering {
		rig.awaitClaim(role, "its round to end with the replacement", func(c supervise.Claim) bool { return c.UpdateRound == "" })
	}
}

// A round every role answered with the ready_for_update call goes to its replacement on those
// answers alone: from the first answer on, the runtime is asked nothing for it but the one
// ReplacePod, with only the sweep's own reads of the pod (PodDrift) and of its processes beside
// it. The answers end the round before its bound, so no line of a bounded end is written, and
// the sweeps after the replacement replace nothing more.
func TestPodUpdateReplacesThePodOnReadyForUpdateAnswersWithOneReplacePod(t *testing.T) {
	t.Parallel()
	roles := []claim.Role{claim.RoleImplementer, claim.RoleTester}
	rig := newPodUpdateRig(t, readyWorker(claim.RoleImplementer), readyWorker(claim.RoleTester))
	rig.drifts(podUpdateDrift)
	rig.tick()
	for _, role := range roles {
		rig.awaitAsked(role, podUpdateRound)
	}

	before := len(rig.rt.Calls())
	for _, role := range roles {
		rig.signal(role, "a1b2c3d")
	}
	rig.awaitReplacement(1, "once every role answered with the ready_for_update call")
	rig.drifts()
	for _, role := range roles {
		rig.awaitClaim(role, "its round to end with the replacement", func(c supervise.Claim) bool { return c.UpdateRound == "" })
	}
	rig.tick()
	rig.tick()

	if calls := rig.replacements(); len(calls) != 1 {
		t.Fatalf("the pod was replaced %d times, want once", len(calls))
	}
	if notDue := rig.notDue(); len(notDue) != 0 {
		t.Errorf("the replacement was refused inside ReplacePod %d times, want none", len(notDue))
	}
	// The replacement reads the workspace once before it is made (R7 of #5285).
	var asked []string
	reads := 0
	for _, call := range rig.rt.Calls()[before:] {
		asked = append(asked, call.Method)
		switch call.Method {
		case "WorkspaceWork":
			reads++
		// PodRepository is a sweep read like PodDrift: groupDrift asks the pod which repository
		// it was built from at every sweep, once per group, to read a corrected repository as
		// drift (repositoryDrift). Each launch asks it too, of the process it started, to record
		// the repository that process works (supervise's workingRepository). It decides nothing of
		// this round, which no correction opened.
		case "ReplacePod", "PodDrift", "PodRepository", "Probe", "Observe", "ReconcileOrphans":
		default:
			t.Errorf("the runtime was called %s for the round, want nothing but the sweep's reads, one read of the workspace and one ReplacePod: %v", call.Method, asked)
		}
	}
	if reads != 1 {
		t.Errorf("the workspace was read %d times for the round, want once before the replacement: %v", reads, asked)
	}
	if lines := loggedLines(t, rig.logs.String(), podUpdateBoundLine); len(lines) != 0 {
		t.Errorf("the sweep logged a bounded end %+v for a round its answers ended", lines)
	}
	if notices := rig.notices(); len(notices) != 0 {
		t.Fatalf("the controller was told %+v; a round that finishes by itself needs no one", notices)
	}
}

// podUpdateAccountDrift is the reason PodDrift gives for a pod running as a ServiceAccount other
// than the configured one, spelled as drift.go builds it: runtime.BreakingDrift + "account " +
// <the account the pod runs as> + ", now " + <the configured account> (PodDrift, accountDrift),
// here a pod left on `default` under a configuration that now names `legion-worker`. The mark
// says the drift breaks the pod (R7 of #5285, spec v23). This round rig scripts
// PodDrift, so nothing here reads drift.go: the sandbox package's
// TestPodDriftNamesTheServiceAccountThePodRunsAs holds that spelling, and this copy of it only
// makes the round below one opened on the account.
const podUpdateAccountDrift = runtime.BreakingDrift + "account default, now legion-worker"

// The ServiceAccount a pod runs as reaches its replacement the way every other drift of an issue
// pod does, and that is the whole of what this test holds. A pod created under the account the
// configuration has since moved off used to be replaced by the next launch of any of its roles,
// which cut every turn running in the pod and deleted its disk with everything unpushed still on
// it. The account is now one of PodDrift's reasons for every pod a round covers, so a round
// opened on that reason alone does what a round does: every worker claim the round asks is asked
// and answers, and only then is the pod replaced and the claims let go of the round. The rest of
// the round's machinery is held by the tests around this one; this one holds the daemon's half of
// the account's path, with PodDrift's half held in the sandbox package.
func TestPodUpdateCarriesAnAccountDriftedPodToItsReplacement(t *testing.T) {
	t.Parallel()
	roles := []claim.Role{claim.RoleArchitect, claim.RoleImplementer}
	rig := newPodUpdateRig(t, readyWorker(claim.RoleArchitect), readyWorker(claim.RoleImplementer))
	rig.drifts(podUpdateAccountDrift)

	rig.tick()
	for _, role := range roles {
		asked := rig.awaitRound(role, podUpdateRound)
		if want := recordedReasons(podUpdateAccountDrift); asked.UpdateReasons != want {
			t.Errorf("%s UpdateReasons = %q, want the account reason %q and nothing else",
				role, asked.UpdateReasons, want)
		}
		rig.signal(role, "")
		rig.awaitClaim(role, "its answer to the round the account opened", func(c supervise.Claim) bool {
			return c.UpdateRound == podUpdateRound && c.UpdateSignalledAt != nil
		})
	}

	calls := rig.awaitReplacement(1, "once every worker of the account-drifted pod answered")
	if calls[0].Pod.Locator == nil || calls[0].Pod.Locator.Sandbox.PodUID != podUpdatePod {
		t.Fatalf("ReplacePod called with %+v, want a process of the account-drifted pod %s", calls[0].Pod, podUpdatePod)
	}
	for _, role := range roles {
		rig.awaitClaim(role, "its round to end with the replacement", func(c supervise.Claim) bool {
			return c.UpdateRound == "" && c.UpdateSignalledAt == nil
		})
	}
}

// Drift that clears while a round is open — the operator put the configuration back — ends
// nothing. A round, once opened, ends only by replacing its pod or because that pod is gone: it
// has already asked each worker it asks to do the steps of its update message
// (supervise.UpdateTask) and to start no new work, each has answered or is about to, and no path
// is left that lets one carry on in a pod it was told would be replaced. So the pod is replaced
// here too, which is one restart of each worker in its own session.
func TestPodUpdateReplacesThePodWhenTheDriftClearsUnderAnOpenRound(t *testing.T) {
	t.Parallel()
	rig := newPodUpdateRig(t, readyWorker(claim.RoleImplementer))
	rig.drifts(podUpdateDrift)

	rig.tick()
	rig.awaitRound(claim.RoleImplementer, podUpdateRound)
	rig.signal(claim.RoleImplementer, "a1b2c3d")

	rig.drifts()
	rig.tick()

	rig.awaitReplacement(1, "once the drift had gone away: the one replacement the round was opened for")
	rig.awaitClaim(claim.RoleImplementer, "its round to end with the replacement", func(c supervise.Claim) bool {
		return c.UpdateRound == ""
	})
}

// A pod can still be replaced where it stands for a failure of its own — a terminal pod, a failed
// init container, a superseded disk — and that deletes the disk with everything unpushed on it.
// The issue is told so, naming the roles that had not answered, and the round ends.
//
// Two things say the pod went, and this is the second of them: the pod the claims record now is
// another one, which the displaced path brought each role back into. The first is the runtime
// reading the pod gone, which ends the round at the sweep that reads it
// (TestPodUpdateEndsTheRoundAtTheFirstReadOfAGonePod). Which of them the sweep reaches first
// decides nothing but the log line: the report is read from the round's own record of the
// claims it asked and what each had done when it left (supervise's Claim.UpdateLeftRound), so
// it is the same either way. A claim that records no pod at all says nothing of the kind.
func TestPodUpdateWritesOnTheIssueWhenThePodWentWithoutItsRound(t *testing.T) {
	t.Parallel()
	rig := newPodUpdateRig(t, readyWorker(claim.RoleImplementer), readyWorker(claim.RoleTester))
	rig.drifts(podUpdateDrift)

	rig.tick()
	rig.awaitRound(claim.RoleImplementer, podUpdateRound)
	rig.awaitRound(claim.RoleTester, podUpdateRound)
	rig.signal(claim.RoleTester, "a1b2c3d")

	// The pod the round was opened over is gone, and each role is back in the pod that replaced
	// it, which is what the next sweep reads once the displaced path has relaunched them.
	rig.tickBackIn(podUpdateReplacementPod)

	messages := rig.messages()
	if len(messages) != 1 {
		t.Fatalf("the issue was written on %d times, want once for the pod that went", len(messages))
	}
	if !strings.Contains(messages[0], podUpdateRound) {
		t.Errorf("the message does not name the round %s: %s", podUpdateRound, messages[0])
	}
	if !strings.Contains(messages[0], string(claim.RoleImplementer)) {
		t.Errorf("the message does not name the implementer, which had not answered: %s", messages[0])
	}
	if strings.Contains(messages[0], string(claim.RoleTester)) {
		t.Errorf("the message names the tester, which had answered and lost nothing: %s", messages[0])
	}
	for _, role := range []claim.Role{claim.RoleImplementer, claim.RoleTester} {
		rig.awaitClaim(role, "its round to end with the pod", func(c supervise.Claim) bool { return c.UpdateRound == "" })
	}
	if calls := rig.replacements(); len(calls) != 0 {
		t.Fatalf("ReplacePod called %d times for a pod that is already gone", len(calls))
	}
}

// A pod whose disk is a kept volume can go before its round is over, and its disk does not go with
// it: the volume is the issue's Sandbox's own, and the issue's next pod mounts it. The message on
// the issue then says that the work the roles did not push is still on that volume. The runtime
// answers whether the issue's Sandbox kept the pod's volume, asked with the time the round opened
// (runtime.IssueVolumeReader): a Sandbox made after the round opened, by a reset or a change of
// the disk's shape, holds a new volume, and the work is lost as it is for an ephemeral volume. In
// both of those cases the message is the one every other pod's issue is told, word for word.
//
// A round whose pod was built from a repository the issue's record has left says more of a kept
// volume: the work is in the workspace of that repository, and the next pod makes a workspace of
// the new repository beside it, where every role works. So the message names the old workspace's
// path and tells a role how to keep the work, with other reasons in the round or without them. On
// such a round, whatever the disk, the pushed work is on the old repository's issue branch and the
// new pod's origin is the new repository, so the last sentence names both. The message of every
// other round, and the disk's part of it for an ephemeral volume, is the one above, word for word.
func TestAPodGoneFromAKeptVolumeSaysTheWorkStays(t *testing.T) {
	t.Parallel()
	moved := keptVolumeMovedTo(podUpdateCorrectedRepo)
	before, after := podUpdateStart.Add(-time.Hour), podUpdateStart.Add(time.Minute)
	for _, tc := range []struct {
		name string
		// created is when the issue's kept Sandbox was made, zero for none.
		created time.Time
		// drifted is whether the runtime reads podUpdateDrift on the pod, a drift that breaks it
		// (drifts), which the round records opening on runtime.BreakingDrift; corrected is whether
		// Dispatch moved the issue to podUpdateCorrectedRepo, which adds podUpdateRepositoryReason,
		// a drift that breaks the pod too, after the runtime's reasons (groupDrift).
		drifted, corrected bool
		disk               string
	}{
		{"a kept volume made before the round opened", before, true, false, podUpdateKeptVolumeStays},
		{"a kept volume made after the round opened", after, true, false, podUpdateDiskLost},
		{"an ephemeral volume", time.Time{}, true, false, podUpdateDiskLost},
		{"a kept volume of a repository the issue has left", before, false, true, moved},
		{"a kept volume of a repository the issue has left, with another drift",
			before, true, true, moved},
		{"an ephemeral volume of a repository the issue has left", time.Time{}, false, true, podUpdateDiskLost},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rig := newPodUpdateRig(t, readyWorker(claim.RoleImplementer), readyWorker(claim.RoleTester))
			var reasons []string
			if tc.drifted {
				rig.drifts(podUpdateDrift)
				reasons = append(reasons, runtime.BreakingDrift+podUpdateDrift)
			}
			if tc.corrected {
				rig.corrects(podUpdateCorrectedRepo, podUpdateCorrectedBranch)
				reasons = append(reasons, podUpdateRepositoryReason)
			}
			if !tc.created.IsZero() {
				rig.rt.ScriptKeptVolume(podUpdateIssue, tc.created)
			}
			pushed := podUpdateAtOrigin
			if tc.corrected {
				pushed = pushedMovedTo(podUpdateCorrectedRepo)
			}
			want := implementerLostWith(runtime.RoundReasons(reasons), tc.disk, pushed)

			rig.tick()
			rig.awaitRound(claim.RoleImplementer, podUpdateRound)
			rig.awaitRound(claim.RoleTester, podUpdateRound)
			rig.signal(claim.RoleTester, "a1b2c3d")
			rig.tickBackIn(podUpdateReplacementPod)

			messages := rig.messages()
			if len(messages) != 1 {
				t.Fatalf("the issue was written on %d times, want once for the pod that went", len(messages))
			}
			if messages[0] != want {
				t.Fatalf("the message on the issue =\n%s\nwant\n%s", messages[0], want)
			}
			for _, role := range []claim.Role{claim.RoleImplementer, claim.RoleTester} {
				rig.awaitClaim(role, "its round to end with the pod", func(c supervise.Claim) bool { return c.UpdateRound == "" })
			}
		})
	}
}

// podUpdateOldWorkspace is where the pod of podUpdateRepo kept the issue's workspace: the
// directory names the repository and the issue's key, lowercased.
const podUpdateOldWorkspace = "/legion/workspaces/acme/widgets/legion-484"

// podUpdateKeptVolumeStays is what the message on a gone pod says of a kept volume that is still
// there, on a round of an issue that moved to no other repository, podUpdateDiskLost what it says
// of a disk that went with the pod, whatever the repository, and podUpdateAtOrigin that message's
// last sentence on a round of an issue that moved to no other repository, whatever the disk.
const (
	podUpdateKeptVolumeStays = "The pod's disk is a kept volume, and the volume is still there. " +
		"Work that these roles did not push is on that volume. " +
		"The next pod of this issue mounts the volume."
	podUpdateDiskLost = "The pod's disk went with the pod. Work that these roles did not push is lost."
	podUpdateAtOrigin = "Each role must read its issue branch at origin " +
		"to see the work that it pushed."
)

// implementerLostWith is the message on the issue whose pod went before its round was over, with
// the implementer the one role that had not answered: reasons is what the round recorded, disk
// what the message says of the pod's disk, and pushed its last sentence, where the pushed work is.
func implementerLostWith(reasons, disk, pushed string) string {
	return "The pod that ran this issue's roles is gone. " +
		"The daemon opened an update round over that pod (" + podUpdateRound + "). " +
		"The reasons were: " + reasons + ". " +
		"The pod went before the round was over.\n\n" +
		"These roles did not answer the update round before the pod went: " +
		"implementer (ready). " + disk +
		"\n\nThe daemon starts each role again, in the same session, on a new pod. " + pushed
}

// keptVolumeMovedTo is what that message says of a kept volume that is still there, on a round
// whose pod was built from podUpdateRepo while the issue's record holds the repository to when
// the message is written, whatever drift opened the round.
func keptVolumeMovedTo(to string) string {
	return "The pod's disk is a kept volume, and the volume is still there. " +
		keptWorkMovedTo("Work that these roles did not push", to)
}

// keptWorkMovedTo is what a message of a round on the issue says of the work on such a kept
// volume, unpushed being the words that message names the work with: the message on a gone pod
// (keptVolumeMovedTo) and the message of a replacement that passed over a role
// (TestAReplacementOverAPassedOverRoleNamesThePodsRepositoryWhereTheIssueMoved).
func keptWorkMovedTo(unpushed, to string) string {
	return "This issue moved from the repository `" + podUpdateRepo + "` " +
		"to the repository `" + to + "`. " +
		unpushed + " is on that volume, " +
		"in the workspace of `" + podUpdateRepo + "` at `" + podUpdateOldWorkspace + "`. " +
		"The next pod of this issue mounts the volume. " +
		"That pod makes a new workspace of `" + to + "`. " +
		"Every role works in that new workspace. " +
		"No role works in the workspace of `" + podUpdateRepo + "` again. " +
		"To keep that work, read it at `" + podUpdateOldWorkspace + "` in the next pod. " +
		"Put that work on the issue branch in the new workspace. Then push the issue branch."
}

// pushedMovedTo is the last sentence of that message on such a round, whatever the disk: the
// pushed work is on the issue branch of podUpdateRepo, and the new pod's origin is to.
func pushedMovedTo(to string) string {
	return "Work that each role pushed before the pod went " +
		"is on the issue branch of the repository `" + podUpdateRepo + "`. " +
		"In the new pod, origin is the repository `" + to + "`. " +
		"To see that work, each role must read the issue branch of the repository `" +
		podUpdateRepo + "`."
}

// tickBackIn is one sweep over claims that record pod rather than the one their round was opened
// over: the pod went, and the displaced path brought each role back into the pod that replaced
// it. The claims the store holds still record the old pod, so what the sweep reads is the whole
// of the difference.
func (r *podUpdateRig) tickBackIn(pod string) {
	r.t.Helper()
	claims, err := r.sup.Claims(r.ctx)
	if err != nil {
		r.t.Fatalf("read the claims for the sweep: %v", err)
	}
	for i := range claims {
		if claims[i].Locator != nil {
			claims[i].Locator = podUpdateLocator(claims[i].Token, podUpdateIssue, pod)
		}
	}
	r.s.reconcilePodUpdates(r.ctx, claims)
}

// settle waits for every send role's machine started to have had its outcome handled, so a test
// that reads what the worker was sent reads all of it.
func (r *podUpdateRig) settle(role claim.Role) {
	r.t.Helper()
	m, ok := r.sup.Machine(r.tokens[role])
	if !ok {
		r.t.Fatalf("%s is not supervised", role)
	}
	m.Wait()
}

// podGone scripts the runtime to answer that the pod the claims of the issue record is not there
// at all (runtime.ErrPodGone), as the Sandbox runtime answers a pod replaced where it stood for
// a failure of its own: the pod is gone from the cluster while the claims still record it, which
// is what every sweep between that pod's end and the relaunch of each role reads.
func (r *podUpdateRig) podGone() {
	r.t.Helper()
	for _, token := range r.tokens {
		r.rt.ScriptPodGone(token, true)
	}
}

// The pod of an open round can go before any claim records another one: it is replaced where it
// stands for a failure of its own, and the claims record it for as long as the displaced path
// takes to relaunch each role. The first sweep that reads it gone is where the round ends and
// where what was lost is decided — the roles that had not answered by then — and the issue is
// told so there and then.
//
// Nothing a worker does afterwards changes that report. Each role is relaunched into the pod
// that replaced this one inside the window a round left open would span, and an answer from one
// of those processes is an answer about a pod the round never covered: counted, it would say the
// issue lost nothing where the implementer's unpushed work went with the disk.
func TestPodUpdateEndsTheRoundAtTheFirstReadOfAGonePod(t *testing.T) {
	t.Parallel()
	rig := newPodUpdateRig(t, readyWorker(claim.RoleImplementer), readyWorker(claim.RoleTester))
	rig.drifts(podUpdateDrift)

	rig.tick()
	rig.awaitRound(claim.RoleImplementer, podUpdateRound)
	rig.awaitRound(claim.RoleTester, podUpdateRound)
	rig.signal(claim.RoleTester, "a1b2c3d")
	conn := rig.workers[claim.RoleTester]
	before := len(conn.Prompts())

	rig.podGone()
	rig.tick()

	// The message is written inside the sweep, so it is there when the tick returns; the round
	// ends through each claim's own machine, which is what the wait below is for.
	messages := rig.messages()
	if len(messages) != 1 {
		t.Fatalf("the issue was written on %d times at the sweep that read the pod gone, want once for the pod that went", len(messages))
	}
	if !strings.Contains(messages[0], podUpdateRound) {
		t.Errorf("the message does not name the round %s: %s", podUpdateRound, messages[0])
	}
	if !strings.Contains(messages[0], string(claim.RoleImplementer)) {
		t.Errorf("the message does not name the implementer, which had not answered: %s", messages[0])
	}
	if strings.Contains(messages[0], string(claim.RoleTester)) {
		t.Errorf("the message names the tester, which had answered and lost nothing: %s", messages[0])
	}
	if calls := rig.replacements(); len(calls) != 0 {
		t.Fatalf("ReplacePod called %d times for a pod that is not there", len(calls))
	}
	for _, role := range []claim.Role{claim.RoleImplementer, claim.RoleTester} {
		rig.awaitClaim(role, "its round to end at the sweep that read its pod gone",
			func(c supervise.Claim) bool { return c.UpdateRound == "" })
	}
	rig.settle(claim.RoleTester)
	if sent := conn.Prompts()[before:]; len(sent) != 0 {
		t.Fatalf("the worker that had answered was sent %+v, want nothing: its pod went, and its launch is what starts it again", sent)
	}

	// The implementer comes back in the pod that replaced the old one and answers the round its
	// task named. The round ended with the pod it was opened over, so that answer is refused and
	// the report the gone read decided stands.
	back := rig.claimOf(claim.RoleImplementer)
	m, ok := rig.sup.Machine(back.Token)
	if !ok {
		t.Fatal("the implementer is not supervised")
	}
	if err := m.Handle(rig.ctx, supervise.PodUpdateSignalled{
		Claim: back.Token, Generation: back.Generation, Session: back.Session, Round: podUpdateRound, Head: "e4f5a6b",
	}); err == nil {
		t.Fatal("an answer naming the round of the pod that went was accepted; that round ended with its pod")
	}
	rig.tickBackIn(podUpdateReplacementPod)

	if after := rig.messages(); len(after) != 1 {
		t.Fatalf("the issue was written on %d times once a worker answered in the pod that replaced the round's own, want the one report the gone read decided", len(after))
	}
	if c := rig.claimOf(claim.RoleImplementer); c.UpdateSignalledAt != nil {
		t.Errorf("the implementer records an answer at %s to a round that is over", c.UpdateSignalledAt)
	}
}

// The same first read of a gone pod, over a round every worker had already answered: the workers
// pushed everything they wanted kept before the pod went, so nothing was lost and the issue is
// told nothing. The round still ends there — its pod is gone, and no replacement it could make
// would be of that pod — and nobody is told of it either: a round that ends with
// nothing lost is nobody's business.
func TestPodUpdateEndsAGonePodsRoundWithNoMessageWhenEveryWorkerAnswered(t *testing.T) {
	t.Parallel()
	rig := newPodUpdateRig(t, readyWorker(claim.RoleImplementer), readyWorker(claim.RoleTester))
	rig.drifts(podUpdateDrift)

	rig.tick()
	roles := []claim.Role{claim.RoleImplementer, claim.RoleTester}
	for _, role := range roles {
		rig.awaitRound(role, podUpdateRound)
		rig.signal(role, "a1b2c3d")
	}

	rig.podGone()
	rig.tick()

	for _, role := range roles {
		rig.awaitClaim(role, "its round to end at the sweep that read its pod gone",
			func(c supervise.Claim) bool { return c.UpdateRound == "" })
	}
	if messages := rig.messages(); len(messages) != 0 {
		t.Fatalf("the issue was written %q; every worker of the round had answered, so the pod took nothing unpushed with it", messages)
	}
	if notices := rig.notices(); len(notices) != 0 {
		t.Fatalf("the controller was told %+v of a round that ended with nothing lost", notices)
	}
	if calls := rig.replacements(); len(calls) != 0 {
		t.Fatalf("ReplacePod called %d times for a pod that is not there", len(calls))
	}
}

// A round every worker answered whose claims stop recording its pod between the sweep's
// snapshot and the live read the replacement is decided from: an operator suspended the one
// answered worker, and the suspension let its process go (letGo clears the locator). The pod is
// still there and still drifted, so nothing is replaced, nothing is logged as replaced, and the
// round stays open on the claims with their answers standing. Ended here, the round would leave
// a drifted pod nothing has replaced, the task it was holding would go out, and the next tick
// would open the same round over the same pod again.
//
// Its operator then resumes it, and its launch reads the round as it runs (roundPodEndsAtLaunch):
// the worker answered, no process runs in the round's pod and nothing holds it, so the launch
// replaces the pod as the round's own replacement and starts the worker in the pod in its place
// (dispatch://INFRA-4109 R7). The sweep that reads the worker there ends the round as that
// replacement, which is the only end the round had left, and nothing replaces a pod through it.
func TestPodUpdateKeepsARoundWhoseLiveClaimStopsRecordingItsLivePod(t *testing.T) {
	t.Parallel()
	const replaced = podUpdateReplacedLine
	rig := newPodUpdateRig(t, readyWorker(claim.RoleImplementer))
	rig.drifts(podUpdateDrift)

	rig.tick()
	rig.awaitRound(claim.RoleImplementer, podUpdateRound)
	rig.signal(claim.RoleImplementer, "a1b2c3d")
	rig.settleAll()

	// The group this tick carries, read while the worker still records the round's pod. Minutes
	// later in that same tick its operator suspends it, so the live read finds no pod at all.
	group := rig.snapshot()
	rig.suspendByOperator(claim.RoleImplementer)

	rig.s.reconcilePodUpdates(rig.ctx, group)

	if calls := rig.replacements(); len(calls) != 0 {
		t.Fatalf("the pod was replaced %d times with no claim recording a process in it", len(calls))
	}
	if lines := loggedLines(t, rig.logs.String(), replaced); len(lines) != 0 {
		t.Fatalf("the sweep logged the pod replaced %d times having replaced nothing: %+v", len(lines), lines)
	}
	if messages := rig.messages(); len(messages) != 0 {
		t.Fatalf("the issue was written %q of a pod that is still there", messages)
	}
	if notices := rig.notices(); len(notices) != 0 {
		t.Fatalf("the controller was told %+v of a round one sweep away from its replacement", notices)
	}
	if c := rig.claimOf(claim.RoleImplementer); c.UpdateRound != podUpdateRound || c.UpdateSignalledAt == nil {
		t.Fatalf("the claim after the sweep = round %q answered=%t, want the round open on it and its answer standing",
			c.UpdateRound, c.UpdateSignalledAt != nil)
	}

	token := rig.tokens[claim.RoleImplementer]
	conn := fake.NewConn()
	rig.conns.Register(token, conn)
	rig.workers[claim.RoleImplementer] = conn
	rig.rt.ScriptResume(fake.SpawnResult{Locator: *podUpdateLocator(token, podUpdateIssue, podUpdatePod)})
	rig.handle(claim.RoleImplementer, supervise.RequestResume{Claim: token, By: supervise.SuspendedByOperator})
	pod := podOf(rig.claimOf(claim.RoleImplementer).Locator)
	if pod == "" || pod == podUpdatePod {
		t.Fatalf("the operator's resume launched the worker into pod %q, want the pod in place of the round's %s, which nothing holds", pod, podUpdatePod)
	}
	rig.registerInto(claim.RoleImplementer, pod)
	// The resumed process sends its first report, that nothing runs, as Oh My Pi does after a launch.
	rig.reportsNothingRunning(claim.RoleImplementer)

	rig.awaitSwept(claim.RoleImplementer, "its round to end as the launch's replacement",
		func(c supervise.Claim) bool { return c.UpdateRound == "" })
	if at := rig.rt.CallsOf("ReplaceRoundPodAtLaunch"); len(at) != 1 || at[0].PodUID != podUpdatePod {
		t.Fatalf("the launch replaced %+v, want the round's pod %s once", at, podUpdatePod)
	}
	if calls := rig.replacements(); len(calls) != 0 {
		t.Fatalf("ReplacePod called %+v, want none: the launch made the round's replacement", calls)
	}
	if lines := loggedLines(t, rig.logs.String(), replaced); len(lines) != 1 || lines[0]["atLaunch"] != true {
		t.Fatalf("the sweep logged the round's replacement %+v, want once, as made at the launch", lines)
	}
}

// suspendByOperator is the operator suspending a claim, settled: the process goes with the
// suspension (letGo clears the locator), and the machine is deciding nothing by the time it
// returns, since a sweep's live read counts a claim whose machine is deciding as one that has
// not answered (masked) and would decide something else entirely.
func (r *podUpdateRig) suspendByOperator(role claim.Role) {
	r.t.Helper()
	r.suspendBy(role, supervise.SuspendedByOperator)
}

// suspendBy is a suspension by source of role's claim, settled as suspendByOperator's is. One by
// the daemon lets the process go as the operator's does, and holds no rule (Claim.RuleHolds).
func (r *podUpdateRig) suspendBy(role claim.Role, source supervise.SuspendSource) {
	r.t.Helper()
	r.handle(role, supervise.RequestSuspend{Claim: r.tokens[role], By: source})
	r.awaitClaim(role, "the suspension to let its process go", func(c supervise.Claim) bool {
		return c.State == supervise.StateSuspended && c.Locator == nil
	})
	r.settleAll()
}

// resumeInPod is the operator resuming a suspended claim of an open round: the session is
// relaunched, and a launch into a pod that has merely drifted keeps that pod, so the process
// comes up in the very pod the round is open over. The claim is a worker of that round again
// with its answer standing (Claim.LeftPodRound), and it registers and readies there as
// startInPod's role does.
func (r *podUpdateRig) resumeInPod(role claim.Role) {
	r.t.Helper()
	token := r.tokens[role]
	conn := fake.NewConn()
	r.conns.Register(token, conn)
	r.workers[role] = conn
	r.rt.ScriptResume(fake.SpawnResult{Locator: *podUpdateLocator(token, podUpdateIssue, podUpdatePod)})
	r.handle(role, supervise.RequestResume{Claim: token, By: supervise.SuspendedByOperator})
	generation := r.claimOf(role).Generation
	for _, ev := range []supervise.Event{
		supervise.StreamHello{Claim: token, Generation: generation},
		supervise.RequestRegister{Claim: token, Generation: generation, Session: "ses_" + string(role),
			SessionFile: "/sessions/" + string(role) + ".jsonl", CapabilityHash: []byte(role), PluginContract: api.DaemonAPIVersion()},
		supervise.RequestReady{Claim: token, Generation: generation, Session: "ses_" + string(role)},
	} {
		r.handle(role, ev)
	}
	if c := r.claimOf(role); c.State != supervise.StateReady || podOf(c.Locator) != podUpdatePod {
		r.t.Fatalf("the %s its operator resumed is %s at %+v, want it ready in the round's own pod %s",
			role, c.State, c.Locator, podUpdatePod)
	}
}

// The same round whose live claims record no process in its pod, with the pod really gone: it
// was replaced where it stood for a failure of its own while the sweep ran. There is nothing to
// replace it through and nothing to wait for, so the round ends there, through the path every
// answer of the runtime that a round's pod is gone takes (endRoundOverAGonePod), and the issue is
// written what that path writes: nothing, because every worker of this round had answered and
// the pod took nothing unpushed with it. Claims recording the pod in the round's place are the
// other reading of a gone pod, and they end a round through podWentWithoutItsRound or
// endPodUpdates instead (reconcileIssuePodUpdate).
//
// The suspension that lets the process go here is an operator's, and the clock is past the
// round's bound, which is the hold the bound never steps over. It holds a pod that is there, and
// this one is not: the pod is read before the hold (readReplacement, roundWithNoProcessInItsPod),
// so the round ends rather than wait for the resume of a claim on a pod that no longer exists.
func TestPodUpdateEndsTheRoundWhenTheRuntimeSaysItsUnrecordedPodIsGone(t *testing.T) {
	t.Parallel()
	const overAGonePod = "supervise: the pod of this issue's update round is not there, and every claim of the round had answered; nothing was lost and the round is over"
	rig := newPodUpdateRig(t, readyWorker(claim.RoleImplementer))
	rig.drifts(podUpdateDrift)

	rig.tick()
	rig.awaitRound(claim.RoleImplementer, podUpdateRound)
	rig.signal(claim.RoleImplementer, "a1b2c3d")
	rig.settleAll()
	rig.clockAt(podUpdateBound.Add(time.Hour))

	group := rig.snapshot()
	rig.suspendByOperator(claim.RoleImplementer)
	rig.s.runtime = &podGoneAfterTheDriftRead{Runtime: rig.rt}

	rig.s.reconcilePodUpdates(rig.ctx, group)

	rig.awaitClaim(claim.RoleImplementer, "its round to end with the pod that is not there",
		func(c supervise.Claim) bool { return c.UpdateRound == "" })
	if lines := loggedLines(t, rig.logs.String(), overAGonePod); len(lines) != 1 {
		t.Fatalf("the sweep ended the round over a gone pod %d times, want once: %+v", len(lines), lines)
	}
	if messages := rig.messages(); len(messages) != 0 {
		t.Fatalf("the issue was written %q; every worker of the round had answered, so the pod took nothing unpushed with it", messages)
	}
	if notices := rig.notices(); len(notices) != 0 {
		t.Fatalf("the controller was told %+v of a round that ended with nothing lost", notices)
	}
	if calls := rig.replacements(); len(calls) != 0 {
		t.Fatalf("ReplacePod called %d times for a pod that is not there", len(calls))
	}
}

// podGoneAfterTheDriftRead is the runtime with the round's pod going while one sweep runs: the
// first read of a pod answers what the test scripted, and every read after it answers
// runtime.ErrPodGone, as a runtime answers a pod replaced where it stood a moment before. The
// sweep reads the drift of the pod the claims record first and asks about the round's own pod
// last, so the pod is there when the round is found complete and gone when the round asks what
// became of it — the window this round can only end in as a gone pod's round.
type podGoneAfterTheDriftRead struct {
	runtime.Runtime
	reads atomic.Int64
}

func (r *podGoneAfterTheDriftRead) PodDrift(ctx context.Context, k runtime.Known) (runtime.DriftReasons, error) {
	if r.reads.Add(1) == 1 {
		return r.Runtime.PodDrift(ctx, k)
	}
	return nil, runtime.ErrPodGone
}

// A round ends in three ways, and none of them leaves its worker a word from the daemon. The
// worker here has answered and holds nothing: the round's ask is a message on its topic rather
// than a task, and the round held every task since. The pod the round was opened over
// is gone whichever way the round ended — the replacement this round made, a pod that went
// without its round while a worker of it had work unpushed, or a pod that went once every worker
// of the round had answered — so the worker comes back on the session it kept and a disk built
// new, where its launch is what starts the process and nothing of the round's end prompts the
// agent in it. What keeps that session is the launch's own ResumeSessionFile (runtime.SpawnSpec),
// which only Resume sets, and the worker is told so in the prompt every role reads
// (internal/prompts/go/worker-common.md, "Your process is shorter than your session").
//
// What does prompt it is its relaunch's ready, a workflow fact that gives a phase worker holding
// nothing its phase's task once its new process is ready
// (TestAReplacedPhaseWorkerGetsItsUnfinishedTaskOnceWhenItsNewProcessIsReady), and, a bound
// after that last turn, the daemon's silence sweep, which finds a phase worker nothing has
// prompted and sends the phase's task again
// (TestSilentPhaseWorkerGetsItsTaskAgainAfterAPodReplacement). This rig binds no ready as a fact,
// advances no clock and runs no sweep, so what it reads is the end of the round alone.
func TestPodUpdateTellsItsWorkerNothingHoweverTheRoundEnds(t *testing.T) {
	t.Parallel()
	for name, tc := range map[string]struct {
		roles        []podUpdateRole
		end          func(*podUpdateRig)
		replacements int
	}{
		"the round replaced the pod": {
			roles:        []podUpdateRole{readyWorker(claim.RoleImplementer)},
			end:          func(r *podUpdateRig) { r.tick() },
			replacements: 1,
		},
		"the pod went without its round": {
			roles: []podUpdateRole{readyWorker(claim.RoleImplementer), readyWorker(claim.RoleTester)},
			end:   func(r *podUpdateRig) { r.tickBackIn(podUpdateReplacementPod) },
		},
		"the pod went once every worker of the round had answered": {
			roles: []podUpdateRole{readyWorker(claim.RoleImplementer)},
			// The round ends before any drift is read (reconcileIssuePodUpdate); the pod that
			// replaced it drifts from nothing, so no later sweep of the wait opens a round over it.
			end: func(r *podUpdateRig) { r.drifts(); r.tickBackIn(podUpdateReplacementPod) },
		},
	} {
		t.Run(name, func(t *testing.T) {
			rig := newPodUpdateRig(t, tc.roles...)
			rig.drifts(podUpdateDrift)
			rig.tick()
			// Every worker of the pod is in the round before the end under test is driven. The
			// sweep reads the round from the claims the store holds, and a claim whose round is
			// still being written is no member of it: the pod read gone under such a claim has
			// lost nobody, so the sweep opens a round over the pod that replaced this one
			// instead of ending the round over the pod that went.
			for _, role := range tc.roles {
				rig.awaitRound(role.role, podUpdateRound)
			}
			rig.signal(claim.RoleImplementer, "a1b2c3d")
			conn := rig.workers[claim.RoleImplementer]
			before := len(conn.Prompts())

			tc.end(rig)

			rig.awaitSwept(claim.RoleImplementer, "its round to end", func(c supervise.Claim) bool { return c.UpdateRound == "" })
			rig.settle(claim.RoleImplementer)
			if calls := rig.replacements(); len(calls) != tc.replacements {
				t.Fatalf("ReplacePod called %d times, want %d: this is not the end under test", len(calls), tc.replacements)
			}
			if sent := conn.Prompts()[before:]; len(sent) != 0 {
				t.Fatalf("the worker was sent %+v as the round ended, want nothing: the end of a round prompts nobody, and what prompts this worker is the silence sweep a bound later",
					sent)
			}
		})
	}
}

// Everything a round decides is in the durable claim columns, so a daemon that restarts in the
// middle of one resumes it from the store alone: the round, its clock, the ask's publish mark and
// the answer already given are all read back, and the next sweep replaces the pod on the answer
// the previous daemon received.
func TestPodUpdateResumesAnOpenRoundAfterARestart(t *testing.T) {
	t.Parallel()
	rig := newPodUpdateRig(t, readyWorker(claim.RoleImplementer), readyWorker(claim.RoleTester))
	rig.drifts(podUpdateDrift)

	rig.tick()
	rig.awaitAsked(claim.RoleImplementer, podUpdateRound)
	rig.awaitAsked(claim.RoleTester, podUpdateRound)
	rig.signal(claim.RoleImplementer, "a1b2c3d")

	next := rig.restart()

	for _, role := range []claim.Role{claim.RoleImplementer, claim.RoleTester} {
		c := next.claimOf(role)
		if c.UpdateRound != podUpdateRound || c.UpdateOpenedAt == nil || c.UpdateTaskedAt == nil {
			t.Fatalf("%s after the restart = %+v, want its open round read back from the store", role, c)
		}
	}
	if c := next.claimOf(claim.RoleImplementer); c.UpdateSignalledAt == nil || c.UpdateHead != "a1b2c3d" {
		t.Fatalf("the implementer's answer did not survive the restart: %+v", c)
	}

	next.drifts(podUpdateDrift)
	next.tick()
	if calls := next.replacements(); len(calls) != 0 {
		t.Fatalf("ReplacePod called %d times while the tester had not answered", len(calls))
	}
	next.signal(claim.RoleTester, "a1b2c3d")
	next.tick()

	next.awaitReplacement(1, "by the daemon that resumed the round")
}

// restart is a second daemon over the same Postgres: new machines, a new runtime, a wake pacer
// built afresh, and nothing of the first daemon's memory. The new machines' feeds run what the
// first daemon's ran before each decision (podUpdateRigOptions.beforeDecision), as the test's own
// seam rather than the daemon's memory.
func (r *podUpdateRig) restart() *podUpdateRig {
	r.t.Helper()
	r.sup.stop()
	st, err := store.Open(r.ctx, r.pool.Config().ConnString())
	if err != nil {
		r.t.Fatalf("open the store again: %v", err)
	}
	r.t.Cleanup(st.Close)
	rt := fake.NewRuntime()
	rt.Now = r.clock.Now
	swept := r.pod.over(rt)
	conns := fake.NewConns()
	sup := newSupervisor(r.ctx, st, podUpdateProject, r.t.TempDir(), quietLogger())
	sup.beforeDecision = r.sup.beforeDecision
	sup.deps = r.sup.deps
	sup.deps.Runtime, sup.deps.Conns, sup.deps.Store = swept, conns, st
	if r.wakePace != nil {
		sup.deps.WakePace = r.wakePace(r.clock)
	}
	r.t.Cleanup(sup.stop)
	s := &supervision{
		cfg: r.s.cfg, log: quietLogger(), plan: r.s.plan, runtime: swept, supervisor: sup,
		applySweepFacts: r.s.applySweepFacts,
		refreshGate:     supervise.NewRefreshGate(0),
	}
	// The second daemon binds its own reading of the round over a pod to its runtime before it
	// restores a machine, as the first did (newPodUpdateRigWith).
	rt.RoundPodEnds = s.roundPodEndsAtLaunch
	stored, err := sup.Claims(r.ctx)
	if err != nil {
		r.t.Fatalf("read the stored claims: %v", err)
	}
	if _, err := sup.restore(r.ctx, stored); err != nil {
		r.t.Fatalf("restore the stored claims: %v", err)
	}
	// A round still open at the restart was opened over drift that breaks the pod, which the pod
	// still has, as the first daemon's rig scripts it (newPodUpdateRigWith): the new runtime answers
	// it for the claim's pod and for the issue's pod read by the issue alone, until a test scripts
	// other drift over it. A round the project's controller asked for was opened over no drift.
	for _, c := range stored {
		if c.UpdateRound == "" || c.Issue != podUpdateIssue || controllerAskedRound(c.UpdateReasons) {
			continue
		}
		seeded := breaking(cmp.Or(c.UpdateReasons, podUpdateDrift))
		rt.ScriptPodDrift(c.Token, seeded...)
		rt.ScriptIssuePodDrift(podUpdateIssue, seeded...)
	}
	workers := map[claim.Role]*fake.Conn{}
	for role, token := range r.tokens {
		if _, had := r.workers[role]; !had {
			continue
		}
		conn := fake.NewConn()
		conns.Register(token, conn)
		workers[role] = conn
	}
	next := &podUpdateRig{t: r.t, ctx: r.ctx, sup: sup, rt: rt, pool: r.pool, records: r.records, clock: r.clock,
		conns: conns, workers: workers, tokens: r.tokens, st: st, logs: r.logs, log: r.log,
		listener: r.listener, asked: r.asked, second: r.second, keptSince: r.keptSince, wakePace: r.wakePace, pod: r.pod}
	next.lane = &outbox{project: podUpdateProject, notices: next.listener, supervisor: sup, log: r.log}
	next.s = s
	return next
}

// promptsOf is every prompt of one delivery the connection received.
func promptsOf(conn *fake.Conn, deliveryID string) []fake.Prompt {
	var of []fake.Prompt
	for _, prompt := range conn.Prompts() {
		if prompt.DeliveryID == deliveryID {
			of = append(of, prompt)
		}
	}
	return of
}

// A claim that retired while a round was open — or one an earlier release retired before a
// retirement cleared the round at all — holds a round naming a pod that is long gone. The sweep
// reads no round from it: the live claims' own round is the issue's, it opens, completes and
// replaces the pod, and nothing is ever written on the issue. Read against the pod the live
// claims run in, that leftover round would say "the pod is gone, work is lost" at every tick for
// the rest of the tree's life.
func TestPodUpdateIgnoresARetiredClaimsLeftoverRound(t *testing.T) {
	t.Parallel()
	rig := newPodUpdateRig(t,
		readyWorker(claim.RoleImplementer),
		podUpdateRole{role: claim.RoleTester, state: supervise.StateRetired, session: true,
			contract: api.DaemonAPIVersion(), round: supervise.PodRound(podUpdatePreviousPod), reasons: podUpdateDrift},
	)
	rig.drifts(podUpdateDrift)

	rig.tick()

	rig.awaitRound(claim.RoleImplementer, podUpdateRound)
	if messages := rig.messages(); len(messages) != 0 {
		t.Fatalf("the issue was written on %d times for a retired claim's leftover round: %q", len(messages), messages)
	}

	rig.signal(claim.RoleImplementer, "a1b2c3d")
	rig.tick()

	rig.awaitReplacement(1, "once the live worker answered")
	rig.awaitClaim(claim.RoleImplementer, "its round to end with the replacement", func(c supervise.Claim) bool {
		return c.UpdateRound == ""
	})

	// The leftover round is still on the retired claim, and every later tick reads it the same
	// way: not at all.
	for range 3 {
		rig.clock.advance(podUpdateGrace)
		rig.tick()
	}

	if messages := rig.messages(); len(messages) != 0 {
		t.Fatalf("the issue was written on %d times over four ticks: %q", len(messages), messages)
	}
	if notices := rig.notices(); len(notices) != 0 {
		t.Fatalf("the controller was told %d times about a retired claim's leftover round", len(notices))
	}
}

// An operator suspends the only worker of an open round. No claim of the issue records a pod then
// — a suspension lets the process go — and that is no evidence that the pod went: the round waits
// where it stands, the issue is told nothing, and the claim an operator holds goes on blocking the
// round until the operator acts. Reading an empty pod as "the pod went" would write a false
// data-loss message on the issue and end a round no worker had answered.
func TestPodUpdateWaitsWhileNoClaimRecordsThePod(t *testing.T) {
	t.Parallel()
	rig := newPodUpdateRig(t, readyWorker(claim.RoleImplementer))
	rig.drifts(podUpdateDrift)

	rig.tick()
	rig.awaitRound(claim.RoleImplementer, podUpdateRound)

	rig.handle(claim.RoleImplementer, supervise.RequestSuspend{
		Claim: rig.tokens[claim.RoleImplementer], By: supervise.SuspendedByOperator,
	})
	rig.awaitClaim(claim.RoleImplementer, "the operator's suspension to let its process go", func(c supervise.Claim) bool {
		return c.State == supervise.StateSuspended && c.Locator == nil
	})

	rig.tick()
	rig.clock.advance(podUpdateGrace)
	rig.tick()

	if messages := rig.messages(); len(messages) != 0 {
		t.Fatalf("the issue was written on %d times while no claim recorded a pod: %q", len(messages), messages)
	}
	if calls := rig.replacements(); len(calls) != 0 {
		t.Fatalf("ReplacePod called %d times with no pod recorded", len(calls))
	}
	if c := rig.claimOf(claim.RoleImplementer); c.UpdateRound != podUpdateRound {
		t.Fatalf("the suspended claim's round = %q, want it still open: only the operator's resume ends this wait", c.UpdateRound)
	}
}

// A claim still launching has no process to judge: the contract it records is the one its last
// process declared, and the one its launch is bringing up is this daemon's. The round waits for
// it rather than telling the operator to drain the pod, which at this release's own roll would
// fire for every issue a boot relaunched a moment before.
func TestPodUpdateDoesNotCallALaunchingClaimUnableToAnswer(t *testing.T) {
	t.Parallel()
	rig := newPodUpdateRig(t,
		readyWorker(claim.RoleImplementer),
		podUpdateRole{role: claim.RoleTester, state: supervise.StateLaunching, session: true,
			contract: supervise.PodUpdateContract - 1},
	)
	rig.drifts(podUpdateDrift)

	rig.tick()
	rig.awaitRound(claim.RoleImplementer, podUpdateRound)
	rig.tick()

	if notices := rig.notices(); len(notices) != 0 {
		t.Fatalf("the controller was told %d times about a claim that is still launching: %+v", len(notices), notices)
	}
	if messages := rig.messages(); len(messages) != 0 {
		t.Fatalf("the issue was told to drain the pod for a claim that is still launching: %q", messages)
	}
	if calls := rig.replacements(); len(calls) != 0 {
		t.Fatalf("ReplacePod called %d times while the tester had not answered", len(calls))
	}
}

// A claim the daemon suspended is not revived for the round, whatever contract it last recorded:
// the round passes it over (dispatch://INFRA-4109 R1). It runs no process and no turn in the pod,
// its role's topic has no live session to take an ask, and a wake or a resume would override the
// reason the daemon stopped it. So the claim records the round, and no row is enqueued for it,
// no mark is written on it, and nothing resumes it. The round does not wait for it either: the
// pod is replaced once the one worker the round asks has answered, long before the round's
// bound, and the claim stays suspended.
func TestPodUpdateRevivesNoSuspendedClaimForTheRound(t *testing.T) {
	t.Parallel()
	rig := newPodUpdateRig(t,
		readyWorker(claim.RoleImplementer),
		podUpdateRole{role: claim.RoleTester, state: supervise.StateSuspended, session: true,
			contract: supervise.PodUpdateContract - 1, suspendedBy: supervise.SuspendedByDaemon},
	)
	clocks := rig.replacementClocks()
	rig.drifts(podUpdateDrift)

	rig.tick()
	rig.awaitAsked(claim.RoleImplementer, podUpdateRound)
	rig.awaitRound(claim.RoleTester, podUpdateRound)
	for range 3 {
		rig.tick()
	}

	c := rig.claimOf(claim.RoleTester)
	if c.State != supervise.StateSuspended {
		t.Fatalf("the suspended claim is %s after the round's sweeps, want it still suspended", c.State)
	}
	if c.UpdateTaskedAt != nil {
		t.Fatalf("the suspended claim records an ask at %v, want none: the round passes it over", c.UpdateTaskedAt)
	}
	if calls := rig.replacements(); len(calls) != 0 {
		t.Fatalf("the pod was replaced %d times before the implementer answered", len(calls))
	}

	rig.signal(claim.RoleImplementer, "a1b2c3d")
	rig.awaitReplacement(1, "once the one worker the round asks answered")
	for _, at := range clocks() {
		if !at.Before(podUpdateBound) {
			t.Fatalf("the replacement was made at %s, want it before the bound %s: the round does not wait for the suspended claim", at, podUpdateBound)
		}
	}
	for _, ask := range rig.asks() {
		if ask.Role == claim.RoleTester {
			t.Fatalf("the round published %+v to the suspended claim's role, want nothing: the round passes it over", ask)
		}
	}
	if resumes := rig.rt.CallsOf("Resume"); len(resumes) != 0 {
		t.Fatalf("the round resumed %d processes, want none: a claim the daemon suspended is woken for nothing", len(resumes))
	}
	if c := rig.claimOf(claim.RoleTester); c.State != supervise.StateSuspended {
		t.Fatalf("the suspended claim is %s after the replacement, want it still suspended", c.State)
	}
}

// A released pod is not a pod that went with its workers' unpushed work, and the sweep never
// reads it as one. The idle release suspends every claim of the pod before it suspends the
// pod's Sandbox, and a suspension lets the claim's process go (supervise's letGo), so no claim
// of a released pod records a process in it. Both readers of PodDrift ask it only through a
// claim that records one (groupDrift, podProcess), so the branch that answers runtime.ErrPodGone
// for a Sandbox suspended without this round's own displaced-pod mark is never reached for a
// released pod: the sweep opens no round over it, writes nothing on the issue about work a pod it
// no longer has might have held, and leaves the wake to bring the pod back.
func TestPodUpdateReadsAReleasedPodAsNoPodRatherThanAPodThatWent(t *testing.T) {
	t.Parallel()
	rig := newPodUpdateRig(t,
		podUpdateRole{role: claim.RoleImplementer, state: supervise.StateSuspended, session: true,
			contract: api.DaemonAPIVersion(), suspendedBy: supervise.SuspendedByReleased},
		podUpdateRole{role: claim.RoleTester, state: supervise.StateSuspended, session: true,
			contract: api.DaemonAPIVersion(), suspendedBy: supervise.SuspendedByReleased},
	)
	rig.drifts(podUpdateDrift)

	rig.tick()

	for _, role := range []claim.Role{claim.RoleImplementer, claim.RoleTester} {
		if c := rig.claimOf(role); c.UpdateRound != "" {
			t.Errorf("%s records round %q, want no round over a pod that is already released", role, c.UpdateRound)
		}
	}
	if calls := rig.rt.CallsOf("PodDrift"); len(calls) != 0 {
		t.Errorf("the sweep asked the runtime about a released pod %d times, want none", len(calls))
	}
	if messages := rig.messages(); len(messages) != 0 {
		t.Errorf("the issue was told a released pod went with unpushed work: %q", messages)
	}
	if notices := rig.notices(); len(notices) != 0 {
		t.Errorf("the controller was told about a released pod: %+v", notices)
	}
}

// The stale-plugin lane and the round divide the claims of a pod between them, and the round
// takes every claim it covers. A claim in a round is left to it whatever contract it records:
// each is asked on its role's own topic, and the round ends at its bound whether or not the role
// answers, so neither needs a relaunch and a relaunch would cut a turn the round is waiting on.
func TestStalePluginLeavesEveryClaimInARoundToThatRound(t *testing.T) {
	t.Parallel()
	rig := newPodUpdateRig(t,
		podUpdateRole{role: claim.RoleImplementer, state: supervise.StateReady, session: true, inPod: true,
			contract: supervise.PodUpdateContract - 1, round: podUpdateRound, reasons: podUpdateDrift},
		// A claim whose recorded contract is ahead of this daemon's — its pod runs an image the
		// operator pinned ahead of the daemon — can answer, so its round carries it and the stale
		// lane leaves it alone.
		podUpdateRole{role: claim.RoleTester, state: supervise.StateReady, session: true, inPod: true,
			contract: api.DaemonAPIVersion() + 1, round: podUpdateRound, reasons: podUpdateDrift},
	)
	claims, err := rig.sup.Claims(rig.ctx)
	if err != nil {
		t.Fatalf("read the claims for the sweep: %v", err)
	}

	rig.s.refreshStalePlugins(claims, "sweep")
	for _, role := range []claim.Role{claim.RoleImplementer, claim.RoleTester} {
		m, ok := rig.sup.Machine(rig.tokens[role])
		if !ok {
			t.Fatalf("%s is not supervised", role)
		}
		m.Wait()
	}

	for _, role := range []claim.Role{claim.RoleImplementer, claim.RoleTester} {
		if c := rig.claimOf(role); c.State != supervise.StateReady {
			t.Errorf("%s is %s, want every claim of the round left to it", role, c.State)
		}
	}
	if resumes := rig.rt.CallsOf("Resume"); len(resumes) != 0 {
		t.Fatalf("the sweep started %d processes for claims a round already carries, want none", len(resumes))
	}
}

// A ReplacePod the runtime keeps refusing holds the round past its bound, which only a person can
// end: the pod is still there, and every answered worker holds its next task. The controller is
// told once, at the bound and not before it, and the error the runtime gave is the reason
// (verification's c-no-stall). The store takes the row.
func TestPodUpdateTellsTheControllerWhenTheReplacementKeepsFailing(t *testing.T) {
	t.Parallel()
	rig := newPodUpdateRig(t, readyWorker(claim.RoleImplementer))
	rig.drifts(podUpdateDrift)

	rig.tick()
	rig.awaitRound(claim.RoleImplementer, podUpdateRound)
	rig.signal(claim.RoleImplementer, "a1b2c3d")
	rig.rt.FailReplacePod(errors.New("the api server refused the suspension"))
	rig.tick()

	rig.awaitReplacement(1, "for the one attempt that failed")
	if notices := rig.notices(); len(notices) != 0 {
		t.Fatalf("at %s, before the bound %s, the controller was told %d times", rig.clock.Now(), podUpdateBound, len(notices))
	}
	if c := rig.claimOf(claim.RoleImplementer); c.UpdateRound != podUpdateRound {
		t.Fatalf("the round = %q after a failed replacement, want it still open", c.UpdateRound)
	}

	rig.clockAt(podUpdateBound)
	rig.tick()

	notices := rig.notices()
	if len(notices) != 1 {
		t.Fatalf("at the bound %s the controller was told %d times about a replacement that keeps failing, want once", rig.clock.Now(), len(notices))
	}
	if !strings.Contains(notices[0].Reason, "The pod replacement failed.") || !strings.Contains(notices[0].Reason, "the api server refused the suspension") {
		t.Errorf("the notice says %q, want the failure and the error the runtime gave", notices[0].Reason)
	}
	wantAnswered(t, notices[0], claim.RoleImplementer)
	wantNoRefusedNotice(t, rig)

	rig.tick()
	if notices := rig.notices(); len(notices) != 1 {
		t.Fatalf("after a second refusal past the bound the controller had been told %d times, want once per round", len(notices))
	}
}

// Every reason carries ", " inside it already — a moved address, a pod-shape drift, two keys of
// one pod that drifted at once — so the notice carries what the round records, whole. A list
// built by splitting that string cuts one reason into pieces that each read as a reason of
// their own.
func TestPodUpdateNoticeKeepsTheReasonsWhole(t *testing.T) {
	t.Parallel()
	rig := newPodUpdateRig(t, podUpdateRole{
		role: claim.RoleImplementer, state: supervise.StateReady, session: true, inPod: true,
		contract: api.DaemonAPIVersion(), round: podUpdateRound,
		reasons: podUpdateTwoReasons,
	})
	// A round held past its bound is what the notice is for: the runtime refuses its replacement.
	rig.rt.FailReplacePod(errors.New("the api server refused the suspension"))

	rig.clockAt(podUpdateBound)
	rig.tick()

	rows := rig.rows(record.OutboxKindControllerNotice)
	if len(rows) != 1 {
		t.Fatalf("the controller was told %d times, want once past the round's bound", len(rows))
	}
	var payload struct {
		Update struct {
			Reasons json.RawMessage `json:"reasons"`
		} `json:"update"`
	}
	if err := json.Unmarshal(rows[0].Payload, &payload); err != nil {
		t.Fatalf("decode the notice: %v", err)
	}
	if got, want := string(payload.Update.Reasons), strconv.Quote(recordedReasons(podUpdateTwoReasons)); got != want {
		t.Fatalf("the notice carries reasons %s, want the one string the round records, %s", got, want)
	}
}

// wantAnswered holds a notice's waiting list to exactly roles, each marked as having answered the
// round: a round every claim of which answered and that is still held past its bound — a push
// check that fails, a replacement the runtime refuses — says so of each claim it lists.
func wantAnswered(t *testing.T, notice record.ControllerNotice, roles ...claim.Role) {
	t.Helper()
	if notice.Update == nil || len(notice.Update.Waiting) != len(roles) {
		t.Fatalf("the notice waits on %+v, want %v", notice.Update, roles)
	}
	for i, role := range roles {
		if got := notice.Update.Waiting[i]; got.Role != role || !got.Answered {
			t.Errorf("the notice lists %+v, want the %s marked as having answered", got, role)
		}
	}
}

// The sweep decides the replacement from the claims as their machines hold them, never from the
// snapshot the orphan sweep read at the start of the tick. Each earlier issue's replacement in
// that tick can take a whole sweep interval, so after a fleet-wide roll that snapshot is minutes
// old here. A turn that starts inside that window is in the machine alone, and a sweep deciding
// from the snapshot would not see it: before the round's bound it would end that turn and delete
// the disk the turn's work is on. The answer stands through that turn (dispatch://INFRA-2981 R9),
// so the round waits for the turn to end, not for a second answer.
func TestPodUpdateReadsTheClaimsAgainBeforeItReplacesThePod(t *testing.T) {
	t.Parallel()
	rig := newPodUpdateRig(t, readyWorker(claim.RoleImplementer), readyWorker(claim.RoleTester))
	rig.drifts(podUpdateDrift)

	rig.tick()
	rig.awaitRound(claim.RoleImplementer, podUpdateRound)
	rig.awaitRound(claim.RoleTester, podUpdateRound)
	// The implementer answers from inside a turn, and that turn ends.
	token := rig.tokens[claim.RoleImplementer]
	rig.handle(claim.RoleImplementer, supervise.StreamTurnStart{Claim: token})
	rig.signal(claim.RoleImplementer, "a1b2c3d")
	rig.handle(claim.RoleImplementer, supervise.StreamTurnEnd{Claim: token})
	rig.signal(claim.RoleTester, "e4f5a6b")

	// The snapshot this tick began with: every worker has answered, and none is in a turn.
	snapshot, err := rig.sup.Claims(rig.ctx)
	if err != nil {
		t.Fatalf("read the claims for the sweep: %v", err)
	}
	for _, c := range snapshot {
		if c.UpdateRound != podUpdateRound || c.UpdateSignalledAt == nil || c.State == supervise.StateWorking {
			t.Fatalf("the snapshot holds %s as %s in round %q answered=%t; want every worker answered and idle",
				c.Role, c.State, c.UpdateRound, c.UpdateSignalledAt != nil)
		}
	}
	// Minutes later in that same tick, an Envoy notice starts a turn of the implementer's own,
	// which is in the machine alone. The answer stands through it.
	rig.handle(claim.RoleImplementer, supervise.StreamTurnStart{Claim: token})
	if c := rig.claimOf(claim.RoleImplementer); c.State != supervise.StateWorking || c.UpdateSignalledAt == nil {
		t.Fatalf("the implementer after a turn of its own = %s answered=%t, want it working with its answer standing",
			c.State, c.UpdateSignalledAt != nil)
	}

	rig.s.reconcilePodUpdates(rig.ctx, snapshot)

	if calls := rig.replacements(); len(calls) != 0 {
		t.Fatalf("ReplacePod called %d times from a snapshot the implementer's turn has outrun", len(calls))
	}
	if c := rig.claimOf(claim.RoleImplementer); c.UpdateRound != podUpdateRound {
		t.Fatalf("the implementer's round = %q, want it still open: the round waits for its turn to end", c.UpdateRound)
	}
}

// A round whose issue records no pod at all can move nowhere: no drift is read, no pod is
// replaced, and only the operator who suspended the one worker of the issue can end the wait. It
// is told once, at the round's bound like every other late round, naming the operator's
// suspension; without that, a lone operator-suspended worker's operator is never told.
func TestPodUpdateTellsTheControllerWhenNoClaimRecordsThePod(t *testing.T) {
	t.Parallel()
	rig := newPodUpdateRig(t, readyWorker(claim.RoleImplementer))
	rig.drifts(podUpdateDrift)

	rig.tick()
	rig.awaitRound(claim.RoleImplementer, podUpdateRound)
	rig.handle(claim.RoleImplementer, supervise.RequestSuspend{
		Claim: rig.tokens[claim.RoleImplementer], By: supervise.SuspendedByOperator,
	})
	rig.awaitClaim(claim.RoleImplementer, "the operator's suspension to let its process go", func(c supervise.Claim) bool {
		return c.State == supervise.StateSuspended && c.Locator == nil
	})

	rig.clockAt(podUpdateBound.Add(-time.Minute))
	rig.tick()

	if notices := rig.notices(); len(notices) != 0 {
		t.Fatalf("at %s, a minute before the bound, the controller was told %d times", rig.clock.Now(), len(notices))
	}
	if calls := rig.replacements(); len(calls) != 0 {
		t.Fatalf("ReplacePod called %d times for a round no claim records a pod of", len(calls))
	}

	rig.clockAt(podUpdateBound)
	rig.tick()

	notices := rig.notices()
	if len(notices) != 1 {
		t.Fatalf("at the bound %s the controller was told %d times about a round whose issue records no pod, want once", rig.clock.Now(), len(notices))
	}
	if notices[0].Update == nil || notices[0].Update.Round != podUpdateRound {
		t.Fatalf("the notice carries %+v, want the round it is of", notices[0].Update)
	}
	if waiting := notices[0].Update.Waiting; len(waiting) != 1 ||
		waiting[0].Role != claim.RoleImplementer || waiting[0].State != string(supervise.StateSuspended) {
		t.Fatalf("the notice waits on %+v, want the suspended implementer alone", notices[0].Update.Waiting)
	}
	if !strings.Contains(notices[0].Reason, "An operator suspended") || !strings.Contains(notices[0].Reason, string(claim.RoleImplementer)) {
		t.Errorf("the notice says %q, want it to name the operator's suspension of the implementer", notices[0].Reason)
	}
	wantNoRefusedNotice(t, rig)
	if messages := rig.messages(); len(messages) != 0 {
		t.Fatalf("the issue was written on %d times: %q. The operator reads this round through the notice", len(messages), messages)
	}

	rig.clockAt(podUpdateBound.Add(time.Hour))
	rig.tick()
	if calls := rig.replacements(); len(calls) != 0 {
		t.Fatalf("at %s ReplacePod called %d times under the operator's suspension", rig.clock.Now(), len(calls))
	}

	if notices := rig.notices(); len(notices) != 1 {
		t.Fatalf("the controller was told %d times over two bounds, want once per round", len(notices))
	}
}

// Outside a round the stale-plugin lane divides the claims below the contract by what their
// launch installs. Under Kubernetes a Claude Code role's plugin is its pod image's own
// claude-envoy: the relaunch installs nothing and keeps the pod, so the process comes back on
// the same contract, its registration is charged, and the claim walks to failed. It is left
// running, and the round over its pod is what carries it. A claim whose launch does install one
// is relaunched: that is what puts it on a plugin with the op, with its pod and its disk kept.
//
// Under tmux the same Claude Code role is exempt from nothing. No tmux launch installs a plugin
// for any backend: a pane resumes on the plugin the daemon's host holds, a Claude Code pane on
// the claude-envoy at LEGION_CLAUDE_PLUGIN_DIR, which its launch reads again. So the relaunch
// does there what it does for an Oh My Pi pane, and the lane relaunches both workers.
func TestStalePluginLeavesAClaudeWorkerAloneUnderKubernetesAndRelaunchesItUnderTmux(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		runtimeName string
		// relaunched is every role the lane started a process for, and left is the role it
		// posted nothing to, which is still running the process it had.
		relaunched []claim.Role
		left       []claim.Role
	}{
		{runtimeName: "kubernetes", relaunched: []claim.Role{claim.RoleTester}, left: []claim.Role{claim.RoleImplementer}},
		{runtimeName: "tmux", relaunched: []claim.Role{claim.RoleImplementer, claim.RoleTester}},
	} {
		t.Run(tc.runtimeName, func(t *testing.T) {
			rig := newPodUpdateRig(t,
				podUpdateRole{role: claim.RoleImplementer, state: supervise.StateReady, session: true, inPod: true,
					contract: supervise.PodUpdateContract - 1},
				podUpdateRole{role: claim.RoleTester, state: supervise.StateReady, session: true, inPod: true,
					contract: supervise.PodUpdateContract - 1},
			)
			rig.s.cfg.Runtime = config.Runtime{Name: tc.runtimeName}
			rig.s.cfg.WorkerBackends = map[claim.Role]runtime.Backend{claim.RoleImplementer: runtime.BackendClaude}
			claims, err := rig.sup.Claims(rig.ctx)
			if err != nil {
				t.Fatalf("read the claims for the sweep: %v", err)
			}

			rig.s.refreshStalePlugins(claims, "sweep")

			for _, role := range tc.relaunched {
				rig.awaitClaim(role, "the worker a relaunch can carry past the contract to be relaunched", func(c supervise.Claim) bool {
					return c.State == supervise.StateLaunching
				})
			}
			for _, role := range tc.left {
				if c := rig.claimOf(role); c.State != supervise.StateReady {
					t.Errorf("the Claude Code worker is %s, want it left running for the round over its pod", c.State)
				}
			}
			if resumes := rig.rt.CallsOf("Resume"); len(resumes) != len(tc.relaunched) {
				t.Errorf("the sweep started %d processes under %s, want %d: %v",
					len(resumes), tc.runtimeName, len(tc.relaunched), tc.relaunched)
			}
		})
	}
}

// snapshotWithout is the claims the orphan sweep puts to the round, less one role's: how a test
// holds a claim out of the group a tick carries, as a claim admitted after that read is held out
// of it. The store still has it, and everything that reads the store still sees it.
func (r *podUpdateRig) snapshotWithout(role claim.Role) []supervise.Claim {
	r.t.Helper()
	claims, err := r.sup.Claims(r.ctx)
	if err != nil {
		r.t.Fatalf("read the claims for the sweep: %v", err)
	}
	var kept []supervise.Claim
	for _, c := range claims {
		if c.Role != role {
			kept = append(kept, c)
		}
	}
	return kept
}

// notDue is every time the runtime asked the daemon whether the replacement was still due and was
// told it was not.
func (r *podUpdateRig) notDue() []fake.Call { return r.rt.CallsOf("ReplacePodNotDue") }

// The replacement's last word is taken inside ReplacePod, from the issue's claims as the store
// holds them then, and not from the group this tick carries. The group is one read of the
// claims, and a claim admitted after it — the next phase's role, launched into the very pod the
// round keeps — is in no group of this tick and in no re-read of it either: every claim the
// group holds is re-read, and a claim it never held is re-read nowhere. Deciding the replacement
// from the group alone would end that role's turn and delete the issue's disk under it.
//
// The role is started here inside the pod's launch turn, which the sweep's own read of the
// claims before the call is already behind (replacePodForRound): that read is what catches a
// claim admitted before the sweep reached this replacement, and this last word is what catches
// one admitted while the runtime waits the pod out.
func TestPodUpdateAbortsTheReplacementForAClaimTheGroupNeverHeld(t *testing.T) {
	t.Parallel()
	rig := newPodUpdateRig(t,
		readyWorker(claim.RoleImplementer),
		podUpdateRole{role: claim.RoleTester, state: supervise.StateQueued},
	)
	rig.drifts(podUpdateDrift)

	rig.tick()
	rig.awaitRound(claim.RoleImplementer, podUpdateRound)
	rig.signal(claim.RoleImplementer, "a1b2c3d")

	// The group this tick carries: the one worker the issue had when the sweep read its claims,
	// and it has answered.
	group := rig.snapshotWithout(claim.RoleTester)

	// The call below is the one sweep the test makes, over a group it built by hand, so nothing
	// may still be deciding when it reads the claims: a machine mid-decision reads as not having
	// answered (masked), and the sweep would then decide nothing at all rather than
	// refuse the replacement — under the race detector, 4 runs in 30 on the base this change sits
	// on.
	rig.settleAll()
	// The next phase's role is started into the kept pod from inside the pod's launch turn,
	// where the runtime waits: it registers there, holds a session from that moment, and has
	// answered nothing. One hold only: the sweeps after this one find the runtime as this one
	// left it.
	rig.rt.HoldReplacePod(func() {
		rig.rt.HoldReplacePod(nil)
		rig.startInPod(claim.RoleTester, podUpdatePod)
	})
	rig.s.reconcilePodUpdates(rig.ctx, group)

	if calls := rig.replacements(); len(calls) != 0 {
		t.Fatalf("the pod was replaced %d times under a role the group never held", len(calls))
	}
	if refused := rig.notDue(); len(refused) != 1 {
		t.Fatalf("the runtime was told the replacement was no longer due %d times, want once", len(refused))
	}
	if c := rig.claimOf(claim.RoleImplementer); c.UpdateRound != podUpdateRound {
		t.Fatalf("the implementer's round = %q, want it left open for the next sweep", c.UpdateRound)
	}
	if c := rig.claimOf(claim.RoleTester); c.State != supervise.StateReady || podOf(c.Locator) != podUpdatePod {
		t.Fatalf("the role started into the kept pod is %s at %+v, want it running there", c.State, c.Locator)
	}

	// The next sweep reads the claim the group never held, tasks it with the round, and replaces
	// the pod only once it has answered too.
	rig.tick()
	rig.awaitRound(claim.RoleTester, podUpdateRound)
	if calls := rig.replacements(); len(calls) != 0 {
		t.Fatalf("the pod was replaced %d times while the role of the next phase had not answered", len(calls))
	}

	rig.signal(claim.RoleTester, "e4f5a6b")
	rig.tick()

	rig.awaitReplacement(1, "once every worker of the issue answered")
}

// A turn that starts while the replacement waits is not cut before the round's bound. The
// Sandbox runtime takes the pod's launch turn before it suspends anything, and that wait is a pod
// boot long: a round every worker of which had answered when the call began is a round a worker
// can start a turn in while it runs. The runtime asks the daemon one statement before the write
// that ends every process in the pod, the daemon reads the claims again there, and the
// replacement is refused rather than made. The answer stands through that turn
// (dispatch://INFRA-2981 R9), so the pod is replaced once the turn ends, with no second answer.
func TestPodUpdateDoesNotCutATurnThatStartsWhileTheReplacementWaits(t *testing.T) {
	t.Parallel()
	rig := newPodUpdateRig(t, readyWorker(claim.RoleImplementer), readyWorker(claim.RoleTester))
	rig.drifts(podUpdateDrift)

	rig.tick()
	rig.awaitRound(claim.RoleImplementer, podUpdateRound)
	rig.awaitRound(claim.RoleTester, podUpdateRound)
	// Each worker answers, the implementer from inside a turn that then ends: a turn it starts
	// after that is one the daemon sent nothing for.
	token := rig.tokens[claim.RoleImplementer]
	rig.handle(claim.RoleImplementer, supervise.StreamTurnStart{Claim: token})
	rig.signal(claim.RoleImplementer, "a1b2c3d")
	rig.handle(claim.RoleImplementer, supervise.StreamTurnEnd{Claim: token})
	rig.signal(claim.RoleTester, "e4f5a6b")

	// The runtime holds where it waits for the pod's launch turn, and an Envoy notice starts a
	// turn of the implementer's own inside that wait. One hold only: the next call finds the pod
	// as the sweep left it.
	rig.rt.HoldReplacePod(func() {
		rig.rt.HoldReplacePod(nil)
		rig.handle(claim.RoleImplementer, supervise.StreamTurnStart{Claim: token})
	})

	rig.tick()

	if calls := rig.replacements(); len(calls) != 0 {
		t.Fatalf("the pod was replaced %d times with a turn running in it", len(calls))
	}
	if refused := rig.notDue(); len(refused) != 1 {
		t.Fatalf("the runtime was told the replacement was no longer due %d times, want once", len(refused))
	}
	cut := rig.claimOf(claim.RoleImplementer)
	if cut.State != supervise.StateWorking {
		t.Fatalf("the worker whose turn started inside the wait is %s, want it still %s: its turn was not this round's to cut",
			cut.State, supervise.StateWorking)
	}
	if cut.UpdateRound != podUpdateRound || cut.UpdateSignalledAt == nil {
		t.Fatalf("the worker after its own turn started = round %q answered=%t, want the round open and its answer standing",
			cut.UpdateRound, cut.UpdateSignalledAt != nil)
	}

	// The round carries on where it stood: the turn ends, and the answer that stood through it
	// replaces the pod at the next sweep, before the round's bound.
	rig.handle(claim.RoleImplementer, supervise.StreamTurnEnd{Claim: token})
	rig.tick()

	rig.awaitReplacement(1, "once the turn that started in the wait ended")
	if now := rig.clock.Now(); !now.Before(podUpdateBound) {
		t.Fatalf("the pod was replaced at %s, want it before the bound %s: every answer stood", now, podUpdateBound)
	}
}

// A Claude Code worker below the contract that introduced ready_for_update is never posted the
// stale-plugin relaunch, at boot or at a sweep, whether or not a round is open over it: its
// launch installs no plugin, so the relaunch would keep the pod, bring the same plugin back and
// charge the claim toward failed. Its registration is accepted for the same reason, charged
// nothing and refused nothing. What carries such a claim is the round over its pod, which asks
// it on its role's own topic like any other worker and wakes nothing for it.
func TestStalePluginLeavesAClaudeWorkerBelowTheContractToItsRound(t *testing.T) {
	t.Parallel()
	rig := newPodUpdateRig(t,
		podUpdateRole{role: claim.RoleImplementer, state: supervise.StateReady, session: true, inPod: true,
			contract: supervise.PodUpdateContract - 1},
		readyWorker(claim.RoleTester),
	)
	rig.s.cfg.WorkerBackends = map[claim.Role]runtime.Backend{claim.RoleImplementer: runtime.BackendClaude}
	claims, err := rig.sup.Claims(rig.ctx)
	if err != nil {
		t.Fatalf("read the claims for the sweep: %v", err)
	}

	// No round is open yet: this is the boot pass, and the sweep that follows it.
	rig.s.refreshStalePlugins(claims, "boot")
	rig.s.refreshStalePlugins(claims, "sweep")
	m, ok := rig.sup.Machine(rig.tokens[claim.RoleImplementer])
	if !ok {
		t.Fatal("the Claude Code worker is not supervised")
	}
	m.Wait()

	if c := rig.claimOf(claim.RoleImplementer); c.State != supervise.StateReady {
		t.Fatalf("the Claude Code worker is %s outside every round, want it left running for the round over its pod", c.State)
	}
	if resumes := rig.rt.CallsOf("Resume"); len(resumes) != 0 {
		t.Fatalf("the boot pass and the sweep started %d processes, want none: no launch of this deployment installs its plugin", len(resumes))
	}

	// Its process registers again, on the same old contract. The registration stands, and nothing
	// is charged for it: charging it is what walks the claim to failed, one relaunch at a time.
	before := rig.claimOf(claim.RoleImplementer)
	if err := m.Handle(rig.ctx, supervise.RequestRegister{
		Claim: before.Token, Generation: before.Generation, Session: before.Session, SessionFile: before.SessionFile,
		CapabilityHash: []byte(claim.RoleImplementer), PluginContract: supervise.PodUpdateContract - 1,
	}); err != nil {
		t.Fatalf("the registration of a worker no launch can take past the contract = %v, want it accepted", err)
	}
	after := rig.claimOf(claim.RoleImplementer)
	if after.State != supervise.StateReady {
		t.Fatalf("the claim after its stale registration is %s, want it left running", after.State)
	}
	if after.Budgets != (supervise.Budgets{}) || after.PluginRelaunchFor != 0 {
		t.Fatalf("the stale registration left budgets %+v and a relaunch mark for %d, want neither charged",
			after.Budgets, after.PluginRelaunchFor)
	}
	if resumes := rig.rt.CallsOf("Resume"); len(resumes) != 0 {
		t.Fatalf("the stale registration started %d processes, want none", len(resumes))
	}

	// The round over the pod is what carries such a claim: it asks it like any other worker, on
	// its role's own topic, and starts nothing for it. Nobody is told and nothing is written on
	// the issue.
	rig.drifts(podUpdateDrift)
	rig.tick()
	rig.awaitRound(claim.RoleTester, podUpdateRound)
	asked := rig.awaitAsked(claim.RoleImplementer, podUpdateRound)
	if asked.Pending != nil {
		t.Fatalf("the Claude Code worker holds %+v, want no task: the round's ask is a message on its topic", asked.Pending)
	}
	if notices := rig.notices(); len(notices) != 0 {
		t.Fatalf("the controller was told %+v about a worker the round carries by itself", notices)
	}
	if messages := rig.messages(); len(messages) != 0 {
		t.Fatalf("the issue was written %q, want no drain asked of anybody", messages)
	}
	if resumes := rig.rt.CallsOf("Resume"); len(resumes) != 0 {
		t.Fatalf("%d processes were started for a claim no launch of this deployment can take past the contract, want none",
			len(resumes))
	}
}

// A round whose claims record no pod and that every worker has answered is the ordinary end of a
// phase: each pushed, each answered, and the daemon suspended each, which let its process and its
// locator go. The issue's Sandbox still holds the round's own pod, and nothing holds it, so the
// sweep replaces it by issue and the round ends, long before its bound (dispatch://INFRA-4109 R7):
// a launch into that pod later would have its first turn cut by the round's replacement. Nobody
// is told anything. The controller has nothing to do — a notice would open a finding ask over a
// round that needs no one — and the issue is written nothing, since every member answered and the
// pod took nothing unpushed with it.
func TestPodUpdateTellsNobodyOfAPodlessRoundEveryWorkerHasAnswered(t *testing.T) {
	t.Parallel()
	rig := newPodUpdateRig(t, readyWorker(claim.RoleImplementer))
	rig.drifts(podUpdateDrift)
	rig.rt.ScriptIssuePod(podUpdateIssue, podUpdatePod)

	rig.tick()
	rig.awaitRound(claim.RoleImplementer, podUpdateRound)
	rig.signal(claim.RoleImplementer, "a1b2c3d")
	rig.handle(claim.RoleImplementer, supervise.RequestSuspend{
		Claim: rig.tokens[claim.RoleImplementer], By: supervise.SuspendedByDaemon,
	})
	rig.awaitClaim(claim.RoleImplementer, "the suspension to let its process go", func(c supervise.Claim) bool {
		return c.State == supervise.StateSuspended && c.Locator == nil
	})

	replaced := rig.awaitIssueReplacement("once every worker of the round answered and none runs in the pod")
	if replaced.Issue != podUpdateIssue || replaced.PodUID != podUpdatePod {
		t.Fatalf("the pod was replaced by issue as %+v, want issue %s and the round's pod %s", replaced, podUpdateIssue, podUpdatePod)
	}
	rig.awaitClaim(claim.RoleImplementer, "its round to end with the replacement by issue",
		func(c supervise.Claim) bool { return c.UpdateRound == "" })
	wantPodlessEnd(t, rig, false, nil, claim.RoleImplementer)

	for range 2 {
		rig.clock.advance(podUpdateGrace)
		rig.tick()
	}

	if notices := rig.notices(); len(notices) != 0 {
		t.Fatalf("the controller was told %d times about a round every worker answered: %+v", len(notices), notices)
	}
	if messages := rig.messages(); len(messages) != 0 {
		t.Fatalf("the issue was written on %d times: %q", len(messages), messages)
	}
	if calls := rig.issueReplacements(); len(calls) != 1 {
		t.Fatalf("the pod was replaced by issue %d times over the round and two bounds after it, want once", len(calls))
	}
}

// The no-pod notice lists every claim the round asks, each marked with whether it answered, and
// names the operator's suspension that holds the round. A round where one worker answered and
// another did not is held past its bound by the operator alone: the bound steps over the answer
// it lacks, and not over the person's hold. The list is the same one every late-round notice
// carries (waitingOf), so the controller reads what each role said.
func TestPodUpdatePodlessNoticeMarksWhichWorkersAnswered(t *testing.T) {
	t.Parallel()
	rig := newPodUpdateRig(t, readyWorker(claim.RoleImplementer), readyWorker(claim.RoleTester))
	rig.drifts(podUpdateDrift)

	rig.tick()
	rig.awaitRound(claim.RoleImplementer, podUpdateRound)
	rig.awaitRound(claim.RoleTester, podUpdateRound)
	rig.signal(claim.RoleImplementer, "a1b2c3d")
	for _, role := range []claim.Role{claim.RoleImplementer, claim.RoleTester} {
		rig.suspendByOperator(role)
	}

	rig.clockAt(podUpdateBound)
	rig.tick()

	notices := rig.notices()
	if len(notices) != 1 {
		t.Fatalf("at the bound %s the controller was told %d times about a podless round an operator holds, want once", rig.clock.Now(), len(notices))
	}
	wantWaiting(t, notices[0], map[claim.Role]bool{claim.RoleImplementer: true, claim.RoleTester: false})
	for _, want := range []string{"No claim of this issue records a process in a pod", "An operator suspended", string(claim.RoleTester)} {
		if !strings.Contains(notices[0].Reason, want) {
			t.Errorf("the notice says %q, want it to say %q", notices[0].Reason, want)
		}
	}
	wantNoRefusedNotice(t, rig)
}

// The sweep reads every claim of a drifted issue on every tick, and it must never wait on one.
// A claim's machine holds its own lock for the whole of a runtime call, and a Sandbox relaunch
// waits minutes for its pod, so a read that waited would stall the tick behind one relaunching
// claim: the orphan reaping, the stale-plugin posts and every later issue's round with it.
//
// What the sweep reads of such a claim is the machine's published view, and it reads it as not
// having answered whatever that view says: the decision in flight can be a turn starting that the
// view does not show yet, and counting the answer would cut that turn before the round's bound
// and delete a disk under work it can still commit. The cost is one sweep.
func TestPodUpdateReadsAClaimMidRelaunchWithoutWaitingAndCountsItUnanswered(t *testing.T) {
	t.Parallel()
	rig := newPodUpdateRig(t, readyWorker(claim.RoleImplementer), readyWorker(claim.RoleTester))
	rig.drifts(podUpdateDrift)
	rig.tick()
	rig.awaitRound(claim.RoleTester, podUpdateRound)
	rig.awaitRound(claim.RoleImplementer, podUpdateRound)
	rig.signal(claim.RoleImplementer, "a1b2c3d")
	rig.signal(claim.RoleTester, "a1b2c3d")
	// Both machines settle before the hold, so the one claim the read finds deciding is the one
	// this test holds there: a sweep's own ask send still in flight would mask another claim's
	// answer and make the assertion below a coin toss.
	rig.settleAll()

	// The tester's machine is held inside a Resume: it holds its own lock for the whole call, as
	// a relaunch into a pod being built does.
	released := make(chan struct{})
	read := make(chan []supervise.Claim, 1)
	rig.rt.HoldResume(func() {
		rig.rt.HoldResume(nil)
		_, live := rig.s.liveGroup(rig.snapshot())
		read <- live
		<-released
	})
	relaunching := rig.tokens[claim.RoleTester]
	go func() {
		m, _ := rig.sup.Machine(relaunching)
		_ = m.Handle(rig.worker(), supervise.RuntimeObservation{
			Observation: runtime.Observation{Locator: *rig.claimOf(claim.RoleTester).Locator, Kind: runtime.Gone, Detail: "the process ended"},
		})
	}()

	// The read is the answer of a call the test started: a read that waited on the decision would
	// give none, and the wait gives up by name at the test binary's deadline (testwait.Receive),
	// letting the held Resume go first.
	release := sync.OnceFunc(func() { close(released) })
	defer release()
	live := testwait.Receive(t, "the live read while a claim's machine is inside a Resume; a read that waits on the decision gives none", read)
	release()

	var answered []claim.Role
	for _, c := range live {
		if c.UpdateSignalledAt != nil {
			answered = append(answered, c.Role)
		}
	}
	if len(answered) != 1 || answered[0] != claim.RoleImplementer {
		t.Fatalf("the live read counts %v as answered, want the implementer alone: a claim whose machine is deciding has not answered", answered)
	}
}

// snapshot is the claims the sweep puts to a round, as a tick reads them.
func (r *podUpdateRig) snapshot() []supervise.Claim {
	r.t.Helper()
	claims, err := r.sup.Claims(r.ctx)
	if err != nil {
		r.t.Fatalf("read the claims for the sweep: %v", err)
	}
	var group []supervise.Claim
	for _, c := range claims {
		if c.Issue == podUpdateIssue {
			group = append(group, c)
		}
	}
	return group
}

// settleAll waits for every machine of the rig to be deciding nothing, which is what a tick
// between sweeps leaves.
func (r *podUpdateRig) settleAll() {
	r.t.Helper()
	for role, token := range r.tokens {
		m, ok := r.sup.Machine(token)
		if !ok {
			continue
		}
		m.Wait()
		testwait.Eventually(r.t, string(role)+" to be deciding nothing", func() bool { return m.Deciding() == nil })
	}
}

// holdInDecision puts role's machine in a decision and keeps it there until release is called:
// the decision is the claim's connection closing (supervise.StreamClosed), whose probe of the
// claim's process waits inside the runtime (fake's HoldProbe). The probe then finds the process
// alive, so the decision changes nothing of the claim. Until release, the machine is deciding
// (Machine.Deciding), its published view shows the claim as it was, and an event the sweep posts
// to it waits on its feed. This is the moment a loaded pod gives by chance, when a machine is
// slow to decide a post a sweep made, and a later sweep reads the claim. release lets the probe
// answer and waits for the decision to end. A test that stops before it releases is released at
// its cleanup, ahead of the supervisor's stop, which waits for the held decision.
func (r *podUpdateRig) holdInDecision(role claim.Role) (release func()) {
	r.t.Helper()
	m, ok := r.sup.Machine(r.tokens[role])
	if !ok {
		r.t.Fatalf("%s is not supervised", role)
	}
	return holdMachineInDecision(r.t, r.ctx, r.rt, m, r.tokens[role], "the "+string(role))
}

// holdInDecision is podUpdateRig.holdInDecision on the machine of issue's role.
func (r *fleetRig) holdInDecision(issue string, role claim.Role) (release func()) {
	r.t.Helper()
	return holdMachineInDecision(r.t, r.ctx, r.rt, r.machineOf(issue, role), r.token(issue, role), issue+"'s "+string(role))
}

// holdMachineInDecision is the hold of podUpdateRig.holdInDecision on m, the machine of token,
// over the fake runtime rt; who names the claim in a failure.
func holdMachineInDecision(t *testing.T, ctx context.Context, rt *fake.Runtime, m *supervise.Machine, token claim.Token, who string) (release func()) {
	t.Helper()
	inside, held := make(chan struct{}), make(chan struct{})
	rt.HoldProbe(func(loc runtime.Locator) {
		if loc.Claim != token {
			return
		}
		rt.HoldProbe(nil)
		close(inside)
		<-held
	})
	decided := make(chan error, 1)
	release = sync.OnceFunc(func() {
		close(held)
		if err := <-decided; err != nil {
			t.Errorf("%s's held decision ended with %v, want nil: the probe found the process alive", who, err)
		}
	})
	t.Cleanup(release)
	// The decision runs beside the test, so it takes a hold mark of its own
	// (store.ForConcurrentWorker): the mark is one flag per context, and a connection the decision
	// held on ctx's mark would have the pool refuse the test's own read beside it.
	go func() { decided <- m.Handle(store.ForConcurrentWorker(ctx), supervise.StreamClosed{Claim: token}) }()
	testwait.Receive(t, fmt.Sprintf("%s's probe to wait inside the runtime", who), inside)
	if m.Deciding() == nil {
		t.Fatalf("%s's machine is deciding nothing while its probe waits, want the closed connection's decision", who)
	}
	return release
}

// The report names the members of the round that lost work, and nothing else of the issue. Two
// claims of the issue are no members of it at all, and each was named before the round kept a
// record of its own.
//
// The first is the claim an earlier sweep's end has already landed on. The end is posted to each
// machine and handled there, so a machine held in a launch handles it a minute after its
// neighbour does: the sweep that runs in between reads one claim out of the round and one still
// in it, takes the round from the one still in it, and read as "has not answered this round" the
// claim that is out of it is a worker that lost its work — though it answered before the pod
// went.
//
// The second is the role the workflow first started after the pod went. It never ran in the pod
// the round was opened over, it is in no round, and it has answered nothing, which is the same
// reading again.
//
// What each really left is the round's own record: the launch, which records the pod the claim
// came up in, writes the round the claim left, and the answer that round holds for it is the one
// its own pod's process gave, if it gave one.
func TestPodUpdateNamesOnlyTheRoundsOwnMembersAsHavingLostWork(t *testing.T) {
	t.Parallel()
	rig := newPodUpdateRig(t,
		readyWorker(claim.RoleImplementer),
		readyWorker(claim.RoleTester),
		podUpdateRole{role: claim.RoleReviewer, state: supervise.StateQueued},
	)
	rig.drifts(podUpdateDrift)

	rig.tick()
	rig.awaitRound(claim.RoleImplementer, podUpdateRound)
	rig.awaitRound(claim.RoleTester, podUpdateRound)
	// The tester pushes its work and answers; the implementer never does.
	rig.signal(claim.RoleTester, "a1b2c3d")
	rig.settleAll()

	// The pod goes for a failure of its own, and the displaced path brings both workers back in
	// the pod that replaced it. Each leaves the round where that pod left it.
	for _, role := range []claim.Role{claim.RoleImplementer, claim.RoleTester} {
		rig.displacedInto(role, podUpdateReplacementPod)
	}
	if c := rig.claimOf(claim.RoleTester); c.UpdateLeftRound != podUpdateRound || c.UpdateSignalledAt == nil {
		t.Fatalf("the tester left %q with answered=%t, want the round left with its answer standing",
			c.UpdateLeftRound, c.UpdateSignalledAt != nil)
	}
	if c := rig.claimOf(claim.RoleImplementer); c.UpdateLeftRound != podUpdateRound || c.UpdateSignalledAt != nil {
		t.Fatalf("the implementer left %q with answered=%t, want the round left unanswered",
			c.UpdateLeftRound, c.UpdateSignalledAt != nil)
	}

	// An earlier sweep ended the round, and only the tester's machine has handled that end so
	// far: the implementer's is still to come.
	rig.handle(claim.RoleTester, supervise.PodUpdateEnded{Claim: rig.tokens[claim.RoleTester], Round: podUpdateRound})
	rig.awaitClaim(claim.RoleTester, "the end of its round to land", func(c supervise.Claim) bool { return c.UpdateRound == "" })
	// The workflow starts the next phase's role, which comes up in the pod that replaced the
	// round's own and has answered nothing.
	rig.startInPod(claim.RoleReviewer, podUpdateReplacementPod)
	rig.settleAll()

	rig.tick()

	messages := rig.messages()
	if len(messages) != 1 {
		t.Fatalf("the issue was written on %d times, want once for the pod that went: %q", len(messages), messages)
	}
	if !strings.Contains(messages[0], string(claim.RoleImplementer)) {
		t.Errorf("the message does not name the implementer, which had not answered when the pod went: %s", messages[0])
	}
	if strings.Contains(messages[0], string(claim.RoleTester)) {
		t.Errorf("the message names the tester, which answered before the pod went and whose round has already ended: %s", messages[0])
	}
	if strings.Contains(messages[0], string(claim.RoleReviewer)) {
		t.Errorf("the message names the reviewer, which was first started in the pod that replaced the round's own: %s", messages[0])
	}
	rig.awaitClaim(claim.RoleImplementer, "its round to end with the report",
		func(c supervise.Claim) bool { return c.UpdateRound == "" })
	if calls := rig.replacements(); len(calls) != 0 {
		t.Fatalf("ReplacePod called %d times for a pod that is already gone", len(calls))
	}
}

// A worker suspended in the middle of a turn in the pod that replaced its round's own, and then
// answering that round. The suspension lets the process go and clears the claim's locator
// (letGo), which is where the claim's part in the round used to thaw: read from the locator, the
// claim stopped counting as one that had left, and this answer was taken for the round. It names
// work the dead pod's disk held, which no process of this claim has seen, so it is refused.
func TestPodUpdateRefusesALateAnswerFromAClaimSuspendedAfterItLeftTheRound(t *testing.T) {
	t.Parallel()
	rig := newPodUpdateRig(t, readyWorker(claim.RoleImplementer))
	rig.drifts(podUpdateDrift)

	rig.tick()
	rig.awaitRound(claim.RoleImplementer, podUpdateRound)

	// The pod goes, and the implementer comes back in the pod that replaced it, having answered
	// nothing.
	rig.displacedInto(claim.RoleImplementer, podUpdateReplacementPod)
	// The worker is in a turn of its own in that new pod when its operator suspends it, so the
	// suspension waits for the turn and takes the process when the turn ends.
	token := rig.tokens[claim.RoleImplementer]
	rig.handle(claim.RoleImplementer, supervise.StreamTurnStart{Claim: token})
	held, _ := rig.sup.Machine(token)
	// A suspension asked for during a turn answers ErrSuspendHeld: it is a wait, and the end of
	// the turn is what runs it (holdSuspension).
	if err := held.Handle(rig.ctx, supervise.RequestSuspend{Claim: token, By: supervise.SuspendedByOperator}); !errors.Is(err, supervise.ErrSuspendHeld) {
		t.Fatalf("the operator's suspension during the turn returned %v, want it held for that turn", err)
	}
	rig.handle(claim.RoleImplementer, supervise.StreamTurnEnd{Claim: token})
	suspended := rig.awaitClaim(claim.RoleImplementer, "the suspension to take its process",
		func(c supervise.Claim) bool { return c.State == supervise.StateSuspended && c.Locator == nil })
	if suspended.UpdateLeftRound != podUpdateRound || suspended.UpdateSignalledAt != nil {
		t.Fatalf("the suspended claim left %q with answered=%t, want the round it left standing unanswered",
			suspended.UpdateLeftRound, suspended.UpdateSignalledAt != nil)
	}

	m, ok := rig.sup.Machine(token)
	if !ok {
		t.Fatal("the implementer is not supervised")
	}
	err := m.Handle(rig.ctx, supervise.PodUpdateSignalled{
		Claim: token, Generation: suspended.Generation, Session: suspended.Session,
		Round: podUpdateRound, Head: "e4f5a6b",
	})

	if !errors.Is(err, supervise.ErrLeftPodRound) {
		t.Fatalf("the late answer from the suspended claim returned %v, want the refusal of a claim that left the round", err)
	}
	if c := rig.claimOf(claim.RoleImplementer); c.UpdateSignalledAt != nil || c.UpdateHead != "" {
		t.Fatalf("the claim after the refused answer = answered %v head %q, want nothing of that answer recorded",
			c.UpdateSignalledAt, c.UpdateHead)
	}
}

// envoyTurn is a turn the daemon sent nothing for, started in the pod that replaced the round's
// own: an Envoy notice delivered into the relaunched session, or a person's steer. An answer
// stands for its round through such a turn, as through every turn (dispatch://INFRA-2981 R9).
func (r *podUpdateRig) envoyTurn(role claim.Role) {
	r.t.Helper()
	r.handle(role, supervise.StreamTurnStart{Claim: r.tokens[role]})
	if c := r.claimOf(role); c.State != supervise.StateWorking {
		r.t.Fatalf("the %s after a turn of its own is %s, want it %s", role, c.State, supervise.StateWorking)
	}
}

// A round over a pod its claims no longer record is decided before the round waits on a turn,
// because every such wait in the round's completion is a wait on that pod. Such a round has
// nothing in that pod to cut and nothing there to replace: the turn the sweep would wait for runs
// in the pod that replaced this one, waiting for it would hold every answered worker's next task
// behind a round that can never end, and the stalled-round notice would name a pod that is gone.
//
// So the round is decided here rather than held: the claims record the pod that replaced the
// round's own, which ends the round at that sweep before anything waits on a turn
// (reconcileIssuePodUpdate), the turn in the new pod is left running, and nobody is
// told anything, however long past the round's bound the sweep runs.
func TestPodUpdateDecidesAGonePodsRoundRatherThanWaitForATurnInThePodThatReplacedIt(t *testing.T) {
	t.Parallel()
	const held = "supervise: every worker of this update round has answered; the replacement waits for the turns still running"
	const overAGonePod = "supervise: the pod this issue's update round was opened over is gone; the round is over"
	rig := newPodUpdateRig(t, readyWorker(claim.RoleImplementer), readyWorker(claim.RoleTester))
	rig.drifts(podUpdateDrift)

	rig.tick()
	roles := []claim.Role{claim.RoleImplementer, claim.RoleTester}
	for _, role := range roles {
		rig.awaitRound(role, podUpdateRound)
		rig.signal(role, "a1b2c3d")
	}
	rig.settleAll()

	// The pod goes, and the displaced path brings both workers back in the pod that replaced
	// it; one of them is in a turn of its own there when the sweep runs.
	for _, role := range roles {
		rig.displacedInto(role, podUpdateReplacementPod)
	}
	rig.envoyTurn(claim.RoleImplementer)
	rig.settleAll()
	// Long past the bound the round's own stall is told at, so a sweep that waited for that
	// turn would tell the controller of a pod that is gone.
	rig.clock.advance(podUpdateGrace + time.Hour)

	rig.tick()

	// What the sweep itself did, read before the round's end is waited for: a sweep that waited
	// on the turn instead says so in these three, and leaves the round open behind them.
	if lines := loggedLines(t, rig.logs.String(), held); len(lines) != 0 {
		t.Errorf("the sweep waited for the turns still running %d times, and that turn is in the pod that replaced this round's own: %+v",
			len(lines), lines)
	}
	if lines := loggedLines(t, rig.logs.String(), overAGonePod); len(lines) != 1 {
		t.Errorf("the sweep ended the round over a gone pod %d times, want once: %+v", len(lines), lines)
	}
	if notices := rig.notices(); len(notices) != 0 {
		t.Errorf("the controller was told %q, over %+v: the round it names is of a pod that is gone, and nothing of that round waits on a turn",
			notices[0].Reason, notices[0].Update)
	}
	if messages := rig.messages(); len(messages) != 0 {
		t.Errorf("the issue was written %q; every worker of the round had answered before its pod went", messages)
	}
	if calls := rig.replacements(); len(calls) != 0 {
		t.Errorf("ReplacePod called %d times for a pod that is already gone", len(calls))
	}
	if c := rig.claimOf(claim.RoleImplementer); c.State != supervise.StateWorking {
		t.Errorf("the worker whose turn runs in the pod that replaced the round's own is %s, want it still %s: that turn was never this round's to wait for",
			c.State, supervise.StateWorking)
	}
	for _, role := range roles {
		rig.awaitClaim(role, "its round to end over the pod that is gone",
			func(c supervise.Claim) bool { return c.UpdateRound == "" })
	}
}

// Two rounds can stand on one group at once while a dead round's end is still on its way: the
// round over the pod that went on one claim, and the round over the pod in its place on another,
// which a sweep opened over that pod and posted to the claims it could reach. The sweep reads the
// group's round off the first claim in one (openPodRound), so where the dead round's holder sorts
// first, the dead round is the one the sweep ends, and the end is posted to that round's members
// alone (endPodUpdates). The claim in the round over the pod that is still there keeps it, with
// the ask it was given, rather than lose a round whose steps (supervise.UpdateTask) its worker
// has been given.
func TestPodUpdateEndsOnlyTheDeadRoundOfATwoRoundGroup(t *testing.T) {
	t.Parallel()
	const ended = "supervise: the pod this issue's update round was opened over is gone; the round is over"
	live := supervise.PodRound(podUpdateReplacementPod)
	rig := newPodUpdateRig(t,
		podUpdateRole{role: claim.RoleImplementer, state: supervise.StateReady, session: true, contract: api.DaemonAPIVersion(),
			pod: podUpdateReplacementPod, round: podUpdateRound, reasons: podUpdateDrift, signalled: true, left: podUpdateRound},
		podUpdateRole{role: claim.RoleTester, state: supervise.StateReady, session: true, contract: api.DaemonAPIVersion(),
			pod: podUpdateReplacementPod, round: live, reasons: podUpdateDrift},
	)
	if dead, other := rig.tokens[claim.RoleImplementer], rig.tokens[claim.RoleTester]; dead >= other {
		t.Fatalf("the dead round's holder %s sorts after %s, want it first, where the sweep reads the group's round from", dead, other)
	}
	rig.drifts(podUpdateDrift)

	rig.tick()

	rig.awaitClaim(claim.RoleImplementer, "the dead round to end on its one member",
		func(c supervise.Claim) bool { return c.UpdateRound == "" })
	rig.settleAll()
	if c := rig.claimOf(claim.RoleTester); c.UpdateRound != live || c.UpdateTaskedAt == nil || !c.UpdateTaskedAt.Equal(podUpdateStart) {
		t.Fatalf("the tester after the sweep is in round %q asked at %v, want it still in %s with the ask it had at %s",
			c.UpdateRound, c.UpdateTaskedAt, live, podUpdateStart)
	}
	stored, err := rig.sup.Claims(rig.ctx)
	if err != nil {
		t.Fatalf("read the claims the store holds: %v", err)
	}
	for _, c := range stored {
		want := map[claim.Role]string{claim.RoleImplementer: "", claim.RoleTester: live}[c.Role]
		if c.UpdateRound != want {
			t.Errorf("the store holds the %s in round %q, want %q", c.Role, c.UpdateRound, want)
		}
	}
	if lines := loggedLines(t, rig.logs.String(), ended); len(lines) != 1 || lines[0]["round"] != podUpdateRound {
		t.Errorf("the sweep logged the end of a round over a gone pod %d times, want once for %s: %+v", len(lines), podUpdateRound, lines)
	}
}

// A stale round on a claim fresh_session starts again. The controller's recovery suspends the
// claim as the operator, forgets the session it recorded and resumes it (internal/api's
// freshSession: suspendForFreshSession, forgetRecordedSession, then the resume), and none of the
// three touches the round: the new session comes up in the pod in the dead pod's place still in
// the round over the pod that went, as INFRA-1583's implementer claim read at 01:56:43Z on
// 2026-11-13, and the task its phase hands it is held behind that round. The next sweep ends the
// round, whatever session the claim runs, and the task goes.
func TestPodUpdateEndsAStaleRoundAfterAFreshSession(t *testing.T) {
	t.Parallel()
	const (
		held  = "outbox:9"
		fresh = "ses_implementer_fresh"
	)
	rig := newPodUpdateRig(t,
		podUpdateRole{role: claim.RoleImplementer, state: supervise.StateReady, session: true, contract: api.DaemonAPIVersion(),
			pod: podUpdateReplacementPod, round: podUpdateRound, reasons: podUpdateDrift, signalled: true, left: podUpdateRound},
		podUpdateRole{role: claim.RoleTester, state: supervise.StateReady, session: true, contract: api.DaemonAPIVersion(),
			pod: podUpdateReplacementPod},
	)
	rig.drifts(podUpdateDrift)
	token := rig.tokens[claim.RoleImplementer]
	recorded := rig.claimOf(claim.RoleImplementer).Session

	// The fresh session, as its route runs it: the suspension it may not hold, the forget, and
	// the operator's resume, which spawns a new agent since the claim records no session now.
	rig.handle(claim.RoleImplementer, supervise.RequestSuspend{Claim: token, Reason: "fresh session",
		By: supervise.SuspendedByOperator, NeverHold: true})
	rig.awaitClaim(claim.RoleImplementer, "the fresh session's suspension to let its process go",
		func(c supervise.Claim) bool { return c.State == supervise.StateSuspended && c.Locator == nil })
	rig.handle(claim.RoleImplementer, supervise.RequestForgetSession{Claim: token, Session: recorded, By: supervise.SuspendedByOperator})
	conn := fake.NewConn()
	rig.conns.Register(token, conn)
	rig.workers[claim.RoleImplementer] = conn
	rig.rt.ScriptSpawn(fake.SpawnResult{Locator: *podUpdateLocator(token, podUpdateIssue, podUpdateReplacementPod)})
	rig.handle(claim.RoleImplementer, supervise.RequestResume{Claim: token, By: supervise.SuspendedByOperator})
	generation := rig.claimOf(claim.RoleImplementer).Generation
	for _, ev := range []supervise.Event{
		supervise.StreamHello{Claim: token, Generation: generation},
		supervise.RequestRegister{Claim: token, Generation: generation, Session: fresh,
			SessionFile: "/sessions/implementer-fresh.jsonl", CapabilityHash: []byte(claim.RoleImplementer), PluginContract: api.DaemonAPIVersion()},
		supervise.RequestReady{Claim: token, Generation: generation, Session: fresh},
	} {
		rig.handle(claim.RoleImplementer, ev)
	}
	if c := rig.claimOf(claim.RoleImplementer); c.State != supervise.StateReady || c.Session != fresh ||
		podOf(c.Locator) != podUpdateReplacementPod || c.UpdateRound != podUpdateRound {
		t.Fatalf("the claim after its fresh session is %s in session %q at %+v in round %q, want it ready in its new session in the pod %s and still in the round %s",
			c.State, c.Session, c.Locator, c.UpdateRound, podUpdateReplacementPod, podUpdateRound)
	}
	if spawns := rig.rt.CallsOf("Spawn"); len(spawns) != 1 {
		t.Fatalf("the fresh session spawned %d agents, want the one new agent of its new session", len(spawns))
	}
	// The phase's task, which the fresh session's restart of the phase hands the worker.
	rig.handle(claim.RoleImplementer, supervise.RequestDeliver{Claim: token, ID: held,
		Task: "Carry the implementation on.", Phase: phase.Implementing, Generation: 1})
	rig.settle(claim.RoleImplementer)
	if sent := promptsOf(conn, held); len(sent) != 0 {
		t.Fatalf("the new session was sent %+v while its claim stood in the round over the pod that went, want the task held", sent)
	}

	rig.tick()

	rig.awaitClaim(claim.RoleImplementer, "the stale round to end at the sweep after the fresh session",
		func(c supervise.Claim) bool { return c.UpdateRound == "" })
	rig.settle(claim.RoleImplementer)
	if sent := promptsOf(conn, held); len(sent) == 0 {
		t.Fatalf("the new session was sent %+v once the stale round ended, want the task the round held back", conn.Prompts())
	}
}

// A round whose claims record no pod at all — every role of the issue suspended, which lets each
// process go with its locator (letGo) — is decided on the runtime's word about the issue's Sandbox
// (podlessRound). While the Sandbox holds the round's own pod and an operator's suspension holds a
// member, the round waits, as it waits for any operator's resume, and nothing replaces the pod.
// Where nothing holds that pod, the sweep replaces it by issue instead
// (TestAPodlessRoundIsReplacedByIssueOnceNothingHoldsIt). Once the Sandbox holds another pod, or
// none, the round's pod is gone, whatever the operator's hold: the round ends on every member as
// every gone pod's round does, the end names the round's own pod rather than what the Sandbox
// holds now, and the issue is told which member had not answered, since what it had not pushed
// went with that pod's disk.
func TestPodUpdateEndsAPodlessRoundWhoseOwnPodIsGone(t *testing.T) {
	t.Parallel()
	const (
		waits = "supervise: no claim of this issue records a pod; its update round waits for one to run again"
		ended = "supervise: no claim of this issue records a pod, and the issue's Sandbox no longer holds the pod its update round was opened over"
		lost  = "supervise: the pod of an open update round is gone; the roles that had not answered lost what they had not pushed"
	)
	roles := []claim.Role{claim.RoleImplementer, claim.RoleTester}
	for name, now := range map[string]string{
		"the issue's Sandbox holds another pod": podUpdateReplacementPod,
		"the issue's Sandbox holds no pod":      "",
	} {
		t.Run(name, func(t *testing.T) {
			rig := newPodUpdateRig(t,
				podUpdateRole{role: claim.RoleImplementer, state: supervise.StateSuspended, session: true, contract: api.DaemonAPIVersion(),
					round: podUpdateRound, reasons: podUpdateDrift, suspendedBy: supervise.SuspendedByOperator},
				podUpdateRole{role: claim.RoleTester, state: supervise.StateSuspended, session: true, contract: api.DaemonAPIVersion(),
					round: podUpdateRound, reasons: podUpdateDrift, signalled: true, suspendedBy: supervise.SuspendedByDaemon},
			)
			rig.drifts(podUpdateDrift)

			// The control: the issue's Sandbox still holds the round's own pod, and the operator's
			// suspension of the implementer holds it, so the round waits.
			rig.rt.ScriptIssuePod(podUpdateIssue, podUpdatePod)
			rig.tick()
			rig.settleAll()
			for _, role := range roles {
				if c := rig.claimOf(role); c.UpdateRound != podUpdateRound {
					t.Fatalf("the %s is in round %q while the issue's Sandbox holds the round's own pod, want the round waiting", role, c.UpdateRound)
				}
			}
			if calls := rig.rt.CallsOf("IssuePod"); len(calls) != 1 || calls[0].Issue != podUpdateIssue {
				t.Fatalf("the sweep asked the runtime about the issue's pod %+v, want once about %s", calls, podUpdateIssue)
			}
			if lines := loggedLines(t, rig.logs.String(), waits); len(lines) != 1 {
				t.Errorf("the sweep logged the podless round's wait %d times, want once: %+v", len(lines), lines)
			}
			if lines := loggedLines(t, rig.logs.String(), ended); len(lines) != 0 {
				t.Errorf("the sweep ended a round whose pod the issue's Sandbox still holds: %+v", lines)
			}
			if messages := rig.messages(); len(messages) != 0 {
				t.Fatalf("the issue was written %q of a pod that is still there", messages)
			}
			if asked := rig.byIssueAsks(); len(asked) != 0 {
				t.Fatalf("the runtime was asked to replace the pod by issue %+v under an operator's suspension, want nothing", asked)
			}

			// The round's own pod goes.
			rig.rt.ScriptIssuePod(podUpdateIssue, now)
			rig.tick()

			for _, role := range roles {
				rig.awaitClaim(role, "its round to end with its pod gone",
					func(c supervise.Claim) bool { return c.UpdateRound == "" })
			}
			if lines := loggedLines(t, rig.logs.String(), ended); len(lines) != 1 || lines[0]["sandboxPod"] != now {
				t.Errorf("the sweep logged the podless round's reading %d times, want once naming the pod %q the Sandbox holds: %+v",
					len(lines), now, lines)
			}
			if lines := loggedLines(t, rig.logs.String(), lost); len(lines) != 1 || lines[0]["pod"] != podUpdatePod {
				t.Errorf("the sweep logged the end of the podless round %d times, want once naming the round's own pod %s: %+v",
					len(lines), podUpdatePod, lines)
			}
			messages := rig.messages()
			if len(messages) != 1 {
				t.Fatalf("the issue was written on %d times, want once for the pod that went: %q", len(messages), messages)
			}
			if !strings.Contains(messages[0], string(claim.RoleImplementer)) || strings.Contains(messages[0], string(claim.RoleTester)) {
				t.Errorf("the message does not name the implementer alone, the one member that had not answered: %s", messages[0])
			}
			if calls := rig.replacements(); len(calls) != 0 {
				t.Errorf("ReplacePod called %d times for a pod that is already gone", len(calls))
			}
		})
	}
}

// The control of the rounds above: a round over the pod its claims still record is carried on,
// drift or no drift, until it replaces that pod, once the daemon's first reading since its boot
// found drift that breaks the pod (a round found over drift that only drains at that reading ends:
// TestARoundOpenAtBootOverDrainingDriftEnds). A worker of it has not answered, so nothing is
// replaced, nothing ends, nothing is written on the issue, and nothing asks the runtime about the
// issue's Sandbox, which only a round no claim records a pod for asks.
func TestPodUpdateKeepsARoundOverTheRecordedPod(t *testing.T) {
	t.Parallel()
	roles := []claim.Role{claim.RoleImplementer, claim.RoleTester}
	for name, drift := range map[string][]string{
		"the pod drifts":                   {podUpdateDrift},
		"the pod has drifted from nothing": nil,
	} {
		t.Run(name, func(t *testing.T) {
			rig := newPodUpdateRig(t,
				podUpdateRole{role: claim.RoleImplementer, state: supervise.StateReady, session: true, inPod: true,
					contract: api.DaemonAPIVersion(), round: podUpdateRound, reasons: podUpdateDrift, signalled: true},
				podUpdateRole{role: claim.RoleTester, state: supervise.StateReady, session: true, inPod: true,
					contract: api.DaemonAPIVersion(), round: podUpdateRound, reasons: podUpdateDrift},
			)
			// The boot's first reading finds the drift the round was opened over.
			rig.tick()
			rig.settleAll()
			rig.drifts(drift...)

			for range 3 {
				rig.tick()
				rig.settleAll()
			}

			for _, role := range roles {
				if c := rig.claimOf(role); c.UpdateRound != podUpdateRound {
					t.Errorf("the %s is in round %q, want the round over the pod its claims record still open", role, c.UpdateRound)
				}
			}
			if c := rig.claimOf(claim.RoleImplementer); c.UpdateSignalledAt == nil {
				t.Errorf("the implementer's answer is gone, want it standing in the open round")
			}
			for _, line := range []string{
				"supervise: the pod this issue's update round was opened over is gone; the round is over",
				"supervise: the pod of this issue's update round is not there",
			} {
				if lines := loggedLines(t, rig.logs.String(), line); len(lines) != 0 {
					t.Errorf("the sweep logged %q for a round over the pod its claims record: %+v", line, lines)
				}
			}
			if messages := rig.messages(); len(messages) != 0 {
				t.Errorf("the issue was written %q of a pod that is still there", messages)
			}
			if calls := rig.replacements(); len(calls) != 0 {
				t.Errorf("ReplacePod called %d times while the tester had not answered", len(calls))
			}
			if calls := rig.rt.CallsOf("IssuePod"); len(calls) != 0 {
				t.Errorf("the sweep asked the runtime about the issue's Sandbox %+v, want nothing of a round whose claims record its pod", calls)
			}
		})
	}
}

// Every worker answered, the pod went, and one of them takes a turn of its own in the pod that
// replaced it. The issue is told nothing: what the round's pod took with it is read from the
// round's own record of each member (UpdateLeftRound, and the answer that stands for the round),
// and that member had answered when it left.
func TestPodUpdateTellsTheIssueNothingWhenAnAnsweredWorkerTakesATurnInTheNewPod(t *testing.T) {
	t.Parallel()
	rig := newPodUpdateRig(t, readyWorker(claim.RoleImplementer), readyWorker(claim.RoleTester))
	rig.drifts(podUpdateDrift)

	rig.tick()
	roles := []claim.Role{claim.RoleImplementer, claim.RoleTester}
	for _, role := range roles {
		rig.awaitRound(role, podUpdateRound)
		rig.signal(role, "a1b2c3d")
	}
	rig.settleAll()

	for _, role := range roles {
		rig.displacedInto(role, podUpdateReplacementPod)
	}
	// An Envoy notice starts a turn of the implementer's own in the new pod, and that turn ends.
	token := rig.tokens[claim.RoleImplementer]
	rig.envoyTurn(claim.RoleImplementer)
	rig.handle(claim.RoleImplementer, supervise.StreamTurnEnd{Claim: token})
	rig.settleAll()
	if c := rig.claimOf(claim.RoleImplementer); c.UpdateSignalledAt == nil || c.UpdateLeftRound != podUpdateRound {
		t.Fatalf("the relaunched worker after a turn of its own = answered=%t, left %q; want its answer to the dead pod's round standing",
			c.UpdateSignalledAt != nil, c.UpdateLeftRound)
	}

	rig.tick()

	if messages := rig.messages(); len(messages) != 0 {
		t.Fatalf("the issue was written %q; every worker of the round had answered before its pod went", messages)
	}
	if notices := rig.notices(); len(notices) != 0 {
		t.Errorf("the controller was told %+v of a round that ended with nothing lost", notices)
	}
	if calls := rig.replacements(); len(calls) != 0 {
		t.Errorf("ReplacePod called %d times for a pod that is already gone", len(calls))
	}
	for _, role := range roles {
		rig.awaitClaim(role, "its round to end over the pod that is gone",
			func(c supervise.Claim) bool { return c.UpdateRound == "" })
	}
}

// The same report, where the pod went by this round's own replacement rather than by a failure
// of its own: ReplacePod suspended the Sandbox, which displaces the pod, and then ran out of the
// time the sweep bounds it to while it waited for that pod to go. The daemon is told a failure,
// the round stays open, and the pod goes all the same — the suspension had landed — which brings
// every worker back in the pod built in its place.
//
// The round ends at the sweep that reads them there, the pod it could replace is gone, and the
// issue is told nothing: each worker had answered when it left the round.
func TestPodUpdateTellsTheIssueNothingWhenTheReplacementTimesOutAfterItsSuspensionLanded(t *testing.T) {
	t.Parallel()
	rig := newPodUpdateRig(t, readyWorker(claim.RoleImplementer), readyWorker(claim.RoleTester))
	rig.drifts(podUpdateDrift)

	rig.tick()
	roles := []claim.Role{claim.RoleImplementer, claim.RoleTester}
	for _, role := range roles {
		rig.awaitRound(role, podUpdateRound)
		rig.signal(role, "a1b2c3d")
	}
	rig.rt.FailReplacePod(fmt.Errorf("wait for the pod of the suspended sandbox to go: %w", context.DeadlineExceeded))

	rig.awaitReplacement(1, "once every worker answered")

	for _, role := range roles {
		if c := rig.claimOf(role); c.UpdateRound != podUpdateRound || c.UpdateSignalledAt == nil {
			t.Fatalf("the %s after the replacement failed = round %q answered=%t, want the round open with its answer standing",
				role, c.UpdateRound, c.UpdateSignalledAt != nil)
		}
		rig.displacedInto(role, podUpdateReplacementPod)
	}
	token := rig.tokens[claim.RoleTester]
	rig.envoyTurn(claim.RoleTester)
	rig.handle(claim.RoleTester, supervise.StreamTurnEnd{Claim: token})
	rig.settleAll()

	rig.tick()

	if messages := rig.messages(); len(messages) != 0 {
		t.Fatalf("the issue was written %q; every worker of the round had answered before the replacement took its pod", messages)
	}
	if notices := rig.notices(); len(notices) != 0 {
		t.Errorf("the controller was told %+v of a round whose pod the replacement took", notices)
	}
	if calls := rig.replacements(); len(calls) != 1 {
		t.Errorf("the pod was replaced %d times, want the one call that timed out: the pod it names is gone", len(calls))
	}
	for _, role := range roles {
		rig.awaitClaim(role, "its round to end over the pod the replacement took",
			func(c supervise.Claim) bool { return c.UpdateRound == "" })
	}
}

// One worker had not answered when the pod went, and it answers from the process the daemon
// started in the pod that replaced it. The issue is told once that this worker lost work: the
// report is the round's own record of what each member left with, and this member left having
// answered nothing.
//
// The late answer changes none of it. It names work the dead pod's disk held, which no process
// of this claim has seen, so it is refused (ErrLeftPodRound) and nothing of it is recorded; and
// the round ends with the report, so no later sweep writes the message again.
func TestPodUpdateTellsTheIssueOnceOfAWorkerThatAnswersOnlyInTheNewPod(t *testing.T) {
	t.Parallel()
	rig := newPodUpdateRig(t, readyWorker(claim.RoleImplementer), readyWorker(claim.RoleTester))
	rig.drifts(podUpdateDrift)

	rig.tick()
	roles := []claim.Role{claim.RoleImplementer, claim.RoleTester}
	for _, role := range roles {
		rig.awaitRound(role, podUpdateRound)
	}
	// The tester pushes its work and answers; the implementer never does.
	rig.signal(claim.RoleTester, "a1b2c3d")
	rig.settleAll()

	for _, role := range roles {
		rig.displacedInto(role, podUpdateReplacementPod)
	}
	back := rig.claimOf(claim.RoleImplementer)
	m, ok := rig.sup.Machine(back.Token)
	if !ok {
		t.Fatal("the implementer is not supervised")
	}
	err := m.Handle(rig.ctx, supervise.PodUpdateSignalled{
		Claim: back.Token, Generation: back.Generation, Session: back.Session, Round: podUpdateRound, Head: "e4f5a6b",
	})
	if !errors.Is(err, supervise.ErrLeftPodRound) {
		t.Fatalf("the answer from the pod that replaced the round's own returned %v, want the refusal of a claim that left the round", err)
	}
	if c := rig.claimOf(claim.RoleImplementer); c.UpdateSignalledAt != nil || c.UpdateHead != "" {
		t.Fatalf("the claim after the refused answer = answered %v head %q, want nothing of that answer recorded",
			c.UpdateSignalledAt, c.UpdateHead)
	}
	rig.settleAll()

	rig.tick()

	messages := rig.messages()
	if len(messages) != 1 {
		t.Fatalf("the issue was written on %d times, want once for the pod that went: %q", len(messages), messages)
	}
	if !strings.Contains(messages[0], string(claim.RoleImplementer)) {
		t.Errorf("the message does not name the implementer, which had answered nothing when the pod went: %s", messages[0])
	}
	if strings.Contains(messages[0], string(claim.RoleTester)) {
		t.Errorf("the message names the tester, which answered before the pod went: %s", messages[0])
	}
	if calls := rig.replacements(); len(calls) != 0 {
		t.Errorf("ReplacePod called %d times for a pod that is already gone", len(calls))
	}
	for _, role := range roles {
		rig.awaitClaim(role, "its round to end with the report",
			func(c supervise.Claim) bool { return c.UpdateRound == "" })
	}

	// The sweep that follows the round's end finds no round of this pod at all, and writes
	// nothing more: the issue is told once.
	rig.tick()

	if after := rig.messages(); len(after) != 1 {
		t.Fatalf("the issue was written on %d times over two sweeps, want the one report the round's end decided: %q", len(after), after)
	}
}
