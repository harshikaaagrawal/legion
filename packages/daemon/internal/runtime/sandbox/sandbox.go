// Package sandbox runs each issue in one Agent Sandbox (agents.x-k8s.io/v1beta1 Sandbox,
// kubernetes-sigs/agent-sandbox v1.0.3). Its pod's one container, `roles`, runs one launcher that
// serves every role of the issue (Legion's six workflow roles, then each role the deployment
// defines), each role's generation in namespaces of its own (`legion launcher
// role-init`), and the roles share the issue's workspace and network. The project controller
// (`controller: daemon`) runs in a Sandbox of its own whose pod has the controller's launcher
// alone. The two are the runtime's two kinds of pod (podKind): one supervision path runs both, and
// each kind builds the facets of its pod the other does not.
//
// Process Suspend leaves the shared Sandbox running, and so does Release of a claim on an issue.
// The durable issue close first stops every stored role, then sets its Sandbox Suspended, waits
// for the pod to disappear, and deletes the Sandbox with the role Secrets it owns (SuspendIssue):
// the issue's disk was its pod's own generic ephemeral volume and went with the pod, and no
// session was ever on it, so the close leaves the issue nothing and its next launch makes
// Sandbox, pod and disk afresh. Re-admission finds no Sandbox and creates one, while an
// individual role's recovery in a healthy pod does not replace that pod. The controller's Sandbox
// is the controller's claim's, and goes with its Release or, once the claim is retired, with the
// orphan sweep.
//
// The Sandbox structs are Legion's own (types.go): importing sigs.k8s.io/agent-sandbox would move
// grpc, otel, and controller-runtime for every module under go.work.
package sandbox

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"math"
	"net"
	"net/netip"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	k8sruntime "k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/validation"
	"k8s.io/apimachinery/pkg/watch"
	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/cache"

	"github.com/sjawhar/legion/daemon/internal/appauth"
	"github.com/sjawhar/legion/daemon/internal/claim"
	"github.com/sjawhar/legion/daemon/internal/clock"
	"github.com/sjawhar/legion/daemon/internal/ghrepo"
	"github.com/sjawhar/legion/daemon/internal/leakguard"
	"github.com/sjawhar/legion/daemon/internal/ompsessions"
	"github.com/sjawhar/legion/daemon/internal/runtime"
	"github.com/sjawhar/legion/daemon/internal/shimwire"
	"github.com/sjawhar/legion/daemon/internal/supervise"
	"github.com/sjawhar/legion/daemon/internal/workspace"
)

var _ runtime.Runtime = (*Runtime)(nil)

// apiTimeout bounds one call the runtime makes: each request of its requests' Kubernetes client,
// from the moment the client's rate limiter lets it go (requestConfig), and any call its clients do
// not bound whole (call).
const apiTimeout = 30 * time.Second

// recheckInterval is how often a wait re-reads what it waits on even when no informer event
// arrived, since a wait's condition can include an API read that no event announces.
const recheckInterval = 500 * time.Millisecond

// Runtime is the Agent Sandbox runtime. Build one with New.
type Runtime struct {
	namespace, project, image, storageClass string
	// probeRun tells this runtime's image probe Sandbox from every other creator's (probeName): ""
	// for the daemon's runtime, whose probe is one per project and image, and a suffix drawn for
	// each run by a Prober (newProber), so a probe-boot and a booting daemon never take each other's
	// probe for a leftover of their own.
	probeRun                       string
	volumeSize                     resource.Quantity
	scheduling                     Scheduling
	sandboxConfig                  SandboxConfig
	resources                      PodResources
	streamURL, daemonURL, envoyURL string
	dispatchURL                    string
	dispatch                       DispatchCredential
	listenerBroker                 bool
	natsURLs                       []string
	tools                          Tools
	pod                            Pod
	// issueRoles are the runtime's issue roles: Legion's six (claim.Roles), then each role the
	// deployment defines, sorted by name (issueRolesOf over Options.DeploymentApps).
	// deploymentApps is that map, the App each role of the deployment acts as. Both are set once
	// in configureProber and only read after, and no package variable holds either: two runtimes
	// of one process keep their own.
	issueRoles      []claim.Role
	deploymentApps  appauth.DeploymentApps
	roleConfigFiles map[claim.Role][]string
	// experimentVariants are every arm of every experiment the project declares
	// (Options.ExperimentVariants), and variantFiles their overlay files as one list, in that
	// same order: the union every reader that holds a pod or the deployment and no tree takes,
	// since any unit may be drawn into any arm — the pod's overlay drift (movedRoleOverlays), the
	// arms' files a pod's settings overlays record holds (settingsOverlaysRecord), and the image
	// probe, which reads one value per role per arm (probeManifest).
	experimentVariants      []runtime.Variant
	variantFiles            []string
	providerKeys            map[string]string
	providersSecrets        []string
	natsUser                string
	sessionStore            ompsessions.Store
	agentSecrets            *AgentSecrets
	controllerSlackChannels []string
	agent                   []string
	setup                   []string
	testPostgres            bool
	bootTimeout             time.Duration
	registrationIntervals   int
	busyBackoff             time.Duration
	provisionBound          time.Duration
	launchBound             time.Duration
	terminationGrace        time.Duration
	probeInterval           time.Duration
	slowCommandTimeout      time.Duration
	tokens                  ProvisionTokens
	newGitHubBundles        func() *appauth.Bundles
	controllerCredential    runtime.ControllerCredential
	gitHubDirs              func(repo ghrepo.Repository, roles []appauth.AppRole) []string
	store                   Store
	conns                   runtime.Conns
	launchers               *launchers
	launcherAuth            launcherCredentials
	now                     func() time.Time
	log                     *slog.Logger
	// launchedMu guards slotFences and the state of each entry.
	launchedMu sync.Mutex
	slotFences map[slotKey]*slotFence
	// testPostgresDisk is Options.TestPostgresDisk: the size of the disk of its own an issue pod
	// that serves the test database keeps the cluster on, nil while the cluster stays in the
	// testpg emptyDir.
	testPostgresDisk *resource.Quantity
	// controllerWatchedWorkflows is Options.ControllerWatchedWorkflows as the controller's address
	// record holds it (watchedWorkflowsValue), computed once; no variable carries it.
	controllerWatchedWorkflows string
	// keptVolumeBound is how long a launch gives a pod with a kept volume to start where the boot
	// timeout is shorter (startBound): keptVolumeAttachWait, which a test sets short.
	keptVolumeBound time.Duration
	// clock is what the runtime's polled waits run on: each await's budget and recheck (every wait
	// of the probe, a role launcher's, a pod's end, a new pod's, a Sandbox's deletion and a
	// repository cache's Service), the deadlines awaitRoleLauncher, ensureSandbox and
	// ensureCacheSandbox measure against, and the deadline relaunch gives a role's start after its
	// launcher's wait. clock.Real outside the tests; a test that asserts which of those deadlines a
	// launch meets sets a clocktest.Fake here before it starts the launch. The launch try's own
	// bound (launchBound), resend's backoff, awaitSandboxDeleted and stopIssuedChild's wait for a
	// stop stay on the wall clock, and now (Options.Now) is a time source of its own: the present
	// the runtime reads a pod's or a Sandbox's age against.
	clock clock.Clock
	// helloBindBound is how long a binding of a pod's launchers at a hello may hold the pod's
	// launch turn (bindCurrentPod): apiTimeout, the longest a hello waits for it, which a test sets
	// short.
	helloBindBound time.Duration
	// gitHubRefresh is how often the gh refresher start runs ticks: Options.GitHubRefreshInterval,
	// or gitHubRefreshInterval where that is zero.
	gitHubRefresh time.Duration
	// memoryGuard is Options.MemoryGuard: the memory guard settings an issue pod's launcher whose
	// hello says that its guard acts again after a give-up is handed on the answer to each hello
	// (LauncherResolver), nil for a deployment that turned the issue pods' guard off.
	memoryGuard *shimwire.LauncherMemoryGuard
	// earlierMemoryGuard is what an issue pod's launcher whose hello does not say so is handed,
	// which configureProber builds from memoryGuard: nil where memoryGuard is, memoryGuard itself
	// where the deployment sets the issue pods' act share (Options.IssuePodsActPercentSet), and
	// else memoryGuard at shimwire.MemoryGuardIssueEarlierActDefault.
	earlierMemoryGuard *shimwire.LauncherMemoryGuard
	// controllerMemoryGuard is Options.ControllerMemoryGuard: the memory guard settings the
	// launcher of the controller's pod is handed on the answer to each hello (LauncherResolver),
	// nil for a deployment that turned that pod's guard off.
	controllerMemoryGuard *shimwire.LauncherMemoryGuard
	// leakCheck is Options.LeakCheckSetting: the deployment's shared public leak check, whose
	// install and checker every role is told where it is configured (mainEnvironment).
	leakCheck leakguard.Setting
	// gitHubSessionRESTBudget is Options.GitHubSessionRESTBudget, rendered by mainEnvironment.
	gitHubSessionRESTBudget int
	// contracts is Options.Contracts: the contract each pod this runtime makes records, and the
	// floor and first floor a pod's record is read against (floorDrift).
	contracts Contracts
	// volumeTrim is Options.VolumeTrim: the cache trimmer settings an issue pod's launcher is
	// handed on the answer to its hello (LauncherResolver), nil for a deployment that runs none.
	volumeTrim *shimwire.LauncherVolumeTrim
	// roundPodEnds is Options.RoundPodEnds: the daemon's reading of whether the update round over
	// a live pod a launch would keep has ended (relaunch), nil for a runtime that keeps every such
	// pod.
	roundPodEnds runtime.RoundPodEnds
	// launchTakes is Options.LaunchTakes: the daemon's record of what a launch's own replacement
	// of an issue pod is about to take (relaunch), nil for a runtime that records nothing.
	launchTakes runtime.LaunchTakes
	// launchTook is Options.LaunchTook: the daemon's word of a launch's own replacement of an
	// issue pod, with what the read of its workspace found (relaunch, R7 of
	// #5285), nil for a runtime that tells nobody.
	launchTook runtime.LaunchTook
	// podShapes is the configuration each kind of pod is built from now in each sandbox it can
	// run in (podShape), by kind and sandbox (podShapeKey), encoded once here (podShapes). Every
	// input of a shape — the image, the kind's reservation, the operator's volumes and mounts, the
	// disk and the microvm block — is set at construction and never written again, so the pod
	// template that records a shape (podTemplate) and the sweep that compares a stored one against
	// it (PodDrift, once per claim of the deployment per tick) read a string rather than
	// marshalling that configuration again.
	podShapes map[podShapeKey]string
	// cacheConfig is how each repository's cache is made, cacheRepositories the repositories the
	// caches follow, those of the project's live issue records and of the launches since the
	// daemon last read them (Options.RepositoryCache, Options.CacheRepositories), and cacheDial
	// opens every connection the health read makes (net.Dialer's own; a test routes the Service's
	// name itself).
	cacheConfig       RepositoryCache
	cacheRepositories func() []ghrepo.Repository
	cacheDial         func(ctx context.Context, network, address string) (net.Conn, error)

	// lifetime is the informers' context; a read no single caller waits for
	// (readLauncherCredential) ends with it.
	lifetime  context.Context
	dyn       dynamic.Interface
	kube      kubernetes.Interface
	sandboxes cache.SharedIndexInformer
	pods      cache.SharedIndexInformer
	// services is every Service of the namespace, whatever its labels: the Agent Sandbox controller
	// labels a cache's Service with no project, and one it did not make carries what its maker gave
	// it (cacheServiceRefusal).
	services cache.SharedIndexInformer
	// sandboxFeed, podFeed and serviceFeed are whether each informer's latest list or watch request
	// succeeded.
	sandboxFeed, podFeed, serviceFeed feed

	mu sync.Mutex
	// changed is closed and replaced on every informer event, waking every wait.
	changed chan struct{}
	// watch is every claim's recorded incarnation (the watch of the interfaces block): filled by
	// Spawn's and Resume's results and by ReconcileOrphans' located claims; an entry leaves on
	// Suspend, on Release, and once a Gone or NotRecordedProcess for it is delivered.
	watch map[claim.Token]runtime.Locator
	// observer is the running Observe, nil when none runs.
	observer *observer
	// sessions is, by claim, the session the latest launch of it the runtime chose the session for
	// (a Claude Code launch, or an Oh My Pi launch that trades) started or resumed under and the
	// incarnation it started as (LaunchSession), kept only when agentSecrets names
	// an exchange audience (nameSession): written once that launch's start is sent, and dropped
	// with the watch's record when the process is let go or the claim's next launch begins
	// (forget, forgetIf). Memory only; a restarted daemon answers none.
	sessions map[claim.Token]launchedSession
	// dispatchTokenClaims is, by claim, the incarnation of its live generation whose start carried
	// DISPATCH_TOKEN in its Files (DispatchTokens' LiveLaunches): set when a launch's start is sent,
	// from that launch's own decision (launchedDispatchToken), and at each observation of a live
	// generation from the address record its start wrote (observeDispatchToken), so a restarted
	// daemon counts the generations an earlier one started; dropped with the watch's record when
	// the process is let go or the claim's next launch begins (forget, forgetIf). Kept under
	// dispatch_token_broker alone (keepDispatchToken), the one setting it is read under.
	dispatchTokenClaims map[claim.Token]string
	// transitionLaunches counts the launches since this runtime was built whose start carried the
	// transition token, and lastTransitionLaunch is when the latest was sent, zero before the first
	// (launchedDispatchToken). Memory only: they count this daemon's own boot.
	transitionLaunches   int
	lastTransitionLaunch time.Time
	// podTurns serializes the relaunches, issue suspension, release and orphan deletion of one pod,
	// keyed by its Sandbox's name (lockPod). Nothing serializes the pods of one tree against each
	// other: each issue's pod provisions its own clone on its own volume.
	podTurns map[string]chan struct{}
	// stranded is, by Sandbox name, the pod an issue Sandbox this runtime is replacing named as the
	// live pod a relaunch replaced (displacedAnnotation), held while no Sandbox of the name may exist
	// to carry that name: put just before replaceSupersededSandbox sends the delete that takes the
	// carrier away, dropped by the Create that puts one back carrying it (createSandbox). It is the
	// annotation's stand-in for the gap the delete opens and nothing more: evaluate reads it only once
	// the API server has confirmed the name holds no Sandbox, so whenever an object exists the
	// annotation on it, the durable record, is what answers, as it is the only one a restarted daemon
	// has. It names a pod by uid, which no other pod ever holds, and every process of that pod ended
	// with the suspension that named it, so it can only ever call displaced a process that was; kept
	// past the Create, it would set that name on whatever Sandbox the issue is next created as.
	// Its writes run under the pod's launch turn, every read and write under mu.
	stranded map[string]string
	// strandedGen counts the writes to stranded: strand and unstrand each bump it under mu, and it is
	// never reset for the runtime's life. evaluate takes it with the record before the read that
	// confirms a Sandbox is absent and again after, so a record written or dropped while that read
	// was out — a whole foreground delete may land inside one slow GET — is seen to have moved
	// rather than read as settled. One counter serves every name, since a per-name one deleted with
	// its record would read the same before a strand and after its unstrand; a write for another
	// issue's name costs a read of this one an Uncertain, answered again a tick later.
	strandedGen uint64
	// intendedEnds is, by pod uid, the act of the daemon's own that is about to end that pod
	// (meanToEndPod), written before the Sandbox patch or delete that carries it out. endReadings
	// is, by pod uid, what the daemon read about the cause of a pod's end (captureEndReading),
	// captured where the informer delivers that end because neither fact it rests on can be read
	// once the end is final. The first is consumed by the second (takeIntendedEnd) and expires
	// endReadingRecordLife after the act it was written for, so it answers for no later end of a
	// pod that kept running. The second stands while its pod is in the pods informer's store and
	// for endReadingRecordLife after the pod leaves it, since a node's failure can hold a pod there
	// under its deletion timestamp for longer than that before any claim of it is judged for its
	// end. Both are pruned wherever either is written (pruneEndReadings), so neither grows without
	// bound, and neither answers for an end it is not of. Every read and write of both runs under
	// mu.
	intendedEnds map[string]intendedEnd
	endReadings  map[string]endReading
	// taken is, by Sandbox name, what one of this runtime's own writes took from a Sandbox before
	// the informer's store shows it (sandboxTaken): a delete (deleteSandbox, deleteFenced), or a
	// release's record that it deleted the Secrets of a Sandbox it kept (secretsReleasedAnnotation,
	// endIssuePod). Each is written once the API has answered the write, while the store still
	// holds that object as it was before it, and dropped at the first informer event that finds the
	// store holding the write's outcome or no object of that uid (notify), or by a launch that
	// takes the release's record off again (forgetTaken). The API answers a write before the watch
	// carries it to the store, so for a moment the store holds the Sandbox as it was; IssueSandbox
	// reads this to answer such a Sandbox absent in that gap, so the release of a pod no claim owns
	// does not release the same pod a second time (INFRA-3149). It names an object by uid, so a
	// Sandbox made again under the same name answers present. Every read and write under mu.
	taken map[string]sandboxTaken
	// occupiedCaches are the cache names RepositoryCache found held by another repository's cache and
	// has logged, so each is logged once.
	occupiedCaches map[string]bool
	// cacheHealth is each Ready cache's last health read (readCacheHealth), by its Sandbox's name.
	cacheHealth map[string]cacheHealthRead
	// cacheBearers is each cache's bearer token as its Secret last held it (writeCacheSecret), by its
	// Sandbox's name: what the health read presents, and what an issue pod's Secret is given.
	cacheBearers map[string]string
}

// New builds the runtime from opts, starts its Sandbox and pod informers for ctx's lifetime, and
// returns once both stores have synced. A list or watch that fails before then is a refusal
// naming the failure: a runtime that cannot see its Sandboxes can verify nothing.
func New(ctx context.Context, rc *rest.Config, opts Options) (*Runtime, error) {
	r, err := configure(opts)
	if err != nil {
		return nil, err
	}
	c, err := clients(rc)
	if err != nil {
		return nil, err
	}
	if err := r.start(ctx, c); err != nil {
		return nil, err
	}
	return r, nil
}

// configure checks opts and fills their defaults, touching no cluster: everything the runtime reads
// for any work (configureProber), then supervision's own requirements (checkSupervision).
func configure(opts Options) (*Runtime, error) {
	r, err := configureProber(opts)
	if err != nil {
		return nil, err
	}
	if err := checkSupervision(opts); err != nil {
		return nil, err
	}
	return r, nil
}

// checkSupervision refuses opts that lack what only supervision reads — launching, relaunching,
// adopting and sweeping a claim's pod, and making, refreshing and sweeping the repository caches:
// the provisioning token source, the roles' gh-files function and the owners it serves them for,
// the store, the connection directory, a worker stream address a pod can dial, the repository
// caches' configuration and the repositories they follow. A runtime that runs the image probe
// alone (newProber) reads none of them.
func checkSupervision(opts Options) error {
	refuse := func(format string, args ...any) error { return fmt.Errorf("sandbox runtime: "+format, args...) }
	switch {
	case opts.Tokens == nil:
		return refuse("no provisioning token source")
	case opts.GitHubBundles == nil:
		return refuse("no github bundle source for the roles' gh files")
	case opts.ControllerCredential == nil:
		return refuse("no github credential function for the controller's gh files")
	case opts.GitHubDirs == nil:
		return refuse("no github directories function for the pods' gh directories")
	case opts.Store == nil:
		return refuse("no store")
	case opts.Conns == nil:
		return refuse("no connection directory")
	case opts.CacheRepositories == nil:
		return refuse("no repository set for the repository caches")
	case opts.Contracts.Daemon <= 0 || opts.Contracts.FirstFloor <= 0 || opts.Contracts.Floor < opts.Contracts.FirstFloor:
		return refuse("contracts %+v: the daemon's contract and the first floor must be positive, and the floor no lower than the first floor", opts.Contracts)
	}
	if err := opts.RepositoryCache.check(opts.Pod); err != nil {
		return refuse("%v", err)
	}
	host, ok := strings.CutPrefix(opts.StreamURL, "tcp://")
	if _, _, err := net.SplitHostPort(host); !ok || err != nil {
		return refuse("stream URL %q is not tcp://host:port, which a pod can dial", opts.StreamURL)
	}
	return nil
}

// configureProber checks what every runtime reads, the image probe's own included, and fills the
// defaults, touching no cluster. A runtime it builds alone runs the image probe and nothing else
// (newProber); configure adds supervision's requirements to it.
func configureProber(opts Options) (*Runtime, error) {
	// The three provisioning phases' bounds together (ProvisionBound): the fetch's clocked budget
	// (workspace.FetchBudget: the cache wait, the bucket attempt, /tar's verification and the
	// delta), which its stream from the repository cache runs outside of, the shared clone's own,
	// and the issue's own checkout's.
	provisionBound := workspace.FetchBudget + workspace.CloneTimeout + workspace.CheckoutTimeout
	// The longest a launch try gives a pod to start (startBound), which the try's bound counts in
	// awaitRoleLauncher's backstop (launchBound): the kept-volume bound where the microvm block
	// keeps an issue pod's volume and that bound is longer than the boot timeout, and the boot
	// timeout otherwise.
	longestStart := opts.BootTimeout
	if keptVolume(issuePod{}, opts.Sandbox.MicroVM) {
		longestStart = max(longestStart, keptVolumeAttachWait)
	}
	refuse := func(format string, args ...any) (*Runtime, error) {
		return nil, fmt.Errorf("sandbox runtime: "+format, args...)
	}
	pool, poolSet := opts.Scheduling.NodeSelector[poolKey]
	switch {
	case opts.Namespace == "":
		return refuse("no namespace")
	case opts.Project == "":
		return refuse("no project")
	case !strings.Contains(opts.Image, "@sha256:"):
		return refuse("image %q is not pinned by digest (…@sha256:…)", opts.Image)
	case opts.StorageClass == "":
		return refuse("no storage class for the issue volume (the cluster has no default class to fall back on)")
	case opts.Sandbox.AnyMicroVM() && (opts.Sandbox.MicroVM == nil || opts.Sandbox.MicroVM.ComputeClass == ""):
		return refuse("no compute class for the pods that run in a microVM (sandbox type %q, canary issues %v): the ComputeClass whose nodes run them",
			opts.Sandbox.Type, opts.Sandbox.CanaryIssues)
	case opts.Sandbox.AnyMicroVM() && opts.Sandbox.MicroVM.StorageClass == "":
		return refuse("no storage class for the disks of the issue pods that run in a microVM (the cluster has no default class to fall back on)")
	case opts.Sandbox.AnyMicroVM() && opts.Sandbox.MicroVM.RuntimeClass == "":
		return refuse("no runtime class for the pods that run in a microVM: the RuntimeClass they run under")
	case opts.Sandbox.AnyMicroVM() && opts.Sandbox.MicroVM.DefaultMemory <= 0:
		return refuse("no guest memory for the pods that run in a microVM: %d MiB is not a positive amount", opts.Sandbox.MicroVM.DefaultMemory)
	case opts.IssueVolume.Sign() <= 0:
		return refuse("no issue volume size: %s is not a positive quantity", opts.IssueVolume.String())
	// An issue pod's disk is the pod's own ephemeral volume, created with the pod and deleted with
	// it, so a session kept as a file on it dies with the pod and the next launch's resume fails on
	// the missing file. Every session is a row in the database the store names, which makes a store
	// that keeps sessions in a database as necessary to a launch as the image (config's
	// readSessionStore refuses the file store for the same reason, and the two keep an Options
	// built by hand from reaching a launch at all).
	case !opts.SessionStore.InDatabase():
		return refuse("no session store that keeps sessions in a database (runtime.kubernetes.session_store): an issue pod's disk is deleted with the pod, so no session can live on it")
	case opts.BootTimeout <= 0 || opts.TerminationGrace <= 0 || opts.ProbeInterval <= 0 || opts.SlowCommandTimeout <= 0:
		return refuse("the boot timeout, termination grace, probe interval, and slow command timeout must be positive")
	case opts.RegistrationIntervals <= 0:
		return refuse("the registration deadline intervals %d is not positive", opts.RegistrationIntervals)
	case opts.BusyBackoff <= 0:
		return refuse("the busy backoff %s is not positive", opts.BusyBackoff)
	case opts.GitHubRefreshInterval < 0:
		return refuse("the GitHub refresh interval %s is negative", opts.GitHubRefreshInterval)
	case (opts.DispatchURL == "") != (opts.Dispatch.Bearer == "" && !opts.Dispatch.Broker):
		return refuse("the Dispatch URL and its credential are configured together (URL %q, Dispatch.Bearer given: %t, Dispatch.Broker: %t)",
			opts.DispatchURL, opts.Dispatch.Bearer != "", opts.Dispatch.Broker)
	case opts.Dispatch.Bearer != "" && opts.Dispatch.Broker:
		return refuse("Dispatch.Bearer is given beside Dispatch.Broker: a launch's Dispatch credential is the shared bearer or its role's own trade at the secrets broker, never both")
	case opts.Dispatch.Transition != "" && !opts.Dispatch.Broker:
		return refuse("Dispatch.Transition is given without Dispatch.Broker: it is the shared token a launch into a pod built before the broker carries, which only Dispatch.Broker hands out")
	case opts.Dispatch.Broker && (opts.AgentSecrets == nil || opts.AgentSecrets.ExchangeAudience == ""):
		return refuse("Dispatch.Broker is set but AgentSecrets names no exchange audience: under the broker a launch carries no Dispatch token and its role trades its pod's exchange identity, which no pod carries without one")
	case opts.ListenerBroker && (opts.AgentSecrets == nil || opts.AgentSecrets.ExchangeAudience == ""):
		return refuse("ListenerBroker is set but AgentSecrets names no exchange audience: with no Envoy bearer a role reaches the listener only by trading its pod's exchange identity, which no pod carries without one")
	case opts.ListenerBroker && slices.Contains(opts.LaunchSecrets, envoyTokenKey):
		return refuse("ListenerBroker is set but LaunchSecrets names %s: a daemon that holds no Envoy bearer hands no launch one", envoyTokenKey)
	case poolSet:
		return refuse("scheduling node selector sets %s=%q: Legion's pods share the cluster's general nodes, and the retired Legion pool's label would set them apart on nodes of their own",
			poolKey, pool)
	}
	if errs := validation.IsValidLabelValue(opts.Project); len(errs) > 0 {
		return refuse("project %q is not a label value: %s", opts.Project, strings.Join(errs, "; "))
	}
	for _, tool := range []struct{ name, path string }{
		{"gh", opts.Tools.GH}, {"git", opts.Tools.Git}, {"jj", opts.Tools.JJ}, {"legion", opts.Tools.Legion},
		{"agent-secrets", opts.Tools.AgentSecrets},
	} {
		if !filepath.IsAbs(tool.path) {
			return refuse("the image's %s path %q is not absolute", tool.name, tool.path)
		}
	}
	// Every container of every pod the runtime builds takes its pod's reservation, an issue pod's
	// init containers included, so a pod without one would run with no requests or limits at all,
	// a silently BestEffort pod.
	for _, pod := range []struct {
		what         string
		requirements corev1.ResourceRequirements
	}{{"the issue pod", opts.Resources.Issue}, {"the controller's pod", opts.Resources.Controller}} {
		if err := checkRequirements(pod.what, pod.requirements); err != nil {
			return refuse("%v", err)
		}
	}
	if a := opts.AgentSecrets; a != nil {
		// The Workload Identity pool is the audience of the token a microVM pod's launcher, an issue
		// pod's or the controller's, exchanges for a Google one (workloadIdentityVolumes); empty, no
		// pod carries that token. While any pod runs in a microVM (AnyMicroVM, which holds wherever
		// the controller's pod runs in one) the switch above has refused a nil MicroVM.
		var workloadPool string
		if opts.Sandbox.AnyMicroVM() && opts.Sandbox.MicroVM.Metadata != nil {
			workloadPool = opts.Sandbox.MicroVM.Metadata.WorkloadPool
		}
		switch {
		case a.URL == "":
			return refuse("agent secrets: no broker URL")
		case a.Audience == "":
			return refuse("agent secrets: no token audience")
		case a.TokenExpiry < 10*time.Minute || a.TokenExpiry > time.Hour:
			return refuse("agent secrets: token expiry %s is not between %s and %s (the API server's floor and the cluster's admission cap)", a.TokenExpiry, 10*time.Minute, time.Hour)
		case a.ExchangeAudience == a.Audience:
			return refuse("agent secrets: the exchange audience is the enrollment's own, %q; the cluster projects one volume per audience", a.Audience)
		case workloadPool != "" && a.Audience == workloadPool:
			return refuse("agent secrets: the enrollment's audience is the Workload Identity pool's, %q, which the metadata endpoint's token holds; the cluster projects one volume per audience", workloadPool)
		case workloadPool != "" && a.ExchangeAudience == workloadPool:
			return refuse("agent secrets: the exchange audience is the Workload Identity pool's, %q, which the metadata endpoint's token holds; the cluster projects one volume per audience", workloadPool)
		}
	}
	issueRoles := issueRolesOf(opts.DeploymentApps)
	if err := CheckPod(opts.Pod, issueRoles, opts.ProviderKeys, opts.Tools, opts.LaunchSecrets, opts.ProvidersSecrets, opts.SessionStore,
		exchangeOf(opts.AgentSecrets, opts.Dispatch.Broker)); err != nil {
		return refuse("%v", err)
	}
	for _, name := range opts.ProvidersSecrets {
		if !slices.Contains(opts.LaunchSecrets, name) {
			return refuse("providers secret %s is not a launch secret (%s)", name, strings.Join(opts.LaunchSecrets, ", "))
		}
	}
	for role, files := range opts.RoleConfigFiles {
		if role != claim.RoleController && !slices.Contains(issueRoles, role) {
			return refuse("Oh My Pi overlays for %q, which is no role of an issue pod or the controller", role)
		}
		for _, file := range files {
			if !filepath.IsAbs(file) || strings.Contains(file, ":") {
				return refuse("%s's Oh My Pi overlay %q is not an absolute path PI_CONFIG_FILES can name", role, file)
			}
		}
	}
	for _, variant := range opts.ExperimentVariants {
		for _, file := range variant.ConfigFiles {
			if !filepath.IsAbs(file) || strings.Contains(file, ":") {
				return refuse("the overlay %q of experiment %s variant %s is not an absolute path PI_CONFIG_FILES can name", file, variant.Experiment, variant.Name)
			}
		}
	}
	// An issue pod's launcher whose hello does not say that its guard acts again after a give-up
	// is handed MemoryGuard's settings, at the earlier launchers' act share where the deployment
	// sets none of its own: such a guard reads nothing after a give-up while the reading stays at
	// or above the mark, where at the issue pods' default a busy pod rests.
	earlierMemoryGuard := opts.MemoryGuard
	if earlierMemoryGuard != nil && !opts.IssuePodsActPercentSet {
		earlier := *earlierMemoryGuard
		earlier.ActPercent = shimwire.MemoryGuardIssueEarlierActDefault
		earlierMemoryGuard = &earlier
	}
	r := &Runtime{
		namespace: opts.Namespace, project: opts.Project, image: opts.Image, storageClass: opts.StorageClass,
		volumeSize: opts.IssueVolume, scheduling: opts.Scheduling, sandboxConfig: opts.Sandbox, resources: opts.Resources,
		streamURL: opts.StreamURL, daemonURL: opts.DaemonURL, envoyURL: opts.EnvoyURL, dispatchURL: opts.DispatchURL,
		dispatch: opts.Dispatch, listenerBroker: opts.ListenerBroker, natsURLs: opts.NATSURLs, tools: opts.Tools, agentSecrets: opts.AgentSecrets,
		pod: opts.Pod, issueRoles: issueRoles, deploymentApps: opts.DeploymentApps,
		roleConfigFiles: opts.RoleConfigFiles, experimentVariants: opts.ExperimentVariants,
		variantFiles: runtime.VariantOverlays(opts.ExperimentVariants),
		providerKeys: opts.ProviderKeys, providersSecrets: slices.Sorted(slices.Values(opts.ProvidersSecrets)), natsUser: opts.NATSUser,
		sessionStore: opts.SessionStore, controllerSlackChannels: slices.Clone(opts.ControllerSlackChannels), controllerWatchedWorkflows: watchedWorkflowsValue(opts.ControllerWatchedWorkflows),
		bootTimeout: opts.BootTimeout, keptVolumeBound: keptVolumeAttachWait, clock: clock.Real(), helloBindBound: apiTimeout, registrationIntervals: opts.RegistrationIntervals,
		busyBackoff: opts.BusyBackoff, provisionBound: provisionBound, terminationGrace: opts.TerminationGrace, gitHubRefresh: cmp.Or(opts.GitHubRefreshInterval, gitHubRefreshInterval),
		launchBound:   launchBound(opts.BootTimeout, longestStart, provisionBound, opts.TerminationGrace, len(issueRoles)),
		probeInterval: opts.ProbeInterval, slowCommandTimeout: opts.SlowCommandTimeout, agent: opts.Agent, setup: slices.Clone(opts.Setup),
		testPostgres: opts.TestPostgres, testPostgresDisk: opts.TestPostgresDisk, leakCheck: opts.LeakCheckSetting, contracts: opts.Contracts, roundPodEnds: opts.RoundPodEnds,
		gitHubSessionRESTBudget: opts.GitHubSessionRESTBudget,
		launchTakes:             opts.LaunchTakes, launchTook: opts.LaunchTook,
		memoryGuard: opts.MemoryGuard, earlierMemoryGuard: earlierMemoryGuard, controllerMemoryGuard: opts.ControllerMemoryGuard, volumeTrim: opts.VolumeTrim,
		tokens: opts.Tokens, newGitHubBundles: opts.GitHubBundles, controllerCredential: opts.ControllerCredential,
		gitHubDirs: opts.GitHubDirs,
		store:      opts.Store, conns: opts.Conns, now: opts.Now, log: opts.Log,
		changed: make(chan struct{}), watch: map[claim.Token]runtime.Locator{}, podTurns: map[string]chan struct{}{}, stranded: map[string]string{},
		intendedEnds: map[string]intendedEnd{}, endReadings: map[string]endReading{},
		taken: map[string]sandboxTaken{}, sessions: map[claim.Token]launchedSession{}, dispatchTokenClaims: map[claim.Token]string{},
		slotFences:  map[slotKey]*slotFence{},
		cacheConfig: opts.RepositoryCache, cacheRepositories: opts.CacheRepositories,
		cacheDial: (&net.Dialer{}).DialContext, occupiedCaches: map[string]bool{}, cacheBearers: map[string]string{},
	}
	if len(r.agent) == 0 {
		r.agent = []string{defaultAgent}
	}
	if r.now == nil {
		r.now = time.Now
	}
	if r.log == nil {
		r.log = slog.Default()
	}
	// The launchers carry the shared public leak check to a pod before any of its roles start,
	// record a pod of a kept volume at each role's start in it, take its memory guard's kill
	// reports, an issue pod's and the controller pod's, and its cache trimmer's sweep reports, and
	// log what they could not carry or record, so they are built once the runtime's log is settled.
	r.launchers = newLaunchers(opts.LeakCheckSetting, opts.LeakCheck, opts.KeptPodStart, opts.MemoryGuardKilled,
		opts.ControllerMemoryGuardKilled, opts.VolumeReported, r.log)
	// Last, after the logger a failed encoding is reported through: every input is settled above
	// and none is written again, so each kind's shape in each sandbox is encoded here and only
	// read afterwards.
	r.podShapes = podShapes(r)
	return r, nil
}

// issueRolesOf are the roles of an issue pod under a deployment that defines the roles of
// deployed: Legion's six, then each role of deployed, in the one order Legion lists an issue's
// roles (claim.InRoleOrder), so every reader of the list and every pod built from it sees the same
// order whatever order the map gives.
func issueRolesOf(deployed appauth.DeploymentApps) []claim.Role {
	return claim.InRoleOrder(slices.AppendSeq(slices.Clone(claim.Roles), maps.Keys(deployed)))
}

// checkRequirements is why requirements, what's (an issue pod's, the controller's pod's, or the
// repository cache's), is not a reservation, or nil when it is one: cpu and memory each limited and
// requested as positive quantities, the request no greater than the limit — equal, the kubelet's
// Guaranteed rule for the one container, at the daemon's defaults; below, which makes the pod
// Burstable, where the deployment set a lower request; ephemeral-storage requested as a positive
// quantity no greater than its positive limit — QoS reads cpu and memory alone, so the disk bound
// need not be one value as both: it is the node-disk isolation between pods of unrelated trees
// sharing a node, a limit the kubelet evicts the offending pod alone for passing, over a request
// the scheduler fits to the node's allocatable disk; and no other resource named, since the daemon
// sizes nothing else (daemon/kubernetes.go, requirements) and an extended resource here would be
// one no operator configured.
func checkRequirements(what string, requirements corev1.ResourceRequirements) error {
	for _, list := range []struct {
		name string
		list corev1.ResourceList
	}{{"requests", requirements.Requests}, {"limits", requirements.Limits}} {
		for _, name := range slices.Sorted(maps.Keys(list.list)) {
			if name != corev1.ResourceCPU && name != corev1.ResourceMemory && name != corev1.ResourceEphemeralStorage {
				return fmt.Errorf("resources: %s names %s in its %s; a reservation is cpu, memory and ephemeral-storage alone", what, name, list.name)
			}
		}
	}
	for _, name := range []corev1.ResourceName{corev1.ResourceCPU, corev1.ResourceMemory} {
		request, limit := requirements.Requests[name], requirements.Limits[name]
		switch {
		case request.Sign() <= 0 || limit.Sign() <= 0:
			return fmt.Errorf("resources: %s reserves no %s (request %s, limit %s); a reservation is a positive request under a positive limit", what, name, request.String(), limit.String())
		case request.Cmp(limit) > 0:
			return fmt.Errorf("resources: %s requests %s %s past its limit %s; the request may not exceed the limit", what, name, request.String(), limit.String())
		}
	}
	request, limit := requirements.Requests[corev1.ResourceEphemeralStorage], requirements.Limits[corev1.ResourceEphemeralStorage]
	switch {
	case request.Sign() <= 0 || limit.Sign() <= 0:
		return fmt.Errorf("resources: %s bounds no ephemeral-storage (request %s, limit %s); the bound is a positive request under a positive limit", what, request.String(), limit.String())
	case request.Cmp(limit) > 0:
		return fmt.Errorf("resources: %s requests ephemeral-storage %s past its limit %s; the request may not exceed the limit", what, request.String(), limit.String())
	}
	return nil
}

// start runs the informers (startInformers) and then the GitHub credential refresher
// (refreshGitHubCredentials) on ctx, the informers' lifetime, so it stops with the informers whose
// pod store it walks.
func (r *Runtime) start(ctx context.Context, c runtimeClients) error {
	if err := r.startInformers(ctx, c); err != nil {
		return err
	}
	go r.refreshGitHubCredentialsEvery(ctx, r.gitHubRefresh)
	return nil
}

// startInformers runs the three informers over c's informers' clients — the Sandboxes and pods
// selected on the project label, every Service of the namespace — until ctx ends, and waits for the
// three stores to sync; every other request of the runtime goes through c's requests' clients, each
// read and write of them sent again while the API server answers a launch's overloaded
// (patientDynamic, patientKube).
func (r *Runtime) startInformers(ctx context.Context, c runtimeClients) error {
	r.dyn, r.kube, r.lifetime = patientDynamic{c.requests.dyn, r}, patientKube{c.requests.kube, r}, ctx
	sandboxes := c.informers.dyn.Resource(sandboxGVR).Namespace(r.namespace)
	pods := c.informers.kube.CoreV1().Pods(r.namespace)
	services := c.informers.kube.CoreV1().Services(r.namespace)
	r.sandboxFeed.resource, r.podFeed.resource, r.serviceFeed.resource = "Sandbox", "pod", "Service"
	project := labelProject + "=" + r.project
	r.sandboxes = r.informer(&r.sandboxFeed, c.informers.dyn, &unstructured.Unstructured{}, project,
		func(ctx context.Context, o metav1.ListOptions) (k8sruntime.Object, error) {
			return sandboxes.List(ctx, o)
		},
		func(ctx context.Context, o metav1.ListOptions) (watch.Interface, error) {
			return sandboxes.Watch(ctx, o)
		})
	r.pods = r.informer(&r.podFeed, c.informers.kube, &corev1.Pod{}, project,
		func(ctx context.Context, o metav1.ListOptions) (k8sruntime.Object, error) { return pods.List(ctx, o) },
		func(ctx context.Context, o metav1.ListOptions) (watch.Interface, error) { return pods.Watch(ctx, o) })
	r.services = r.informer(&r.serviceFeed, c.informers.kube, &corev1.Service{}, "",
		func(ctx context.Context, o metav1.ListOptions) (k8sruntime.Object, error) {
			return services.List(ctx, o)
		},
		func(ctx context.Context, o metav1.ListOptions) (watch.Interface, error) {
			return services.Watch(ctx, o)
		})
	for _, informer := range []cache.SharedIndexInformer{r.sandboxes, r.pods, r.services} {
		if _, err := informer.AddEventHandler(cache.ResourceEventHandlerFuncs{
			AddFunc:    func(obj any) { r.notify(obj, false) },
			UpdateFunc: func(_, obj any) { r.notify(obj, false) },
			DeleteFunc: func(obj any) { r.notify(obj, true) },
		}); err != nil {
			return fmt.Errorf("sandbox runtime: %w", err)
		}
	}
	running, stop := context.WithCancel(ctx)
	go r.sandboxes.RunWithContext(running)
	go r.pods.RunWithContext(running)
	go r.services.RunWithContext(running)
	tick := time.NewTicker(50 * time.Millisecond)
	defer tick.Stop()
	// Whether the stores are being fed is the feeds' answer, not client-go's watch-error handler:
	// the reflector retries a refused list or watch itself and never calls that handler, so a boot
	// that waited on it sat until its own deadline with two stores nothing was filling. Each list
	// and watch records its outcome in its feed, and a feed that is failing here refuses the boot
	// naming the request that failed.
	for !r.synced() {
		select {
		case <-ctx.Done():
			stop()
			return fmt.Errorf("sandbox runtime: the informers did not sync: %w", ctx.Err())
		case <-tick.C:
			if err := errors.Join(r.sandboxFeed.check(), r.podFeed.check(), r.serviceFeed.check()); err != nil {
				stop()
				return fmt.Errorf("sandbox runtime: listing the namespace %s's Sandboxes, pods and Services failed before the stores synced: %w",
					r.namespace, err)
			}
		}
	}
	context.AfterFunc(ctx, stop)
	return nil
}

// informer is a shared informer of the namespace's objects, those selector selects when it is set,
// listed and watched through list and watch, with the outcome of every request recorded in f:
// client-go's reflector retries a refused watch itself without calling the watch-error handler, so
// only the requests themselves say whether the store is still being fed.
func (r *Runtime) informer(f *feed, client any, example k8sruntime.Object, selector string, list cache.ListWithContextFunc,
	watchFn cache.WatchFuncWithContext,
) cache.SharedIndexInformer {
	selected := func(o metav1.ListOptions) metav1.ListOptions {
		o.LabelSelector = selector
		return o
	}
	lw := &cache.ListWatch{
		ListWithContextFunc: func(ctx context.Context, o metav1.ListOptions) (k8sruntime.Object, error) {
			object, err := list(ctx, selected(o))
			f.record(err, r.now())
			return object, err
		},
		WatchFuncWithContext: func(ctx context.Context, o metav1.ListOptions) (watch.Interface, error) {
			w, err := watchFn(ctx, selected(o))
			f.record(err, r.now())
			return w, err
		},
	}
	return cache.NewSharedIndexInformerWithOptions(cache.ToListWatcherWithWatchListSemantics(lw, client), example,
		cache.SharedIndexInformerOptions{})
}

// feed is whether one informer's latest list or watch request to the API server succeeded. A
// store whose feed is failing holds what it last heard, which may no longer be so.
type feed struct {
	resource string
	mu       sync.Mutex
	failed   error
	since    time.Time
}

// record notes a request's outcome at now: a failure marks the feed failing from the first one in
// a row, and a success clears it.
func (f *feed) record(err error, now time.Time) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err == nil {
		f.failed = nil
		return
	}
	if f.failed == nil {
		f.since = now
	}
	f.failed = err
}

// check is an error while the feed is failing.
func (f *feed) check() error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.failed == nil {
		return nil
	}
	return fmt.Errorf("the %s store may be stale: its list or watch has failed since %s: %w",
		f.resource, f.since.UTC().Format(time.RFC3339), f.failed)
}

// call is ctx bounded (apiTimeout) for one operation no client of the runtime bounds whole:
// client-go bounds a Stream by the client's timeout per attempt but not across its Retry-After
// retries (rest/request.go, Request.Stream), so the operation fails fast rather than hold its
// caller.
func call(ctx context.Context) (context.Context, context.CancelFunc) {
	return context.WithTimeout(ctx, apiTimeout)
}

func (r *Runtime) synced() bool {
	return r.sandboxes.HasSynced() && r.pods.HasSynced() && r.services.HasSynced()
}

// notify wakes every wait and marks every watched claim whose Sandbox or pod changed for the
// running Observe, and reads what ended a pod the informer delivers ending (captureEndReading). A
// pod is named after its Sandbox, so one name finds both. An event of a Sandbox drops what is kept
// of this runtime's write to that name once the store shows it (dropCaughtUp): the informer writes
// its store before it hands the event on, so the store read there is never older than the event.
//
// gone says the event is the informer's delete: the object has left the store, which for a pod is
// its end whatever the copy the event carries says. That is why the pod's end is read here at all
// — the mapping reads a pod being deleted as a live pod, and the object is out of the store by the
// time its claims are judged — and why the delete is told from an add or an update.
func (r *Runtime) notify(obj any, gone bool) {
	if tombstone, ok := obj.(cache.DeletedFinalStateUnknown); ok {
		obj = tombstone.Obj
	}
	var name string
	var pod *corev1.Pod
	var event *unstructured.Unstructured
	switch o := obj.(type) {
	case *corev1.Pod:
		name, pod = o.Name, o
	case *corev1.Service:
		name = o.Name
	case *unstructured.Unstructured:
		name, event = o.GetName(), o
	default:
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if event != nil {
		r.dropCaughtUp(name, event)
	}
	close(r.changed)
	r.changed = make(chan struct{})
	if pod != nil {
		r.captureEndReading(pod, gone)
	}
	if r.observer == nil {
		return
	}
	for token, loc := range r.watch {
		if loc.Sandbox.Name == name {
			r.observer.mark(token)
		}
	}
}

// await checks done, again after every informer event and recheckInterval after each check began
// (at once after a check that took longer), until it reports true, fails, or budget passes; what
// names the wait in the timeout. done is handed ctx bounded by budget, and that one bound is the
// wait's: a request done makes, a launch's waiting out an overloaded server included (resend),
// ends with the wait rather than up to a boot timeout past it. The budget and the recheck run on
// r.clock, and each recheck is armed for the moment its check began, read before the check, plus
// recheckInterval: so on a test's fake clock a recheck pending one recheckInterval past the fake's
// moment says a check began at that moment, and a check that began before the fake moved, however
// late it arms, arms a recheck the move has already reached, which fires at once (step).
func (r *Runtime) await(ctx context.Context, budget time.Duration, what string, done func(context.Context) (bool, error)) error {
	bounded, cancel := r.clock.WithTimeout(ctx, budget)
	defer cancel()
	for {
		r.mu.Lock()
		changed := r.changed
		r.mu.Unlock()
		began := r.clock.Now()
		ok, err := done(bounded)
		if err != nil || ok {
			return err
		}
		// The recheck's own context: one derived from bounded would end with it and race its end
		// in the select below.
		recheck, stop := r.clock.WithDeadline(context.WithoutCancel(ctx), began.Add(recheckInterval))
		ended := false
		select {
		case <-bounded.Done():
			ended = true
		case <-changed:
		case <-recheck.Done():
		}
		stop()
		if ended {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			return fmt.Errorf("timed out after %s waiting for %s", budget, what)
		}
	}
}

// storedObject is the claim's Sandbox in the synced store as the informer holds it, undecoded, or
// nil. A reader of one field takes it as it is, the way ReconcileOrphans reads the store: decoding
// a whole Sandbox costs tens of kilobytes and hundreds of allocations, which no read of a label or
// an annotation needs.
func (r *Runtime) storedObject(name string) (*unstructured.Unstructured, error) {
	obj, ok, err := r.sandboxes.GetStore().GetByKey(r.namespace + "/" + name)
	if err != nil || !ok {
		return nil, err
	}
	return obj.(*unstructured.Unstructured), nil
}

// storedSandbox is the claim's Sandbox in the synced store, decoded, or nil.
func (r *Runtime) storedSandbox(name string) (*sandbox, error) {
	u, err := r.storedObject(name)
	if err != nil || u == nil {
		return nil, err
	}
	return decodeSandbox(u)
}

// storedPod is the pod named name in the synced store, or nil.
func (r *Runtime) storedPod(name string) *corev1.Pod {
	obj, ok, err := r.pods.GetStore().GetByKey(r.namespace + "/" + name)
	if err != nil || !ok {
		return nil
	}
	return obj.(*corev1.Pod)
}

// PodAt is the uid of the project's pod whose address is addr, as the synced store holds it, and
// false for an address no running pod of the project holds: the operator's machine, the daemon
// itself. A pod's traffic to the daemon's Service keeps the pod's own address, so this is the pod
// a request from addr came from (api's Options.CallerPod). A pod that has run to its end is passed
// over, since the address it last held may already be a new pod's.
func (r *Runtime) PodAt(addr netip.Addr) (string, bool) {
	for _, obj := range r.pods.GetStore().List() {
		pod, ok := obj.(*corev1.Pod)
		if !ok || pod.Status.Phase == corev1.PodSucceeded || pod.Status.Phase == corev1.PodFailed {
			continue
		}
		held := append([]corev1.PodIP{{IP: pod.Status.PodIP}}, pod.Status.PodIPs...)
		for _, ip := range held {
			if parsed, err := netip.ParseAddr(ip.IP); err == nil && parsed.Unmap() == addr.Unmap() {
				return string(pod.UID), true
			}
		}
	}
	return "", false
}

// ownedBy reports whether p is controller-owned by the Sandbox with uid: the one relationship
// that makes a pod the Sandbox's (sandbox_controller.go:1460). A same-named pod without it is not
// the Sandbox's process, whatever its name says.
func ownedBy(p *corev1.Pod, uid types.UID) bool {
	if p == nil {
		return false
	}
	owner := metav1.GetControllerOf(p)
	return owner != nil && owner.UID == uid
}

func terminal(p *corev1.Pod) bool {
	return p.Status.Phase == corev1.PodSucceeded || p.Status.Phase == corev1.PodFailed
}

// imageDrift is the image a container of p — a role's or an init container — runs that is not
// image, the one this runtime launches every container with (r.image), and whether there is one.
// A pod is built whole from one image, so one container's drift is the pod's: it was launched by
// another release of the daemon, and its agents call this daemon as that release. An issue pod on
// another image keeps working, however old, until its idle release (the image is drift that
// drains, runtime.DriftImage), and a launch into it keeps it (relaunch); a release whose daemon
// can no longer serve such a pod raises the floor, and the round that the floor kind opens
// replaces it (floorDrift). The controller's pod, which no round covers, is replaced by the next
// launch into it, an installing one included (roundCovers, podImageDrift), and the repository
// cache's own pod, which holds no worker, by its next sweep (reconcileCachePod). ReconcileOrphans
// warns of each one it finds. A nil pod holds no drift: it is replaced for being absent.
func imageDrift(p *corev1.Pod, image string) (string, bool) {
	if p == nil {
		return "", false
	}
	return imageOtherThan(&p.Spec, image)
}

// imageOtherThan is the image a container of spec runs that is not image, and whether there is
// one: the init containers first, then the pod's own, so a caller naming the drift names the
// first container that differs in the order a pod starts them. It is the scan both readings of
// that rule share — a running pod's (imageDrift) and a stored pod template's
// (templateImageDrift).
func imageOtherThan(spec *corev1.PodSpec, image string) (string, bool) {
	for _, containers := range [][]corev1.Container{spec.InitContainers, spec.Containers} {
		for _, c := range containers {
			if c.Image != image {
				return c.Image, true
			}
		}
	}
	return "", false
}

// defaultServiceAccount is the account a pod runs as when its spec names none: the namespace's
// own, which the API server writes onto the pod at creation.
const defaultServiceAccount = "default"

// serviceAccountOr is the account a pod named name runs as: name, or the namespace's default when
// name is empty. Both sides of accountDrift read through it, so the one rule that an unset account
// is `default` lives here alone.
func serviceAccountOr(name string) string {
	return cmp.Or(name, defaultServiceAccount)
}

// accountDrift is the ServiceAccount p runs as, and whether it is not account, the one this
// runtime creates p's kind of pod with, which each caller passes for the pod it holds: the kind's
// own (podKind.serviceAccount — the controller's runtime.kubernetes.pod.controller_service_account
// where the operator names one), the cache's own for a cache pod whose bucket is on
// (cachePodAccount), and runtime.kubernetes.pod.service_account for every other pod. A pod runs as
// the account it was created with for its whole life — the field is fixed on the pod, and nothing
// the daemon writes to the Sandbox moves it — so an operator who changes any of those accounts
// reaches a running pod only by replacing it: until then its agents hold the identity the old
// account grants, whatever the configuration now says they may reach. Such a pod is replaced by
// its own update round, which first asks every worker in it to do the steps of its update message
// (supervise.UpdateTask), where a round covers its kind (roundCovers, PodDrift), by the next
// launch of one of its roles where no round does (relaunch), and by reconcileCachePod at the next
// ensure of a cache's (a sweep, or a new issue pod of its repository); ReconcileOrphans warns of
// each one it finds but a cache's, as all of them do for imageDrift.
// The comparison is of the live pod's spec.ServiceAccountName, never the Sandbox's stored
// template: the API server keeps a named account as written. It reads an unset account as
// `default` on both sides, because the two sides spell the same account differently — the daemon
// writes "" into the template when service_account is unset (manifest.go, config's
// optionalString), where the API server writes "default" into the pod it creates — and comparing
// either raw would read every pod of a deployment that names no account as drifted and replace
// the whole fleet. A nil pod holds no drift: it is replaced for being absent.
func accountDrift(p *corev1.Pod, account string) (string, bool) {
	if p == nil {
		return "", false
	}
	runs := serviceAccountOr(p.Spec.ServiceAccountName)
	return runs, runs != serviceAccountOr(account)
}

func decodeSandbox(u *unstructured.Unstructured) (*sandbox, error) {
	var s sandbox
	if err := k8sruntime.DefaultUnstructuredConverter.FromUnstructured(u.Object, &s); err != nil {
		return nil, fmt.Errorf("decode sandbox %s: %w", u.GetName(), err)
	}
	return &s, nil
}

func encodeSandbox(s sandbox) (*unstructured.Unstructured, error) {
	object, err := k8sruntime.DefaultUnstructuredConverter.ToUnstructured(&s)
	if err != nil {
		return nil, fmt.Errorf("encode sandbox %s: %w", s.Name, err)
	}
	return &unstructured.Unstructured{Object: object}, nil
}

func (r *Runtime) sandboxClient() dynamic.ResourceInterface {
	return r.dyn.Resource(sandboxGVR).Namespace(r.namespace)
}

// locatorFor is one role process's address in its pod: the pod's one container, `roles` in an
// issue pod and `controller` in the controller's (podContainer).
func (r *Runtime) locatorFor(token claim.Token, role claim.Role, uid types.UID, generation uint64) runtime.Locator {
	podUID := string(uid)
	return runtime.Locator{
		Runtime:     runtime.RuntimeSandbox,
		Claim:       token,
		Incarnation: runtime.SandboxIncarnation(podUID, generation),
		Sandbox: &runtime.SandboxLocator{
			Namespace: r.namespace, Name: SandboxName(token), PodUID: podUID, Container: podContainer(role), Generation: generation,
		},
	}
}

// launcherOf is the launcher that serves slot, named as a role in the pod template.
func launcherOf(slot claim.Agent) claim.Role { return claim.Role(slot) }

// slotOf is the slot a launcher of role serves, the inverse of launcherOf.
func slotOf(role claim.Role) claim.Agent { return claim.Agent(role) }

// podContainer is the one container of the pod role runs in: the controller's pod's, named for its
// role, or an issue pod's, `roles`, which every workflow role shares.
func podContainer(role claim.Role) string {
	if role == claim.RoleController {
		return runtime.ControllerPodContainer
	}
	return runtime.IssuePodContainer
}

// checkLocator refuses a locator this runtime did not mint.
func (r *Runtime) checkLocator(loc runtime.Locator) error {
	if err := loc.Validate(); err != nil {
		return err
	}
	switch {
	case loc.Runtime != runtime.RuntimeSandbox:
		return fmt.Errorf("sandbox runtime: locator %s is a %s locator", loc.Claim, loc.Runtime)
	case loc.Sandbox.Namespace != r.namespace:
		return fmt.Errorf("sandbox runtime: locator %s is in namespace %s, not %s", loc.Claim, loc.Sandbox.Namespace, r.namespace)
	case loc.Sandbox.Name != SandboxName(loc.Claim):
		return fmt.Errorf("sandbox runtime: locator %s names sandbox %s, not the claim's %s", loc.Claim, loc.Sandbox.Name, SandboxName(loc.Claim))
	}
	return nil
}

// ProvisionsWorkspaces is true: every pod's init containers provision its claim's workspace on the
// issue's disk: the pod's own ephemeral volume, which goes with the pod, or a kept volume
// (keptVolume), which the issue's Sandbox owns and which outlives the pod.
func (r *Runtime) ProvisionsWorkspaces() bool { return true }

// Suspend ends only the recorded role process. It never changes the issue Sandbox operating mode:
// every other resident role shares that pod and stays reachable until its own explicit stop or
// issue-level lifecycle effect. A recorded process its pod or launcher shows already ended — the
// pod replaced or gone, or the launcher running no child or another generation — is stopped
// already, and nothing is sent. So is one whose launcher is not connected from a pod still in, or
// failed in, an init container (beforeLaunchers): no launcher of that pod connected since its init
// containers last ran, and none can until they end, so there is no answer to wait for. Waiting for
// one held the stop for the boot timeout and the termination grace and then failed it, while the
// claim it stops stayed held behind it. Only a stop a launcher can answer is waited on: a
// connected launcher's, and the reconnect of one of a pod past its init containers.
func (r *Runtime) Suspend(ctx context.Context, loc runtime.Locator) error {
	if err := r.checkLocator(loc); err != nil {
		return err
	}
	s, err := r.storedSandbox(loc.Sandbox.Name)
	if err != nil {
		return fmt.Errorf("suspend %s: %w", loc.Claim, err)
	}
	if s == nil {
		r.forgetIf(loc)
		return nil
	}
	pod := r.storedPod(loc.Sandbox.Name)
	if !ownedBy(pod, s.UID) || string(pod.UID) != loc.Sandbox.PodUID || terminal(pod) {
		r.forgetIf(loc)
		return nil
	}
	state, connected := r.launchers.state(loc.Claim, loc.Sandbox.PodUID)
	if connected && (state.Child == nil || state.Child.Generation != loc.Sandbox.Generation) {
		r.forgetIf(loc)
		return nil
	}
	if !connected && beforeLaunchers(pod) {
		r.log.Info("sandbox runtime: suspend sends no stop: the pod is in or failed in an init container, so no launcher of it is connected",
			"claim", loc.Claim, "sandbox", loc.Sandbox.Name, "pod", loc.Sandbox.PodUID, "generation", loc.Sandbox.Generation)
		r.forgetIf(loc)
		return nil
	}
	stopping, cancel := context.WithTimeout(ctx, r.bootTimeout+r.terminationGrace)
	defer cancel()
	if err := r.launchers.stop(stopping, loc.Claim, loc.Sandbox.PodUID, r.stopFrame(loc.Sandbox.Generation)); err != nil {
		return fmt.Errorf("suspend %s: %w", loc.Claim, err)
	}
	r.forgetIf(loc)
	return nil
}

// stopFrame stops generation's child within the runtime's stop grace. Its id is the generation's,
// so a stop the launcher already answered is answered again rather than run twice.
func (r *Runtime) stopFrame(generation uint64) shimwire.LauncherStop {
	return shimwire.LauncherStop{
		ID: "stop-" + strconv.FormatUint(generation, 10), Generation: generation,
		GraceMs: int(math.Ceil(r.terminationGrace.Seconds() * 1000)),
	}
}

// daemonSuspendedAct is the act the daemon's end of a pod is recorded under (meanToEndPodOf) where
// that end is a suspension with no words of its own: a repository cache's own (reconcileCachePod),
// which suspend sends, and each suspension that names nothing beside its mode (daemonEnd,
// suspendOver) — an issue's close and release (endIssuePod), a launch's suspension of a pod whose
// end carries no reason to record (suspendRecordingEnd), and a failed launch's
// (suspendFailedLaunch), which records it from the pod store alone (meanToEndStoredPodOf).
// suspendOver records it only where it suspends a Sandbox not yet Suspended: one already Suspended
// takes no patch that ends its pod, so the launch that writes the reset mark on such a Sandbox
// (relaunch) records nothing. It is given by what the suspension names, never read from the shape
// of the patch, so it is recorded whichever patch suspends the Sandbox: the bare JSON patch of the
// mode (sendSuspended), or the merge patch a reset mark makes of it (suspendOver).
const daemonSuspendedAct = "the daemon suspended the pod's sandbox"

// daemonDeletedAct is the act the daemon's end of a pod is recorded under (meanToEndPodOf) where
// that end is a delete of the pod's Sandbox: deleteSandbox's and deleteFenced's.
const daemonDeletedAct = "the daemon deleted the pod's sandbox"

// suspend sets the Sandbox read as s Suspended, the daemon's own end of the pod s owns in no words
// of its own: it records first that the daemon means to end that pod, under daemonSuspendedAct
// (meanToEndPodOf), then sends the bare JSON patch of the mode (sendSuspended). An end with no
// record reads as pod_end_not_ours, an end from outside the pod, which it is not. It takes no act,
// so no patch it sends records the end in other words, or in none.
// It returns the patched Sandbox, with the generation the controller must acknowledge.
//
// A repository cache's own suspension (reconcileCachePod) comes through here. Each suspension
// that names nothing beside the mode and whose pod calls for no reset mark sends the same bare
// patch, but from suspendOver, which records the end itself (daemonEnd) and so does not call
// this. Every other suspension records its end beside its own patch. A merge patch that suspends
// a Sandbox records it under the act of what the suspension names, a live pod's replacement, or
// under daemonSuspendedAct where the reset mark alone makes it; a pod's own end names no act,
// since that pod ended of its own (suspendOver). The relabel of a Sandbox its issue's old tree
// left Running records it under an act of its own, then sends the mode's operation
// (suspendedMode) among the relabel's operations, in the relabel's one patch (ensureSandbox). The
// two deletes write theirs (deleteSandbox, deleteFenced).
func (r *Runtime) suspend(ctx context.Context, s *sandbox) (*sandbox, error) {
	r.meanToEndPodOf(ctx, s, daemonSuspendedAct)
	return r.sendSuspended(ctx, s)
}

// suspendedMode is the JSON patch operation that sets a Sandbox Suspended. The bare JSON patch of
// the mode sends it alone (sendSuspended), and the relabel of a Sandbox its issue's old tree left
// Running sends it among the relabel's operations (ensureSandbox).
var suspendedMode = jsonPatchOp{Op: "add", Path: "/spec/operatingMode", Value: modeSuspended}

// sendSuspended sends the bare JSON patch of the mode, suspendedMode alone, fenced to the Sandbox
// read as s (patch): a Sandbox replaced in between is never written. It records nothing: its two
// callers, suspend and suspendOver, record the daemon's end of the pod before they call it. It
// returns the Sandbox as patched, with the generation the controller must acknowledge.
func (r *Runtime) sendSuspended(ctx context.Context, s *sandbox) (*sandbox, error) {
	return r.patch(ctx, s, suspendedMode)
}

// Release is a claim-scoped operation: it ends at most the recorded role process and forgets the
// claim from this runtime. It never suspends or deletes an issue Sandbox, even when this runtime
// sees no sibling role: the issue's Sandbox, Secrets, pod and that pod's disk go by the tree cleanup
// (CleanupTree, once every claim of the tree retired), the issue's close and release (SuspendIssue;
// ReleaseIssue keeps a Sandbox owning a kept volume) and the orphan sweep. An update round's
// replacement (ReplacePod, ReplaceIssuePod) takes the pod, and with it the disk the pod owns, and
// keeps the Sandbox, Suspended, with its Secrets and a kept volume (replaceRoundPod). A launch that
// replaces a pod does the same and then runs that Sandbox again, deleting it only to replace it
// for another disk shape or a volume reset (replaceSupersededSandbox). The project controller's
// Sandbox is its claim's alone, so releasing that claim deletes it (releaseControllerSandbox).
func (r *Runtime) Release(ctx context.Context, k runtime.Known) error {
	if err := k.Validate(); err != nil {
		return fmt.Errorf("sandbox runtime: release: %w", err)
	}
	if err := r.guardControllerVolumeReap(ctx, k.Claim); err != nil {
		return err
	}
	if k.Locator != nil {
		if err := r.Suspend(ctx, *k.Locator); err != nil {
			return err
		}
	}
	r.forget(k.Claim)
	return r.releaseControllerSandbox(ctx, k.Claim)
}

// releaseControllerSandbox deletes token's Sandbox when the store holds it as this project's
// controller pod (podKindOf), which only the controller's claim names; its Secrets and volume go
// with it through their owner references. Any other Sandbox, an issue's above all, is left as it
// is, and the decision costs no API read and takes no turn. One the store does not hold is the
// orphan sweep's once the claim has retired. The delete runs under the pod's launch turn and is
// fenced to the Sandbox the store showed (deleteFenced): a relaunch of the controller that holds the
// turn meanwhile writes the Sandbox (recordAddresses), so the delete conflicts and leaves the
// Sandbox to the orphan sweep, which judges it again on the claims known then, and a relaunch that
// begins after waits for the delete and creates the Sandbox afresh.
func (r *Runtime) releaseControllerSandbox(ctx context.Context, token claim.Token) error {
	s, err := r.controllerSandbox(ctx, token)
	if err != nil {
		return err
	}
	if s == nil {
		return nil
	}
	release, err := r.lockPod(ctx, s.Name)
	if err != nil {
		return fmt.Errorf("release %s: %w", token, err)
	}
	defer release()
	if err := r.deleteFenced(ctx, s, "sandbox runtime: deleted a released claim's sandbox", "claim", token); err != nil {
		return fmt.Errorf("release %s: %w", token, err)
	}
	return nil
}

// guardControllerVolumeReap runs before Release suspends the controller, so a
// file-backed session refusal leaves its process and claim unchanged.
func (r *Runtime) guardControllerVolumeReap(ctx context.Context, token claim.Token) error {
	s, err := r.controllerSandbox(ctx, token)
	if err != nil || s == nil {
		return err
	}
	if err := r.guardSessionVolumeReap(ctx, s); err != nil {
		return fmt.Errorf("release %s: %w", token, err)
	}
	return nil
}

// controllerSandbox is token's current Sandbox only when it is this runtime's
// controller. Workflow Sandboxes never reach controller-specific cleanup.
func (r *Runtime) controllerSandbox(ctx context.Context, token claim.Token) (*sandbox, error) {
	name := SandboxName(token)
	s, err := r.storedSandbox(name)
	if err != nil {
		return nil, fmt.Errorf("release %s: %w", token, err)
	}
	if s == nil || s.Labels[labelProject] != r.project {
		return nil, nil
	}
	kind, err := podKindOf(s.Labels)
	if _, controller := kind.(controllerPod); err != nil || !controller {
		return nil, nil
	}
	return s, nil
}

// AdoptWorkingCopy has the agent's shim set the author of the working copy of the task whose branch
// is branch, "" for the issue's own (the shared `jj metaedit --update-author`, run in that working
// copy on the issue's volume), over the claim's connection. The recorded process must still be the
// claim's running pod: the connection is its. That is the one rule for a request a role's shim
// answers in the issue's workspace (runningProcessConn), and each of its refusals opens with
// "adopt <claim>'s working copy".
func (r *Runtime) AdoptWorkingCopy(ctx context.Context, loc runtime.Locator, id runtime.GitIdentity, branch string) error {
	conn, err := r.runningProcessConn(loc)
	if err != nil {
		return fmt.Errorf("adopt %s's working copy: %w", loc.Claim, err)
	}
	if err := conn.AdoptWorkingCopy(ctx, id, branch, r.slowCommandTimeout); err != nil {
		return fmt.Errorf("adopt %s's working copy for %s <%s>: %w", loc.Claim, id.Name, id.Email, err)
	}
	return nil
}

// StartAtBranch has the agent's shim start the working copy of the pod's own workspace, on the
// issue's volume, at the issue's branch (workspace.StartAtBranch, which the shim runs) over the
// claim's connection, bounded by runtime.StartAtBranchTimeout. The recorded process must still be
// the claim's running pod, by the one rule for a request a role's shim answers in the issue's
// workspace (runningProcessConn), and each of its refusals opens with "start <claim>'s working copy".
func (r *Runtime) StartAtBranch(ctx context.Context, loc runtime.Locator, at runtime.StartAt) (runtime.StartedAt, error) {
	conn, err := r.runningProcessConn(loc)
	if err != nil {
		return runtime.StartedAt{}, fmt.Errorf("start %s's working copy at %s: %w", loc.Claim, at.Bookmark, err)
	}
	started, err := conn.StartAtBranch(ctx, at, runtime.StartAtBranchTimeout)
	if err != nil {
		return runtime.StartedAt{}, fmt.Errorf("start %s's working copy at %s: %w", loc.Claim, at.Bookmark, err)
	}
	return started, nil
}

var _ runtime.WorkspaceWorkReader = (*Runtime)(nil)

// WorkspaceWork has role's shim read whether the issue workspace every role of the issue shares
// holds work that no branch or tag on origin holds, over that claim's connection, within
// Options.SlowCommandTimeout, leaving out mergedHeads, the final heads of the issue's merged pull
// requests, and their ancestors (runtime.WorkspaceWorkReader), which the frame carries
// (runtime.Conn.WorkspaceWork). The role named must be one whose process runs in the issue's own
// running pod (runningRoleConn), since its shim reads the workspace it already works in, so a claim
// with no locator, one whose pod is not the recorded one, and one with no connection are each a
// refusal rather than an answer of no work.
//
// The reviewer is the one role whose shim does not work in the issue workspace: its
// LEGION_WORKSPACE is its own clone of the issue (workspace.ReviewLocation), which holds none of
// the other roles' working copy or local commits. A read through the reviewer — the idle
// release's and a left pod's close in reviewing, whose phase worker it is, and a pod round's
// through its process — is made by the launcher of the pod its process runs in, which reads the
// issue workspace (launcherWorkspaceWork) with the same heads, and the answer names that pod.
func (r *Runtime) WorkspaceWork(ctx context.Context, issue string, role claim.Role, mergedHeads []string) (runtime.WorkspaceWork, error) {
	conn, loc, err := r.runningRoleConn(ctx, issue, role)
	if err != nil {
		return runtime.WorkspaceWork{}, err
	}
	if role == claim.RoleReviewer {
		return r.launcherWorkspaceWork(ctx, issue, loc.Sandbox.PodUID, false, mergedHeads)
	}
	work, err := conn.WorkspaceWork(ctx, issue, r.slowCommandTimeout, mergedHeads)
	if err != nil {
		return runtime.WorkspaceWork{}, fmt.Errorf("read %s's workspace over %s: %w", issue, loc.Claim, err)
	}
	return work, nil
}

// runningRoleConn finds role's process for the workspace read its shim answers in the issue's
// workspace (WorkspaceWork), and makes the one rule for such a request (runningProcessConn) of it.
// It answers the connection to that role's shim and the process the role's claim records, read
// from the store. A claim with no locator is a refusal, and so is each refusal of the rule. Every
// refusal opens with "read <issue>'s workspace: ", and a claim with no locator holds "no role
// process to read it".
func (r *Runtime) runningRoleConn(ctx context.Context, issue string, role claim.Role) (runtime.Conn, runtime.Locator, error) {
	token, err := claim.NewToken(r.project, issue, role)
	if err != nil {
		return nil, runtime.Locator{}, fmt.Errorf("read %s's workspace: %w", issue, err)
	}
	claims, err := r.store.Claims(ctx)
	if err != nil {
		return nil, runtime.Locator{}, fmt.Errorf("read %s's workspace: %w", issue, err)
	}
	index := slices.IndexFunc(claims, func(c supervise.Claim) bool { return c.Token == token })
	if index < 0 || claims[index].Locator == nil {
		return nil, runtime.Locator{}, fmt.Errorf("read %s's workspace: %s holds no role process to read it", issue, token)
	}
	loc := *claims[index].Locator
	conn, err := r.runningProcessConn(loc)
	if err != nil {
		return nil, runtime.Locator{}, fmt.Errorf("read %s's workspace: %w", issue, err)
	}
	return conn, loc, nil
}

// runningProcessConn is the one rule for a request a role's shim answers in the issue's workspace
// (AdoptWorkingCopy, StartAtBranch, and WorkspaceWork through runningRoleConn): the process
// loc records must run in the issue's own running pod, since the shim of loc's claim works in that
// workspace. It answers the connection to that claim's shim. A locator this runtime did not mint,
// a pod that is not the recorded one or not running, and a claim with no connection are each a
// refusal, which names what failed and, for the last two, loc's claim. Each caller opens the
// refusal with its own prefix.
func (r *Runtime) runningProcessConn(loc runtime.Locator) (runtime.Conn, error) {
	if err := r.checkLocator(loc); err != nil {
		return nil, err
	}
	view, err := r.view(loc.Sandbox.Name)
	if err != nil {
		return nil, err
	}
	if view.pod == nil || string(view.pod.UID) != loc.Sandbox.PodUID || terminal(view.pod) {
		return nil, fmt.Errorf("%s's recorded role process %s is not in its running issue pod", loc.Claim, loc.Incarnation)
	}
	conn, ok := r.conns.Conn(loc.Claim)
	if !ok {
		return nil, fmt.Errorf("%s has no connection to ask over", loc.Claim)
	}
	return conn, nil
}

// ReconcileOrphans deletes the project's Sandboxes nothing owns, once older than grace. An issue
// Sandbox is owned by its tree's lifecycle: it is an orphan once its tree's cleanup confirmed or
// when it has no lifecycle, which a launch whose create reached the API after its tree's cleanup
// listed it can leave. The orphan sweep deletes none of the Sandboxes of a tree whose lifecycle is
// open or releasing (CleanupTree, the issue's close or release and a replacing launch,
// replaceSupersededSandbox, do), whatever claims are known: a launch passes its claim's lifecycle check
// before it creates a Sandbox, so what this runtime launches is never swept. The project
// controller's Sandbox is owned by the controller's claim: it is an orphan once that claim is
// retired or gone. known is every claim the daemon has not retired, a suspended one included
// (knownClaims), so a retired controller's Sandbox goes and a suspended one's, which owns the
// volume its working root is on, stays; known was read before this listing, so a controller
// launched in between is missing from it, and a Sandbox known does not name is kept while the
// store holds its claim unretired, read again under the pod's launch turn (controllerOwned). Every
// delete runs under the pod's launch turn, so a launch that begins meanwhile waits for the delete
// and then creates the Sandbox afresh, and is fenced to the Sandbox as the decision read it, its
// uid and resourceVersion (deleteFenced): an issue Sandbox's tree is read again under the turn,
// and a Sandbox written since the informer's snapshot — relabelled for a new tree by a re-admitted
// issue's launch (ensureSandbox), which keeps its uid and owns no volume at all, its pod's disk
// being the pod's own, or set Running — is kept as a conflict for the next sweep to judge on what
// it holds then. Every start writes the Sandbox its generation's address record
// (recordAddresses), so a controller relaunched into it since makes the delete a conflict, and the
// next sweep judges it again. The image probe's Sandbox (labelled legion.dev/probe) is no claim's
// and never an orphan: the probe deletes it, and its shutdown time has the controller delete it
// otherwise (probe.go). A repository cache's Sandbox (labelled legion.dev/cache) is no claim's
// either: the claim path passes over it, and sweepCaches keeps, repairs or retires it after the
// claim path. known's located claims join the watch, unless it already holds a newer incarnation
// of the claim, and are evaluated at once: all of them in one hold of r.mu, in which the line of
// each pod end read while no claim of its pod was watched is written too (adopt, tellEndReadings).
// A pod's event reads its end under r.mu as well (captureEndReading), so at a boot, whose
// informers read every end that came while no daemon ran before that hold, an event before the
// hold sees no claim of the pod and leaves the line to the hold, and an event after it sees every
// claim: the line names every role of the pod the boot adopted. Nothing here lists Secrets: each
// goes with its Sandbox.
// Each Sandbox whose pod runs an image other than the runtime's (imageDrift), or as a
// ServiceAccount other than the configured one (accountDrift), is warned of, named with both
// images or both accounts, at the boot reconciliation and at every sweep until the pod is
// replaced — an issue pod for the image at its idle release or by a round another drift or the
// floor opens (an image alone opens none), and for the account by its update round; the
// controller's pod, which no round covers, by its next launch that installs no plugin (warnPodDrift,
// roundCovers): a release whose daemon stops serving a route, or stops setting a variable, that
// the previous image's agents call or read leaves such a pod's agents calling this daemon as the
// older release, and a pod created under an account the configuration has since moved off leaves
// its agents holding the identity that account grants, so a release is pinned, or the old
// account deleted, only once every tree is drained or every pod replaced, and the boot log is
// where an operator reads which pods are still to go. Only a warning: refusing the pod would
// stop it being observed.
func (r *Runtime) ReconcileOrphans(ctx context.Context, known []runtime.Known, grace time.Duration) error {
	var errs []error
	// controllers are the Sandboxes of the known controller claims, which the sweep keeps.
	controllers := map[string]bool{}
	// located are the locators of the known claims that name a process this runtime minted.
	located := make([]runtime.Locator, 0, len(known))
	for _, k := range known {
		if k.Claim.IsController() {
			controllers[SandboxName(k.Claim)] = true
		}
		if err := k.Validate(); err != nil {
			errs = append(errs, fmt.Errorf("reconcile orphans: %w", err))
			continue
		}
		if k.Locator == nil {
			continue
		}
		if err := r.checkLocator(*k.Locator); err != nil {
			errs = append(errs, fmt.Errorf("reconcile orphans: %w", err))
			continue
		}
		located = append(located, *k.Locator)
	}
	r.adopt(located)
	for _, obj := range r.sandboxes.GetStore().List() {
		u := obj.(*unstructured.Unstructured)
		if u.GetLabels()[labelProbe] != "" || u.GetLabels()[labelCache] != "" || u.GetDeletionTimestamp() != nil {
			continue
		}
		r.warnPodDrift(u)
		if age := r.now().Sub(u.GetCreationTimestamp().Time); age < grace {
			continue
		}
		if err := r.sweep(ctx, u, controllers); err != nil {
			errs = append(errs, err)
		}
	}
	r.sweepCaches(ctx)
	return errors.Join(errs...)
}

// warnPodDrift logs, for the Sandbox u, what the pod it owns in the store runs that a pod created
// now would not: a container on an image other than the runtime's (imageDrift), the pod running as
// a ServiceAccount other than the one its kind is configured with (accountDrift,
// podKind.serviceAccount: the controller's own account for the controller's pod where one is
// named), and the recorded leak-check manifest differing from the configured one
// (leakCheckDrift). Each kind of drift is one warning of its own, naming the Sandbox and the held
// and current values, as ReconcileOrphans says, so a pod holding several is named once for each,
// at every orphan sweep. Each warning says what ends that drift for the pod's kind (podKindOf): an
// issue pod keeps its image and its leak check until its idle release, unless the floor rises
// above it (floorDrift), and is replaced for its account by the update round that kind opens; the
// controller's pod, which no round covers, is replaced by its next launch that installs no plugin.
// A Sandbox whose labels name no kind (podKindOf) is held to no account, since there is none its
// kind takes; the sweep names it instead. A same-named pod u does not own is an earlier Sandbox's,
// on its way out, and is nothing of u's to warn about. No cache Sandbox is ever warned of, for the
// account as for the image: ReconcileOrphans passes over it before the call, since its own sweep
// replaces its pod for either drift without a relaunch to wait for.
func (r *Runtime) warnPodDrift(u *unstructured.Unstructured) {
	pod := r.storedPod(u.GetName())
	if !ownedBy(pod, u.GetUID()) {
		return
	}
	kind, err := podKindOf(u.GetLabels())
	covered := err == nil && roundCovers(kind)
	keeps := "its next launch that installs no plugin replaces the pod"
	if covered {
		keeps = "the pod keeps it until its idle release, unless the floor rises above the pod's contract"
	}
	if other, drifted := imageDrift(pod, r.image); drifted {
		r.log.Warn(fmt.Sprintf("sandbox runtime: %s runs image %s, the configured image is %s; its agents call this daemon as the older release, and %s", u.GetName(), other, r.image, keeps),
			"sandbox", u.GetName(), "pod", pod.UID)
	}
	if kind, err := podKindOf(u.GetLabels()); err == nil {
		configured := kind.serviceAccount(r)
		if account, drifted := accountDrift(pod, configured); drifted {
			r.log.Warn(fmt.Sprintf("sandbox runtime: %s runs as ServiceAccount %s, the configured ServiceAccount is %s; its agents hold that identity until the pod is replaced — by its update round where a round covers the pod, by the next launch of one of its roles where none does",
				u.GetName(), account, serviceAccountOr(configured)),
				"sandbox", u.GetName(), "pod", pod.UID)
		}
	}
	annotations, _, _ := unstructured.NestedStringMap(u.Object, "spec", "podTemplate", "metadata", "annotations")
	if held, recorded := recordedLeakChecker(annotations, u.GetAnnotations(), string(pod.UID)); len(r.leakCheckDrift(held, recorded)) > 0 {
		current := r.leakCheck.ManifestSHA256
		if current == "" {
			current = "none"
		}
		r.log.Warn(fmt.Sprintf("sandbox runtime: %s runs leak check manifest %s, the configured manifest is %s; its agents keep the held check, and %s",
			u.GetName(), held, current, keeps), "sandbox", u.GetName(), "pod", pod.UID)
	}
}

// sweep deletes u, the Sandbox as the informer held it, unless something owns it
// (ReconcileOrphans), by its kind (podKindOf): the controller's pod is kept while it is one of
// controllers, the Sandboxes of the known controller claims, or while the store holds its claim
// unretired, read before the turn and again under it (controllerOwned); an issue pod while its
// tree's lifecycle is live, or while its issue's Sandbox belongs to the tree it is labelled with
// (Store.IssueSandboxHome): a carried child's Sandbox its own tree's launch has created, which
// may already run a pod, while the child waits for the admission that opens its tree or lingers
// after its own close. One whose child left the line, or whose linger expired, belongs nowhere
// and is deleted, as every other orphan is, with the line that names it. A live tree is checked
// before any turn is taken, so a Sandbox a concurrent launch of the same issue is still creating
// or waiting on is never serialized behind that launch: the common case, where the tree stays
// live, costs no turn at all. Only once the tree looks closed does the pod's launch turn apply,
// held from a second, authoritative read through the delete (lockPod), so a launch that begins
// meanwhile still waits for the delete and then creates the Sandbox afresh. A Sandbox whose
// labels name no kind, or whose issue and tree labels are no keys, is kept and reported: what
// cannot be told apart from a live tree's is never deleted.
func (r *Runtime) sweep(ctx context.Context, u *unstructured.Unstructured, controllers map[string]bool) error {
	kind, err := podKindOf(u.GetLabels())
	if err != nil {
		return fmt.Errorf("reconcile orphans: Sandbox %s: %v; kept", u.GetName(), err)
	}
	name := u.GetName()
	switch kind.(type) {
	case controllerPod:
		if controllers[name] {
			return nil
		}
		if owned, err := r.controllerOwned(ctx, name); err != nil || owned {
			return err
		}
		release, err := r.lockPod(ctx, name)
		if err != nil {
			return err
		}
		defer release()
		if owned, err := r.controllerOwned(ctx, name); err != nil || owned {
			return err
		}
		s, err := decodeSandbox(u)
		if err != nil {
			return fmt.Errorf("reconcile orphans: decode Sandbox %s: %w", name, err)
		}
		if err := r.deleteFenced(ctx, s, "sandbox runtime: deleted an orphaned sandbox", "role", claim.RoleController); err != nil {
			return fmt.Errorf("reconcile orphans: %w", err)
		}
		return nil
	}
	issue, tree := u.GetLabels()[labelIssue], u.GetLabels()[labelTree]
	if !claim.IsIssueKey(issue) || !claim.IsIssueKey(tree) {
		return fmt.Errorf("reconcile orphans: Sandbox %s names no issue and tree (labels %s=%q, %s=%q); kept", name, labelIssue, issue, labelTree, tree)
	}
	if live, err := r.store.TreeLive(ctx, r.project, tree); err != nil {
		return fmt.Errorf("reconcile orphans: %w", err)
	} else if live {
		return nil
	}
	release, err := r.lockPod(ctx, name)
	if err != nil {
		return err
	}
	defer release()
	live, err := r.store.TreeLive(ctx, r.project, tree)
	if err != nil {
		return fmt.Errorf("reconcile orphans: %w", err)
	}
	if live {
		return nil
	}
	if home, err := r.store.IssueSandboxHome(ctx, r.project, issue); err != nil {
		return fmt.Errorf("reconcile orphans: %w", err)
	} else if home == tree {
		return nil
	}
	// Fenced to the uid and resourceVersion the decision read: a re-admission of this issue that
	// landed between the informer's snapshot and this turn relabelled the same Sandbox for its new
	// tree (ensureSandbox) and may already run a pod in it; the uid alone would not tell.
	s, err := decodeSandbox(u)
	if err != nil {
		return fmt.Errorf("reconcile orphans: decode Sandbox %s: %w", name, err)
	}
	if err := r.deleteFenced(ctx, s, "sandbox runtime: deleted an orphaned sandbox", "tree", tree); err != nil {
		return fmt.Errorf("reconcile orphans: %w", err)
	}
	return nil
}

// controllerOwned is whether the project's controller claim owns the controller Sandbox name as the
// store holds the claim now: the Sandbox carries the claim's name and the claim is not retired. The
// known set the sweep was handed was read before the sweep listed its Sandboxes, so a controller
// launched in between, its last write to the Sandbox done, is missing from it; the store is not.
func (r *Runtime) controllerOwned(ctx context.Context, name string) (bool, error) {
	token := claim.ControllerToken(r.project)
	if name != SandboxName(token) {
		return false, nil
	}
	unretired, err := r.store.ClaimUnretired(ctx, token)
	if err != nil {
		return false, fmt.Errorf("reconcile orphans: %w", err)
	}
	return unretired, nil
}

// deleteFenced deletes s once, fenced to the object the caller read, and
// forgets its launchers' credentials and keeps that this runtime's delete
// took it (noteTaken). Its caller holds the pod's launch turn.
// One already gone is gone; a conflict keeps its replacement for the next
// orphan sweep. Deletion is foreground, so a Sandbox and the volume it owns
// remain until garbage collection has removed the volume. The session-volume
// guard runs immediately before the same fence prevents a newer Sandbox from
// being reaped.
func (r *Runtime) deleteFenced(ctx context.Context, s *sandbox, msg string, attrs ...any) error {
	if err := r.guardSessionVolumeReap(ctx, s); err != nil {
		return err
	}
	// The pod this Sandbox owns goes with it — the orphan sweep's, a released controller claim's,
	// a repository cache's — so that end is the daemon's own (meanToEndPod).
	r.meanToEndPodOf(ctx, s, daemonDeletedAct)
	name, uid, version := s.Name, s.UID, s.ResourceVersion
	policy := metav1.DeletePropagationForeground
	fence := metav1.Preconditions{UID: &uid, ResourceVersion: &version}
	err := r.sandboxClient().Delete(ctx, name, metav1.DeleteOptions{PropagationPolicy: &policy, Preconditions: &fence})
	switch {
	case err == nil:
		r.forgetLauncherCredentials(s)
		r.noteTaken(name, sandboxTaken{uid: uid})
		r.log.Info(msg, append([]any{"sandbox", name, "uid", uid}, attrs...)...)
	case apierrors.IsNotFound(err):
		r.forgetLauncherCredentials(s)
		r.noteTaken(name, sandboxTaken{uid: uid})
	case apierrors.IsConflict(err):
		r.log.Info("sandbox runtime: kept a sandbox written since its delete was decided; the orphan sweep decides it again",
			append([]any{"sandbox", name, "uid", uid, "error", err}, attrs...)...)
	default:
		return fmt.Errorf("delete sandbox %s: %w", name, err)
	}
	return nil
}
