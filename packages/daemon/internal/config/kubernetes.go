package config

import (
	"cmp"
	"errors"
	"fmt"
	"net"
	"net/url"
	"os"
	"path"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"
	"unicode"

	"gopkg.in/yaml.v3"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	"k8s.io/apimachinery/pkg/util/validation"

	"github.com/sjawhar/legion/daemon/internal/claim"
	"github.com/sjawhar/legion/daemon/internal/ompsessions"
	"github.com/sjawhar/legion/daemon/internal/runtime"
	"github.com/sjawhar/legion/daemon/internal/shimwire"
	"github.com/sjawhar/legion/daemon/internal/workspace"
	"github.com/sjawhar/legion/daemon/internal/yamlerr"
)

// Kubernetes is the settled `runtime.kubernetes` block: where the Sandbox runtime runs its pods and
// what they carry. Every value is the file's own text (a path resolved against the file's
// directory); the daemon translates it into the runtime's options.
type Kubernetes struct {
	Namespace string
	// Image is the worker image, pinned by digest.
	Image string
	// StorageClass is the issue volumes' class; required, because the cluster has no default.
	StorageClass string
	// IssueVolume is each issue's volume's size, a Kubernetes quantity, one volume per issue (the
	// controller's pod owns one of its own); 50Gi when the file sets none.
	IssueVolume string
	// Kubeconfig is the credentials file the daemon's client reads; "" means in-cluster
	// credentials. Context names the context in it to use, "" for its current context.
	Kubeconfig string
	Context    string
	Scheduling Scheduling
	// Sandbox is `runtime.kubernetes.sandbox`, settled: the sandbox each issue pod and the
	// controller's pod run in (gVisor unless the file says otherwise), the issues whose pods run in
	// the other one, and where a microVM pod runs. It places the issue pods and the controller's pod
	// alone, the controller's by Type and never by CanaryIssues: the repository cache pods and the
	// image probe run in gVisor whatever it says.
	Sandbox SandboxConfig
	// Resources are the reservations of the two pods the daemon builds: every issue pod's, whose
	// one container runs all six workflow roles (runtime.kubernetes.resources.issue), and the
	// controller's, whose pod a daemon under `controller: daemon` launches
	// (runtime.kubernetes.resources.controller). After load both are filled field by field: the
	// file's value where it sets one, the daemon's default (DefaultResources) otherwise. CPU and
	// Memory are the container's limits; CPURequest and MemoryRequest its requests, each equal to
	// its limit unless the file sets a lower one. With every request equal to its limit, as the
	// defaults are, every Legion pod is Guaranteed and bursts past nothing; a request below its limit
	// makes that pod Burstable. EphemeralStorage bounds what the pod writes to the node's disk — its
	// container's root filesystem, which no volume backs, and each role's home overlay and
	// temporary directories on the role homes volume (the image's own content under the home
	// directory, whatever a recipe writes there or in /tmp; the issue's scratch, Go caches and each
	// role's state home are on the issue's volume) — since pods of unrelated trees share a node and
	// one pod filling the node's disk would put every pod on it under DiskPressure; a pod past its
	// limit is evicted, the offending issue's alone. EphemeralStorageRequest is what the scheduler
	// fits to the node's allocatable ephemeral storage (its root volume).
	Resources PodResources
	// controllerNamed is whether the file named runtime.kubernetes.resources.controller, an entry
	// setting no field included. readKubernetes sets it on the file's block, and the settled block
	// (resolveKubernetes copies the file's) carries it unchanged; resolveControllerLaunch reads the
	// file's to refuse the key under `controller: operator`.
	controllerNamed bool
	// Pod is what the operator adds to every pod (runtime.kubernetes.pod).
	Pod PodConfig
	// AgentSecrets is the secrets broker every pod is enrolled with (runtime.kubernetes.agent_secrets);
	// nil when the deployment enrolls none, in which case pods carry no token for it.
	AgentSecrets *AgentSecretsConfig
	// SessionStore is `runtime.kubernetes.session_store`, settled: where every pod's Oh My Pi keeps
	// its sessions. The database whose whole postgres:// URL the providers Secret key
	// `session_dsn_secret` holds under `postgres`; the Cloud SQL database `session_database` names,
	// which no password reaches, under `cloudsql-iam`: each pod signs in to it as itself, or, when
	// the block's optional `impersonate_service_account` names a Google service account, as that
	// account, which the pod impersonates with its own credentials or, when the block's optional
	// `writer_audience` is set too, with a token only its launcher reads. The key is required
	// under `runtime: kubernetes` and `pvc` is refused (readSessionStore), so the settled store
	// always keeps sessions in a database (InDatabase): no issue disk holds a session.
	SessionStore ompsessions.Store
	// Plugins is `runtime.kubernetes.plugins`: the exact pi-legion/pi-envoy pair a stale-plugin
	// relaunch installs into a kept pod, when the file names one. Nil when the file sets none and
	// PluginsFromBinary is false: the daemon then knows no plugin source
	// (LEGION-164's degraded mode). main fills this from the release's linked pair (cmd/legion's
	// piLegionVersion/piEnvoyVersion) when the file sets none and the binary links one, and sets
	// PluginsFromBinary so the daemon reports where the pair came from; the loader itself never
	// does either.
	Plugins *PluginsConfig
	// PluginsFromBinary is whether Plugins was filled from the binary's linked pair rather than
	// read from the file; false while Plugins holds the file's own setting or is nil.
	PluginsFromBinary bool
	// Setup is `runtime.kubernetes.setup`: the argv every role runs before each start
	// of its Oh My Pi, after a stale-plugin relaunch's install and with the environment and working
	// directory Oh My Pi gets; Oh My Pi starts only once it exits 0. Nil when the file sets none.
	Setup []string
	// RepositoryCache is `runtime.kubernetes.repository_cache`, settled: the file's members where it
	// sets them and the defaults (DefaultRepositoryCache) for the rest, field by field.
	RepositoryCache RepositoryCacheConfig
	// TestPostgres is `runtime.kubernetes.test_postgres`: every issue pod serves its own
	// PostgreSQL for tests, started by the roles container's launcher and named to every role of
	// the pod as LEGION_TEST_PG_DSN, so no agent points a test at the deployment's own databases.
	// False when the file sets none. It needs an image carrying /usr/local/bin/legion-testpg.
	TestPostgres bool
	// TestPostgresDisk is `runtime.kubernetes.test_postgres_disk`: the size, a Kubernetes quantity
	// as the file wrote it, of a disk of its own that every issue pod running the test database
	// keeps the cluster on, "" when the file sets none. The disk is a generic ephemeral volume on
	// the issue disk's StorageClass, made with the pod and deleted with it, in place of the
	// `testpg` emptyDir: the kubelet counts a pod's emptyDir volumes against its ephemeral-storage
	// limit and not a volume a claim provides, so a test database that fills its disk can no
	// longer get its pod evicted. It requires TestPostgres. A pod created after the
	// key is set gets the disk, and a running pod keeps its emptyDir until it is replaced: the
	// size is no part of the shape the daemon compares a running pod with (sandbox's
	// podShapeRecord), so setting the key opens no update round.
	TestPostgresDisk string
	// IdleRelease is `runtime.kubernetes.idle_release`, settled: how long an issue pod with no
	// turn in progress and no turn due is kept before the daemon releases it, and how long after
	// a release the backstop wakes the phase worker of the pod whose phase is open and that gets
	// a backstop by the backstop's rule: it owes that phase, or it is of one of the two kinds
	// dispatch://INFRA-2746 R1 excepts (internal/daemon's getsBackstop). For an issue the daemon
	// records as waiting on another issue (record.Issue.ReleasedForWaitAt), the backstop wakes
	// the pod only workflow.WaitSilenceBound, 24 hours, after it was armed
	// (pod_wake_backstops.armed_at; workflow's backstopWaits, internal/daemon's
	// fireDueBackstops), in place of `backstop_minutes`, until the issue takes an admission slot
	// again. Both defaults apply when the file sets no block, so release is on for every
	// Kubernetes deployment; `idle_minutes: 0` turns it off.
	IdleRelease IdleReleaseConfig
	// MemoryGuard is `runtime.kubernetes.memory_guard`, settled: what the memory guard in each
	// issue pod's launcher process, and in the launcher of the project controller's pod, runs by.
	// Every default applies when the file sets no block, so the guard is on for every Kubernetes
	// deployment, as idle release is; a kind's `enabled: false` turns it off for that kind's pods,
	// whose launchers are then handed no settings at all (sandbox.Options.MemoryGuard nil for an
	// issue pod, sandbox.Options.ControllerMemoryGuard nil for the controller's).
	MemoryGuard MemoryGuardConfig
	// VolumeTrim is `runtime.kubernetes.volume_trim`, settled: what the cache trimmer in each
	// issue pod's launcher process runs by, deleting the oldest entries of the four cache roots
	// when the volume reaches a size mark. Every default applies when the file sets no block, so
	// the trimmer is on for every Kubernetes deployment, as idle release is; `enabled: false`
	// turns it off, and the pod's launcher is then handed no settings at all
	// (sandbox.Options.VolumeTrim nil), on which its trimmer reads and deletes nothing.
	VolumeTrim VolumeTrimConfig
}

// RepositoryCacheConfig is `runtime.kubernetes.repository_cache`: the volume each repository's
// cache owns (a Kubernetes quantity), how many minutes between its fetches from GitHub, how many
// hours the cache of a repository no live record names is kept before the orphan sweep
// deletes it with its volume, and its one container's reservation, in a role's shape and settled as
// a role's: cpu and memory limits, each requested in full unless a lower request is set, and its
// ephemeral storage a limit over a request.
type RepositoryCacheConfig struct {
	Volume         string
	RefreshMinutes int
	RetainHours    int
	Resources      Reservation
	// Bucket is `bucket`: the Cloud Storage bucket each cache keeps the packs it serves in, which
	// an issue pod's provision downloads through the short-lived signed addresses its cache gives it.
	// ServiceAccount is `service_account`: the Kubernetes ServiceAccount the cache pods alone run
	// as, the one the bucket's grant goes to. The two are set together or not at all, and "" for
	// both, the default, is off: each cache pod then runs as runtime.kubernetes.pod.service_account,
	// as every issue pod does, and the controller's pod too where controller_service_account is
	// unset, and serves /tar alone. ServiceAccount is never the account every issue pod runs as nor
	// the controller's own (readCacheBucket), so no issue pod and no controller pod holds the
	// bucket's grant.
	Bucket         string
	ServiceAccount string
}

// defaultRepositoryCache is the cache when the file sets none of it: a 20Gi volume, enough for one
// repository's bare clone and sized on its own rather than against an issue's volume, fetched
// every ten minutes, kept a week after no live record names its repository; one CPU and 4Gi,
// each requested in full, for a process whose daily `git repack -a -d` of a large repository wants
// the memory, and the roles' 1Gi request over a 2Gi limit on the node's disk, since the clone lives
// on the volume.
var defaultRepositoryCache = RepositoryCacheConfig{
	Volume: "20Gi", RefreshMinutes: 10, RetainHours: 168,
	Resources: Reservation{CPU: "1", CPURequest: "1", Memory: "4Gi", MemoryRequest: "4Gi", EphemeralStorage: "2Gi", EphemeralStorageRequest: "1Gi"},
}

// DefaultRepositoryCache is the repository cache's settled configuration when the file sets none.
func DefaultRepositoryCache() RepositoryCacheConfig { return defaultRepositoryCache }

// IdleReleaseConfig is `runtime.kubernetes.idle_release`: the idle period an issue pod must pass
// with no turn in progress and no turn due before the daemon suspends each live claim with the
// source `released` and deletes the pod, its disk and its Sandbox (IdleMinutes), and how long
// after that release the backstop wakes (BackstopMinutes) the phase worker of the pod whose phase
// is open and that gets a backstop by the backstop's rule: it owes that phase, or it is of one of
// the two kinds dispatch://INFRA-2746 R1 excepts (internal/daemon's getsBackstop). The backstop
// stands in for a wait that raises no event of its own. For an issue the daemon records as waiting
// on another issue (record.Issue.ReleasedForWaitAt), the backstop wakes the pod only
// workflow.WaitSilenceBound, 24 hours, after it was armed (pod_wake_backstops.armed_at;
// workflow's backstopWaits, internal/daemon's fireDueBackstops), in place of BackstopMinutes,
// until the issue takes an admission slot again. A release saves nothing of the workspace: the
// workspace check holds a pod whose workspace holds work that no branch or tag on origin holds.
// IdleMinutes zero turns release off, and the deployment's pods then live from an issue's first
// role start to its close.
type IdleReleaseConfig struct {
	IdleMinutes     int
	BackstopMinutes int
}

// Releases is whether the deployment releases idle pods at all: false while idle_minutes is 0.
func (c IdleReleaseConfig) Releases() bool { return c.IdleMinutes > 0 }

// Idle is the idle period as a duration, zero while release is off.
func (c IdleReleaseConfig) Idle() time.Duration { return time.Duration(c.IdleMinutes) * time.Minute }

// Backstop is the wait between a release and the backstop wake of a phase worker whose phase is
// open.
func (c IdleReleaseConfig) Backstop() time.Duration {
	return time.Duration(c.BackstopMinutes) * time.Minute
}

// defaultIdleRelease is the release when the file sets none of it: a pod quiet for ten minutes is
// released, and the backstop wakes an open phase's worker an hour after that. Every deployment on
// a cluster that charges for a pod's requests pays for an idle pod, so the defaults are on.
var defaultIdleRelease = IdleReleaseConfig{IdleMinutes: 10, BackstopMinutes: 60}

// DefaultIdleRelease is the idle release's settled configuration when the file sets none.
func DefaultIdleRelease() IdleReleaseConfig { return defaultIdleRelease }

// MemoryGuardConfig is `runtime.kubernetes.memory_guard`: the memory guard's settings, by the
// kind of pod a launcher's guard runs in. IssuePods is every issue pod's; ControllerPod is the
// project controller's pod's, the one a daemon under `controller: daemon` launches, whose launcher
// runs the guard as PID 1 of the controller's container in gVisor (INFRA-3531), and in a microVM
// the guest watch in its place, which no kind's settings reach (INFRA-4567). Each kind is settled
// from its own block alone, so a value written under one never moves the other.
type MemoryGuardConfig struct {
	IssuePods     MemoryGuardPodConfig
	ControllerPod MemoryGuardPodConfig
	// IssuePodsActPercentSet is whether the file sets `issue_pods.act_percent`, which the daemon
	// hands the runtime (sandbox.Options.IssuePodsActPercentSet). Where it does, every issue pod
	// launcher is sent IssuePods.ActPercent, so a deployment's value reaches each one; where it
	// does not, an issue pod launcher whose hello does not say that its guard acts again after a
	// give-up (shimwire.LauncherHello.ActsAfterGiveUp) is sent IssuePods' other settings at
	// shimwire.MemoryGuardIssueEarlierActDefault, 85: such a guard reads nothing after a give-up
	// while the reading stays at or above the mark, where at 75 a busy pod rests. The loader
	// settles it from issue_pods' block alone (readMemoryGuard), and no key names it. The
	// controller pod's launcher is sent ControllerPod whatever its hello says.
	IssuePodsActPercentSet bool
}

// MemoryGuardPodConfig is one kind of pod's memory guard: whether it runs at all, and the four
// numbers it runs by (shimwire.LauncherMemoryGuard, which a launcher is handed on the answer to
// its hello). The guard reads the pod's anonymous memory every IntervalMilliseconds; at
// ActPercent of the container's memory limit it ends, of the processes it may end, the process
// that grew the most over its last few reads, else the largest one it has read at most once in its
// last two readings near the limit, else the one that grew the most since the guard's first kill
// while the reading stays near the limit, else the largest, a fork that still runs its parent's
// program counted by what it holds over its parent, where those processes hold at least
// FloorPercent of the limit between them, and at or above the urgent share, halfway from
// ActPercent to the limit, every other process that grew over its last few reads at the same
// reading and, where a process it may end is not new to its stay near the limit, every other one
// new to it that holds memory of its own; after the kills of a reading it ends no other until
// every killed process has exited or WaitSeconds has passed, and it gives the rise up once
// WaitSeconds has passed with the reading not fallen and nothing it may end grown since the kills.
// With Enabled false the daemon hands the launchers no settings: each guard runs at its defaults
// from its launcher's start, as it does while no daemon has answered, and turns off at its
// launcher's first acknowledgement, after which it ends nothing and the pod's memory is bounded by
// the kernel's kill of the whole container alone.
type MemoryGuardPodConfig struct {
	Enabled              bool
	ActPercent           int
	FloorPercent         int
	WaitSeconds          int
	IntervalMilliseconds int
}

// DefaultMemoryGuard is the memory guard's settled configuration when the file sets none: on for
// issue pods and for the controller's pod alike, each at the wire's own defaults rather than copies
// of them. Issue pods act at shimwire.MemoryGuardIssueActDefault, 75% of the limit, and the
// controller's pod at shimwire.MemoryGuardControllerActDefault, 85%, with its own wait after a
// kill, shimwire.MemoryGuardControllerWaitDefault (R4 of INFRA-3531); the floor and the interval of
// both, and the wait of issue pods, are the wire's other defaults. Issue pods act lower because the
// readings of gVisor issue pods put every kill point above 75% of the limit, and a stopped command
// costs one command where a whole-pod kill costs every role's turn. A deployment that sets
// `issue_pods.act_percent` keeps its own value, as a project whose pods have a larger limit, and
// lose more room at 75% than they need, may. Those are also what each kind's launcher's guard runs
// by before any acknowledgement reaches it (memoryguard.Defaults, memoryguard.ControllerDefaults
// and, for the controller's pod in the launcher's roles-dir form,
// memoryguard.ControllerRolesDirStart, an issue pod's wait with the controller's act share), so the
// one change a measurement may make to a default moves both the launcher's start and every
// deployment's setting. The defaults set no act share (IssuePodsActPercentSet false), so an issue
// pod launcher whose hello does not say that its guard acts again after a give-up is sent
// shimwire.MemoryGuardIssueEarlierActDefault, 85, which is no launcher's start.
func DefaultMemoryGuard() MemoryGuardConfig {
	issue := MemoryGuardPodConfig{
		Enabled:              true,
		ActPercent:           shimwire.MemoryGuardIssueActDefault,
		FloorPercent:         shimwire.MemoryGuardFloorDefault,
		WaitSeconds:          shimwire.MemoryGuardWaitDefault,
		IntervalMilliseconds: shimwire.MemoryGuardIntervalDefault,
	}
	controller := issue
	controller.ActPercent = shimwire.MemoryGuardControllerActDefault
	controller.WaitSeconds = shimwire.MemoryGuardControllerWaitDefault
	return MemoryGuardConfig{IssuePods: issue, ControllerPod: controller}
}

// VolumeTrimConfig is `runtime.kubernetes.volume_trim`: what the cache trimmer in each issue
// pod's launcher process runs by. The trimmer reads the pod's volume every IntervalSeconds,
// sweeps the four cache roots once the used fraction reaches HighPercent, deletes only entries in
// which nothing was modified for MinAgeMinutes, and stops deleting at the first reading at or
// below LowPercent, if nothing stops it sooner (shimwire.LauncherVolumeTrim, which the launcher
// is handed on the answer to its hello). Enabled false hands the launcher no settings, on which
// its trimmer reads and deletes nothing, and an issue volume then fills as it did before this
// work.
type VolumeTrimConfig struct {
	Enabled         bool
	HighPercent     int
	LowPercent      int
	MinAgeMinutes   int
	IntervalSeconds int
}

// defaultVolumeTrim is the trimmer when the file sets none of it: a sweep at 85% of the issue
// volume down to 70%, deleting nothing modified inside the last quarter hour, looking every
// minute. Every deployment's issue volume is a fixed size whose caches grow with the issue's
// work, so the defaults are on, as idle release's are (defaultIdleRelease).
var defaultVolumeTrim = VolumeTrimConfig{Enabled: true, HighPercent: 85, LowPercent: 70, MinAgeMinutes: 15, IntervalSeconds: 60}

// DefaultVolumeTrim is the cache trimmer's settled configuration when the file sets none.
func DefaultVolumeTrim() VolumeTrimConfig { return defaultVolumeTrim }

// PluginsConfig is `runtime.kubernetes.plugins`: the pi-legion and pi-envoy sources a
// stale-plugin relaunch installs, each an exact semver version, an absolute tarball path, or an
// http(s) URL the pod can read — never an npm dist-tag or a range, since the pair must be one
// release's exact versions.
type PluginsConfig struct {
	PiLegion, PiEnvoy string
}

// Scheduling is where the pods may run on the cluster's general nodes, which they share: the node
// labels every pod selects, the taints it tolerates and its priority class.
type Scheduling struct {
	NodeSelector  map[string]string
	Tolerations   []Toleration
	PriorityClass string
}

// Toleration is one `scheduling.tolerations` entry. Value is "" under operator Exists.
type Toleration struct{ Key, Operator, Value, Effect string }

// SandboxType is the sandbox an issue pod or the project controller's pod runs in.
type SandboxType string

const (
	// SandboxGVisor is gVisor, the sandbox of every issue pod a file names no other for, and of the
	// controller's pod where Type is not microvm.
	SandboxGVisor SandboxType = "gvisor"
	// SandboxMicroVM is a GKE Sandbox microVM, on a node of the ComputeClass MicroVMConfig names.
	SandboxMicroVM SandboxType = "microvm"
)

// SandboxConfig is `runtime.kubernetes.sandbox`, settled. One daemon serves one project, so it is
// that project's.
type SandboxConfig struct {
	// Type is the sandbox of the project's issue pods and of its controller's pod: SandboxGVisor
	// when the file names none.
	Type SandboxType
	// CanaryIssues are the issue keys whose pods run in the sandbox Type does not name, each once
	// and in the file's order; nil when the file names none. They name issues, so they never move
	// the controller's pod.
	CanaryIssues []string
	// MicroVM is where a microVM pod runs, its disk and its metadata endpoint; nil when the file
	// names no `microvm` block. The loader requires one, with its ComputeClass, while any issue
	// pod runs in a microVM (AnyMicroVM). A block while none does is kept and does nothing, so a
	// revert that empties the canary list may leave the block's lines in place.
	MicroVM *MicroVMConfig
}

// MicroVMConfig is `runtime.kubernetes.sandbox.microvm`.
type MicroVMConfig struct {
	// ComputeClass is the GKE ComputeClass whose nodes run the microVM pods. It is "" only in a
	// block no issue pod uses.
	ComputeClass string
	// RuntimeClass is `microvm.runtime_class`: the RuntimeClass every microVM pod runs under, an
	// issue's and the controller's; defaultMicroVMRuntimeClass, GKE Sandbox's own, when the file
	// sets none. A gVisor pod runs under gVisor's whatever this says.
	RuntimeClass string
	// DefaultMemory is `microvm.default_memory`: the guest memory, in MiB, that every microVM pod
	// asks its Kata hypervisor for by the annotation io.katacontainers.config.hypervisor.default_memory;
	// defaultMicroVMMemory when the file sets none. A gVisor pod carries no such annotation.
	DefaultMemory int
	// StorageClass is the class of a microVM issue pod's workspace volume: the file's
	// `microvm.storage_class`, else Kubernetes.StorageClass, which the loader fills in. The
	// controller's disk stays on Kubernetes.StorageClass in either sandbox.
	StorageClass string
	// KeepVolume is `microvm.keep_volume`: when true, each microVM issue pod's workspace volume is
	// a claim that the issue's Sandbox owns. The claim stays through the pod's ends and the
	// issue's idle releases, and Kubernetes deletes it with the Sandbox. False when the file sets
	// none. It applies to a microVM issue pod alone: a gVisor pod and the controller's pod ignore it.
	KeepVolume bool
	// Metadata is the metadata endpoint a microVM pod's launcher serves on the pod itself; nil
	// when the file names none.
	Metadata *MetadataConfig
}

// MetadataConfig is `runtime.kubernetes.sandbox.microvm.metadata`: the cluster's Workload Identity
// pool (`<PROJECT_ID>.svc.id.goog`) and its identity provider
// (`https://container.googleapis.com/v1/projects/<PROJECT_ID>/locations/<LOCATION>/clusters/<CLUSTER>`),
// which a microVM pod's launcher needs to exchange the pod's own token for a Google one.
type MetadataConfig struct {
	WorkloadPool     string
	IdentityProvider string
}

// AnyMicroVM reports whether a pod may run in a microVM: Type is microvm, under which the
// controller's pod runs in one and so does every issue pod CanaryIssues does not name, or
// CanaryIssues names an issue, whose pod then runs in a microVM on a gVisor project.
func (c SandboxConfig) AnyMicroVM() bool {
	return c.Type == SandboxMicroVM || len(c.CanaryIssues) > 0
}

// PodResources are the reservations of the two pods the daemon builds, each a whole pod's: an
// issue pod's roles container and workspace-init carry Issue, and the controller's pod's one
// container carries Controller.
type PodResources struct {
	Issue, Controller Reservation
}

// Reservation is one pod's reservation, each a Kubernetes quantity: the cpu and memory limits
// every container of the pod carries (CPU, Memory) and its cpu and memory requests (CPURequest,
// MemoryRequest, each at most its limit and equal to it unless the file sets a lower one), and the
// ephemeral storage it carries as a limit (EphemeralStorage) and as a request
// (EphemeralStorageRequest, at most the limit). The repository cache's one container carries one
// too (RepositoryCacheConfig.Resources). "" is unset only while the file is read; the settled block
// holds every field (DefaultResources fills what the file leaves out, and a request the file leaves
// out takes the file's limit where it set one, else the default's request: settledRequest).
type Reservation struct {
	CPU, CPURequest, Memory, MemoryRequest, EphemeralStorage, EphemeralStorageRequest string
}

// Reserved reports whether the pod reserves its CPU and memory and is bounded in both: CPU and
// Memory each set, each the container's limit, with a request the loader settles beside it. It is
// the resource-limits capability's measure (capabilities.Deployment.UnreservedPods); a settled
// Kubernetes block holds both pods reserved, since DefaultResources fills what the file leaves out,
// and only a Kubernetes value built without the loader (a test's) can report one unreserved.
func (r Reservation) Reserved() bool {
	return r.CPU != "" && r.Memory != ""
}

// Burstable reports whether the settled reservation requests less cpu or memory than its limit,
// which makes the pod holding it Burstable rather than Guaranteed. It reads quantities, so 1 and
// 1000m are one value. Every field it reads is a quantity the loader settled (Reserved holds first
// for the caller), so a value that is no quantity panics rather than reading as Guaranteed.
func (r Reservation) Burstable() bool {
	return below(r.CPURequest, r.CPU) || below(r.MemoryRequest, r.Memory)
}

// below reports whether request is a smaller quantity than limit.
func below(request, limit string) bool {
	requested, limited := resource.MustParse(request), resource.MustParse(limit)
	return requested.Cmp(limited) < 0
}

// defaultResources is the two pods' reservations when the file sets none. An issue pod gets 2 CPU
// and 8Gi, each requested in full, over an 80Gi disk limit and a 6Gi disk request: the size
// INFRA's issue pods have run at since dispatch://INFRA-3504's roll (read 2026-11-25), with the
// route and the guidance that take builds and whole test suites out of the pod in place
// (dispatch://INFRA-1115, R1 to R4). Under gVisor every process of a pod uses whatever the pod has
// free, so the pod's peak must fit its one number: an INFRA issue pod that still ran its own
// builds, measured at 1-minute resolution, used its whole 19Gi for minutes while its reviewer ran
// a review (2026-10-21). The disk limit bounds what the pod writes to the node's disk; the
// request, which the scheduler fits to the node's allocatable ephemeral storage — its root volume,
// which nobody has sized for these pods — binds scheduling to little. An operator who knows the
// root volume raises the request so the scheduler reserves disk; GKE Autopilot admits no main
// container requesting more than 10Gi of it and clamps each container's limit to its request, so a
// deployment there sets both to at most 10Gi. The controller, which runs alone in its pod, gets a
// pod of its own size. The image probe pod takes none of these: its own fixed 500m and 1Gi
// (internal/daemon/kubernetes.go, probeReservation), since it starts one Oh My Pi at a time and
// runs no lane, and a probe sized as a pod could not boot on a full pool.
var defaultResources = PodResources{
	Issue:      Reservation{CPU: "2", CPURequest: "2", Memory: "8Gi", MemoryRequest: "8Gi", EphemeralStorage: "80Gi", EphemeralStorageRequest: "6Gi"},
	Controller: Reservation{CPU: "1", CPURequest: "1", Memory: "4Gi", MemoryRequest: "4Gi", EphemeralStorage: "10Gi", EphemeralStorageRequest: "1Gi"},
}

// DefaultResources is both pods' default reservation: what Kubernetes.Resources holds when
// runtime.kubernetes.resources is absent.
func DefaultResources() PodResources {
	return defaultResources
}

// PodConfig is `runtime.kubernetes.pod`, what the operator adds to every pod Legion runs, the image
// probe's included, in the API's own types: variables and volume mounts for the agent's container,
// the volumes they mount (each a Secret, a ConfigMap, a projection of ServiceAccount tokens,
// Secrets, and ConfigMaps, a PersistentVolumeClaim, or an NFS export), the ServiceAccount the pods
// run as, and the one the daemon-launched controller's pod runs as in its place when the file names
// one (controller_service_account, which only `controller: daemon` reads). It passes through as
// written: the loader refuses a shape no pod could carry, the Sandbox runtime a name or path of
// Legion's own or the worker image's (sandbox.CheckPod), and the API server the rest when it
// creates the image probe's pod at boot, which carries all of it but controller_service_account:
// that pod runs as service_account (sandbox's probeManifest), so the API server would first read
// the controller's account at the controller's launch, and the loader checks that name itself
// (readPod). Its fields are sandbox.Pod's, one for one, since the daemon converts the one into the
// other.
type PodConfig struct {
	Env                      map[string]string
	Volumes                  []corev1.Volume
	VolumeMounts             []corev1.VolumeMount
	ServiceAccount           string
	ControllerServiceAccount string
}

const (
	kubernetesKey      = "runtime.kubernetes"
	podKey             = kubernetesKey + ".pod"
	defaultIssueVolume = "50Gi"
	// poolLabel is the node label of the retired Legion pool, which set Legion's pods apart from
	// the cluster's general nodes. Legion's pods share those nodes, so a selector may not name it.
	poolLabel = "legion.dev/pool"
)

// imageDigestRef is a reference pinned by digest: the daemon must know exactly which image it
// probed.
var imageDigestRef = regexp.MustCompile(`^[^@\s]+@sha256:[0-9a-f]{64}$`)

// AgentSecretsConfig is `runtime.kubernetes.agent_secrets`: the broker's base URL; the path of the
// daemon's own projected ServiceAccount token for the broker's audience (token_file), which the
// daemon logs in with at boot and again before each launcher credential expires, reading the file
// each time so the kubelet's rotation is picked up (no person approves the login, and the key it
// wins lives only in process memory); the audience of the projected token every pod carries for
// the broker; and that pod token's lifetime. The audience defaults to Cipher's own
// (`cipher`) and the lifetime to 3600 s, the most the cluster's admission policy admits for a
// Legion worker token; the API server issues none under 600. ExchangeAudience is the audience of a
// second projected token every enrolled pod carries, the identity the broker's exchange trades for
// a broker token (`BROKER_EXCHANGE_K8S_AUDIENCE`); empty, no pod carries one.
type AgentSecretsConfig struct {
	URL                string
	TokenFile          string
	Audience           string
	TokenExpirySeconds int
	ExchangeAudience   string
}

// DefaultAgentSecretsAudience is the audience an agent_secrets block that names none settles on,
// Cipher's; the key table prints it as the block's default.
const DefaultAgentSecretsAudience = "cipher"

const (
	agentSecretsKey           = kubernetesKey + ".agent_secrets"
	defaultTokenExpirySeconds = 3600
	minTokenExpirySeconds     = 600
	maxTokenExpirySeconds     = 3600
)

// readAgentSecrets reads `runtime.kubernetes.agent_secrets`: nil when absent, every member checked.
// An exchange_audience that is the audience itself is refused naming the value only where it has
// an audience's shape (audienceShape), and the two keys alone otherwise.
func readAgentSecrets(value *yaml.Node) (*AgentSecretsConfig, error) {
	if value == nil {
		return nil, nil
	}
	if value.Kind != yaml.MappingNode {
		return nil, fmt.Errorf("%s must be a mapping", agentSecretsKey)
	}
	fields, err := describedMembers(value, agentSecretsKey, agentSecretsKey)
	if err != nil {
		return nil, err
	}
	if fields["operator"] != nil {
		return nil, fmt.Errorf("%s.operator was removed (LEGION-664): the daemon logs in with its own ServiceAccount token (token_file), which no person approves, so it names no approver; delete the key", agentSecretsKey)
	}
	block := &AgentSecretsConfig{Audience: DefaultAgentSecretsAudience, TokenExpirySeconds: defaultTokenExpirySeconds}
	if block.URL, err = requiredString(fields["url"], agentSecretsKey+".url", ""); err != nil {
		return nil, err
	}
	u, err := url.Parse(block.URL)
	if err != nil || !u.IsAbs() || u.Host == "" || (u.Path != "" && u.Path != "/") || u.RawQuery != "" || u.Fragment != "" || u.User != nil {
		// Not echoed: the refused parts (a user, a password, a query, a fragment, or a value
		// that does not parse) are where a credential would be.
		return nil, fmt.Errorf("%s.url must be an absolute URL with no path, query, fragment or user (not echoed)", agentSecretsKey)
	}
	if err := refuseNonASCIIHost(agentSecretsKey+".url host", u); err != nil {
		return nil, err
	}
	// Not echoed either: the URL refused here fits no grammar of the key, and what stands as its
	// host can be a token pasted after the scheme.
	if u.Scheme != "https" && !(u.Scheme == "http" && IsLoopbackHost(u.Hostname())) {
		return nil, fmt.Errorf("%s.url must use https unless the host is a loopback address", agentSecretsKey)
	}
	block.URL = strings.TrimSuffix(block.URL, "/")
	if block.TokenFile, err = requiredString(fields["token_file"], agentSecretsKey+".token_file", ""); err != nil {
		return nil, err
	}
	// The path is not quoted: a token pasted where its path goes would print.
	if !path.IsAbs(block.TokenFile) {
		return nil, fmt.Errorf("%s.token_file must be an absolute path", agentSecretsKey)
	}
	if audience, err := optionalString(fields["audience"], agentSecretsKey+".audience"); err != nil {
		return nil, err
	} else if audience != "" {
		block.Audience = audience
	}
	if fields["token_expiry_seconds"] != nil {
		expiry, err := readInt(fields["token_expiry_seconds"], agentSecretsKey+".token_expiry_seconds")
		if err != nil {
			return nil, err
		}
		if expiry == nil || *expiry < minTokenExpirySeconds || *expiry > maxTokenExpirySeconds {
			return nil, fmt.Errorf("%s.token_expiry_seconds must be between %d and %d", agentSecretsKey, minTokenExpirySeconds, maxTokenExpirySeconds)
		}
		block.TokenExpirySeconds = *expiry
	}
	exchange, err := optionalString(fields["exchange_audience"], agentSecretsKey+".exchange_audience")
	if err != nil {
		return nil, err
	}
	if exchange == block.Audience {
		// The cluster admits one projected volume per audience, and the broker verifies the
		// enrollment's token and the exchange's at different routes, each against its own audience.
		if !audienceShape(exchange) {
			return nil, fmt.Errorf("%s.exchange_audience must differ from %s.audience (the two are one value)", agentSecretsKey, agentSecretsKey)
		}
		return nil, fmt.Errorf("%s.exchange_audience must differ from %s.audience (both %s)", agentSecretsKey, agentSecretsKey, exchange)
	}
	block.ExchangeAudience = exchange
	return block, nil
}

// audienceShape reports whether a refusal may name audience, a token audience the file writes
// where the reader holds it to no grammar (agent_secrets' audience and exchange_audience) or the
// metadata's workload_pool a broker audience repeats (checkSandboxAgainstTheBlock), as
// written: one of a key's shape (keyShape, as the default audience `cipher` has), a Workload
// Identity pool whose project, the part before `.svc.id.goog`, is a project id
// (gcpProjectID) holding no token's run (tokenShaped), or a session database writer audience
// whose pool id and provider id hold none (writerAudienceNamed). Any other audience can be a token
// pasted where the audience goes; that includes one the pool's grammar (workloadPool) still takes,
// since that grammar takes any character but `/`, `?`, `#` and white space before the suffix, a
// token of mixed case among them. Only the choice to print narrows: workloadPool stays the grammar
// the block's metadata.workload_pool is held to.
func audienceShape(audience string) bool {
	project, pool := strings.CutSuffix(audience, ".svc.id.goog")
	return keyShape(audience) || (pool && gcpProjectID.MatchString(project) && !tokenShaped(project)) || writerAudienceNamed(audience)
}

// writerAudienceNamed reports whether a refusal may name audience as written where it is a
// session database writer audience (ompsessions.WriterAudienceIDs): its pool id and its provider
// id, the two parts a deployment names, hold no token's run (tokenShaped). Each id's grammar,
// 4 to 32 characters of [a-z0-9-], takes a lower-case token, so the grammar alone
// (ompsessions.ValidWriterAudience) is no reason to print it. The project number is left out of
// the check: it is Google's, a run of digits in every real audience. Only the choice to print
// narrows: ValidWriterAudience stays the rule a writer audience is held to.
func writerAudienceNamed(audience string) bool {
	pool, provider, writer := ompsessions.WriterAudienceIDs(audience)
	return writer && !tokenShaped(pool) && !tokenShaped(provider)
}

// gcpProjectID is a Google Cloud project's id: a lower-case letter, then lower-case letters,
// digits and "-", 6 to 30 characters in all, not ending in "-".
var gcpProjectID = regexp.MustCompile(`^[a-z][a-z0-9-]{4,28}[a-z0-9]$`)

// pluginsKey is `runtime.kubernetes.plugins`'s own key.
const pluginsKey = kubernetesKey + ".plugins"

// pluginVersion is an exact semver version, optionally with a prerelease or build suffix
// (9.7.0, 9.7.0-beta.1, 9.7.0+linux): never an npm dist-tag (latest) or a range (^9, 9.x, ~9.6),
// since the pair a stale-plugin relaunch installs must be one release's exact versions.
var pluginVersion = regexp.MustCompile(`^[0-9]+\.[0-9]+\.[0-9]+(?:-[0-9A-Za-z.-]+)?(?:\+[0-9A-Za-z.-]+)?$`)

// readPlugins reads `runtime.kubernetes.plugins`: nil when absent. Both pi_legion and pi_envoy are
// required once the block is present — a half block is refused naming the missing key, since a
// relaunch installs the pair together or not at all.
func readPlugins(value *yaml.Node) (*PluginsConfig, error) {
	if value == nil {
		return nil, nil
	}
	if value.Kind != yaml.MappingNode {
		return nil, fmt.Errorf("%s must be a mapping", pluginsKey)
	}
	fields, err := describedMembers(value, pluginsKey, pluginsKey)
	if err != nil {
		return nil, err
	}
	block := &PluginsConfig{}
	if block.PiLegion, err = readPluginSource(fields["pi_legion"], pluginsKey+".pi_legion"); err != nil {
		return nil, err
	}
	if block.PiEnvoy, err = readPluginSource(fields["pi_envoy"], pluginsKey+".pi_envoy"); err != nil {
		return nil, err
	}
	return block, nil
}

// readPluginSource is one key of `runtime.kubernetes.plugins`: an exact version, an absolute
// tarball path, or an http(s) URL the pod can read, returned in the canonical form the install
// uses — url.Parse lowercases a URL's scheme, so `HTTPS://cache/pi-legion.tgz` is stored as
// `https://cache/pi-legion.tgz`, the form bunSpec (internal/runtime/sandbox/plugins.go) and the
// install it renders for agree on. A dist-tag or a range (an npm range such as `latest`, `^9`,
// `9.x`, `~9.6`) is refused naming the key and that the pair must be one release's exact versions;
// a source beginning with `//` is refused by the same message an http(s) URL with no host gets
// (`https:///x.tgz`, `http:/cache/x.tgz` — the one slash u.Parse still calls absolute) — neither
// names a host bun can fetch a tarball from.
func readPluginSource(value *yaml.Node, key string) (string, error) {
	source, err := requiredString(value, key, "")
	if err != nil {
		return "", err
	}
	noHost := fmt.Errorf("%s names no host bun can fetch a tarball from", key)
	if strings.HasPrefix(source, "//") {
		return "", noHost
	}
	if path.IsAbs(source) {
		return source, nil
	}
	if u, err := url.Parse(source); err == nil && u.IsAbs() && (u.Scheme == "http" || u.Scheme == "https") {
		if u.Host == "" {
			return "", noHost
		}
		if why := pluginUserinfoPastHost(u); why != "" {
			return "", fmt.Errorf("%s cannot be read: %s", key, why)
		}
		return u.String(), nil
	}
	if !pluginVersion.MatchString(source) {
		// It quotes nothing of the source: a bare token pasted into the version slot is a word with
		// none of "/", ":", "@", "?" or "#", and `legion stop` prints this refusal as it is.
		return "", fmt.Errorf("%s must be an exact version (N.N.N), an absolute tarball path, or an http(s) URL — never an npm dist-tag or a range: the pair must be one release's exact versions", key)
	}
	return source, nil
}

// pluginUserinfoPastHost is why u, a plugin source's http(s) URL, is refused for an "@" after its
// host, or "" when it holds none: in its query or its fragment, or in any path segment but the
// plugins' own scope (runtime.PluginScope). That is where a token holding a "/", "?" or "#"
// written as the user lands (`https://<head>/<tail>@cache/x.tgz` parses with <head> as the host),
// and where one ending in "/" leaves a segment that opens with "@" (`https://<head>/@cache/x.tgz`),
// which the daemon's boot log and the state's settings print. The path and the fragment are read
// decoded, so a "%40" in either is an "@" too; the query is read as written (u.RawQuery), so a
// "%40" there loads, and it is no userinfo a credential lands in. A registry tarball URL of a
// plugin holds the scope as a segment of its own (`/@sjawhar/pi-legion/-/pi-legion-9.6.1.tgz`,
// Artifactory's `/api/npm/<repo>/@sjawhar/…`,
// GitHub Packages' `/download/@sjawhar/…`), and is kept; natsurl.UserinfoPastHost, which refuses
// any "@" in the path, is for URLs that name a server, never a package. Each reason says what the
// operator changes.
func pluginUserinfoPastHost(u *url.URL) string {
	if strings.Contains(u.RawQuery, "@") || strings.Contains(u.Fragment, "@") {
		return `an "@" stands in its query or its fragment, as it does where a credential in its userinfo holds a "?" or "#": write such a credential percent-encoded (%3F, %23), or name a source whose query and fragment hold no "@"`
	}
	for _, segment := range strings.Split(u.Path, "/") {
		if strings.Contains(segment, "@") && segment != runtime.PluginScope {
			return `an "@" (or "%40") stands in its path other than as the plugins' scope ` + runtime.PluginScope + `, as it does where a credential in its userinfo holds a "/": write such a credential's "/" percent-encoded (%2F), and remove an "@" the path itself holds`
		}
	}
	return ""
}

// IsLoopbackHost is localhost, with or without the root's trailing dot, or a loopback IP address.
func IsLoopbackHost(host string) bool {
	if strings.EqualFold(strings.TrimSuffix(host, "."), "localhost") {
		return true
	}
	ip := net.ParseIP(host)
	return ip != nil && ip.IsLoopback()
}

// isASCII reports whether s holds no rune above unicode.MaxASCII.
func isASCII(s string) bool {
	for _, r := range s {
		if r > unicode.MaxASCII {
			return false
		}
	}
	return true
}

// refuseNonASCIIHost refuses u, a parsed URL, whose host has any rune above unicode.MaxASCII. It
// runs before a host is lower-cased for validation.IsDNS1123Subdomain or compared against loopback:
// strings.ToLower folds `İ` (U+0130) to `i` and the Kelvin sign (U+212A) to `k`, so the lower-cased
// name would pass while the value kept, as written, is one no node's resolver resolves; and an
// HTTP client maps `ſ` (U+017F) or a full-width `ｌｏｃａｌｈｏｓｔ` to localhost (UTS-46) where no
// ASCII comparison does. It names the host by its key alone, never as written: a host that is no
// ASCII name fits no grammar of the key, and url.Parse splits the userinfo at the authority's last
// "@", so a password holding a bare "@" (`http://user:p@ssword`) leaves its tail as the host, and a
// credential holding a "/", "?" or "#" written as the user leaves its head there; a token pasted
// beside a character that is not ASCII is printed by no escape either. refuseNonASCIIValue names a
// value written whole the same way.
func refuseNonASCIIHost(key string, u *url.URL) error {
	if isASCII(u.Hostname()) {
		return nil
	}
	return fmt.Errorf("%s must be an IP address or an ASCII DNS name; it holds a character that is not ASCII", key)
}

// refuseNonASCIIValue is refuseNonASCIIHost for value, a host as the operator wrote it whole
// (advertise_host, an NFS server, bind), named by key alone: such a value can be a URL with a
// credential, or the credential itself, pasted where the host goes.
func refuseNonASCIIValue(key, value string) error {
	if !isASCII(value) {
		return fmt.Errorf("%s must be an IP address or an ASCII DNS name; it holds a character that is not ASCII", key)
	}
	return nil
}

// isUnspecifiedHost is the unspecified address (`0.0.0.0`, `::`): no host at all, which only a
// listener may bind.
func isUnspecifiedHost(host string) bool {
	ip := net.ParseIP(host)
	return ip != nil && ip.IsUnspecified()
}

// readAdvertiseHost is `advertise_host`: an IP address or a DNS-1123 name, the host part alone of
// every pod's `--connect tcp://<host>:<port>`. The daemon adds the worker stream's port itself
// (shimAddress, internal/daemon/daemon.go), and the shim parses that address as a URL, so anything
// else (a scheme, a port, brackets, a path, a user, a query, a space or an underscore) would build
// an address no pod's shim dials.
func readAdvertiseHost(value *yaml.Node, key string) (*string, error) {
	read, err := readNonEmptyString(value, key)
	if err != nil || read == nil {
		return read, err
	}
	if err := refuseNonASCIIValue(key, *read); err != nil {
		return nil, err
	}
	// The value is not quoted: a credential, or a URL with one, pasted here would print.
	if host := *read; net.ParseIP(host) == nil && len(validation.IsDNS1123Subdomain(strings.ToLower(host))) != 0 {
		return nil, fmt.Errorf("%s must be an IP address or a DNS name, with no scheme, port, path or brackets: the daemon adds worker_stream_port itself", key)
	}
	return read, nil
}

// readKubernetes reads the `runtime.kubernetes` block, refusing any member it does not model and
// any value a pod could not run with. A key an earlier shape of the block had (tree_volume, the
// TypeScript daemon's role_profiles and gateway, and skills_repository) is known so that its
// refusal names what replaced it, which is what `legion config check` shows the operator to edit;
// skills_repository is refused whatever its value, a null one included (namesKey). The sandbox's
// rules that read the block's scheduling, pod and agent_secrets too are checked once all four are
// read (checkSandboxAgainstTheBlock), and so is the session database's writer audience against the
// audience of every token a role of a pod reads (checkWriterAudienceAgainstRoleTokens). What
// depends on keys outside the block is checked once the whole file is read (checkKubernetesKeys),
// and the reservations the file leaves out are filled when the block is settled
// (resolveKubernetes).
func readKubernetes(value *yaml.Node) (*Kubernetes, error) {
	if value.Kind != yaml.MappingNode {
		return nil, errors.New("runtime.kubernetes must be a mapping")
	}
	fields, err := describedMembers(value, kubernetesKey, kubernetesKey)
	if err != nil {
		return nil, err
	}
	if fields["tree_volume"] != nil {
		return nil, errors.New("runtime.kubernetes.tree_volume is now issue_volume: one volume per issue")
	}
	if fields["role_profiles"] != nil {
		return nil, errors.New("unknown key runtime.kubernetes.role_profiles: an issue pod's reservation is runtime.kubernetes.resources.issue, its cpu and memory limits with optional lower cpu_request and memory_request, and a field absent there takes the daemon's default")
	}
	if fields["gateway"] != nil {
		return nil, errors.New("runtime.kubernetes.gateway was removed (LEGION-270): configure pods with runtime.kubernetes.pod (docs/kubernetes.md, Operator configuration)")
	}
	if namesKey(value, "skills_repository") {
		return nil, errors.New("runtime.kubernetes.skills_repository was removed: a role installs its skills with Oh My Pi's own commands in runtime.kubernetes.setup (docs/kubernetes.md, Configuration); delete the key")
	}
	block := &Kubernetes{IssueVolume: defaultIssueVolume}
	if block.Namespace, err = requiredString(fields["namespace"], kubernetesKey+".namespace", ""); err != nil {
		return nil, err
	}
	if block.Image, err = requiredString(fields["image"], kubernetesKey+".image", ""); err != nil {
		return nil, err
	}
	if !imageDigestRef.MatchString(block.Image) {
		return nil, errors.New("runtime.kubernetes.image must be pinned by digest (@sha256:…)")
	}
	if block.StorageClass, err = requiredString(fields["storage_class"], kubernetesKey+".storage_class",
		": the cluster has no default storage class for the issue volumes"); err != nil {
		return nil, err
	}
	issueVolume, err := readQuantity(fields["issue_volume"], kubernetesKey+".issue_volume")
	if err != nil {
		return nil, err
	}
	if issueVolume != "" {
		block.IssueVolume = issueVolume
	}
	if block.Kubeconfig, err = optionalString(fields["kubeconfig"], kubernetesKey+".kubeconfig"); err != nil {
		return nil, err
	}
	if block.Context, err = optionalString(fields["context"], kubernetesKey+".context"); err != nil {
		return nil, err
	}
	if block.Context != "" && block.Kubeconfig == "" {
		return nil, errors.New("runtime.kubernetes.context names a kubeconfig context, so it requires runtime.kubernetes.kubeconfig")
	}
	if block.SessionStore, err = readSessionStore(fields["session_store"], fields["session_dsn_secret"], fields["session_database"]); err != nil {
		return nil, err
	}
	if block.Scheduling, err = readScheduling(fields["scheduling"]); err != nil {
		return nil, err
	}
	if block.Resources, block.controllerNamed, err = readResources(fields["resources"]); err != nil {
		return nil, err
	}
	if block.Pod, err = readPod(fields["pod"]); err != nil {
		return nil, err
	}
	if block.AgentSecrets, err = readAgentSecrets(fields["agent_secrets"]); err != nil {
		return nil, err
	}
	if block.Plugins, err = readPlugins(fields["plugins"]); err != nil {
		return nil, err
	}
	if block.Setup, err = readSetup(fields["setup"]); err != nil {
		return nil, err
	}
	if block.TestPostgres, err = readTestPostgres(fields["test_postgres"]); err != nil {
		return nil, err
	}
	if block.TestPostgresDisk, err = readTestPostgresDisk(fields["test_postgres_disk"], block.TestPostgres); err != nil {
		return nil, err
	}
	if block.RepositoryCache, err = readRepositoryCache(fields["repository_cache"], block.Pod); err != nil {
		return nil, err
	}
	if block.IdleRelease, err = readIdleRelease(fields["idle_release"]); err != nil {
		return nil, err
	}
	if block.MemoryGuard, err = readMemoryGuard(fields["memory_guard"]); err != nil {
		return nil, err
	}
	if block.VolumeTrim, err = readVolumeTrim(fields["volume_trim"]); err != nil {
		return nil, err
	}
	if block.Sandbox, err = readSandbox(fields["sandbox"], block.StorageClass); err != nil {
		return nil, err
	}
	if err := checkSandboxAgainstTheBlock(block); err != nil {
		return nil, err
	}
	if err := checkWriterAudienceAgainstRoleTokens(block); err != nil {
		return nil, err
	}
	return block, nil
}

// readTestPostgres reads `runtime.kubernetes.test_postgres`, false when absent: whether every
// issue pod serves its own PostgreSQL for tests. Only true or false, since the key turns one
// thing on, and `false` reads as the default so an operator can write the key out.
func readTestPostgres(value *yaml.Node) (bool, error) {
	const key = kubernetesKey + ".test_postgres"
	if value == nil {
		return false, nil
	}
	var on bool
	if value.Tag != "!!bool" || value.Decode(&on) != nil {
		return false, fmt.Errorf("%s must be true or false", key)
	}
	return on, nil
}

// leastTestPostgresDisk is the smallest test_postgres_disk the loader takes. The launcher resets
// the test database whenever its disk has under 2 GiB free (launcher.testPGResetFloor), and a
// disk of about 2 GiB never shows that much free, since the filesystem's metadata and its root
// reserve are not free to the server, so the launcher would reset it at every check. The least
// size is that floor with room above it for a fresh cluster and its WAL.
const leastTestPostgresDisk = "4Gi"

// readTestPostgresDisk reads `runtime.kubernetes.test_postgres_disk`, "" when absent: a positive
// Kubernetes quantity, read as issue_volume is (readQuantity), of at least leastTestPostgresDisk.
// A smaller size is refused naming the size and the least one, since the launcher would reset the
// test database on it at every check. It is refused while test_postgres is not true, naming both
// keys: a disk for a test database no pod runs is a mistake the operator must see, not a setting
// the daemon may drop without a word.
func readTestPostgresDisk(value *yaml.Node, testPostgres bool) (string, error) {
	const key = kubernetesKey + ".test_postgres_disk"
	size, err := readQuantity(value, key)
	if err != nil || size == "" {
		return size, err
	}
	if below(size, leastTestPostgresDisk) {
		return "", fmt.Errorf("%s is %s, under the %s least size: the launcher resets the test database while its disk has under 2 GiB free, so a smaller disk would be reset at every check", key, size, leastTestPostgresDisk)
	}
	if testPostgres {
		return size, nil
	}
	return "", fmt.Errorf("%s is the disk of the pod's own test database, so it requires %s.test_postgres: true", key, kubernetesKey)
}

// readSetup reads `runtime.kubernetes.setup`, an argv of non-empty strings (readStrings), nil when
// absent. An empty list is refused: it names no command to run, and leaving the key out is how a
// file runs none. A shell command is the argv [/bin/sh, -c, '<command>'].
func readSetup(value *yaml.Node) ([]string, error) {
	const key = kubernetesKey + ".setup"
	if value == nil {
		return nil, nil
	}
	argv, err := readStrings(value, key)
	if err != nil {
		return nil, err
	}
	if len(argv) == 0 {
		return nil, fmt.Errorf("%s must name a command: leave it out to run none", key)
	}
	return argv, nil
}

// readRepositoryCache reads `runtime.kubernetes.repository_cache`, settled: each member the file
// sets, the default (DefaultRepositoryCache) for each it leaves out, its reservation field by field
// as a role's is (settledRequest: a raised limit alone is requested in full). A zero volume, refresh
// or retention is refused with the negatives, as no size and no interval, and a request past its
// limit is refused naming both, as the API server would refuse the pod. The bucket and the cache's
// own account are read as one pair (readCacheBucket) against pod, the file's
// runtime.kubernetes.pod, whose accounts are "" where it sets none.
func readRepositoryCache(value *yaml.Node, pod PodConfig) (RepositoryCacheConfig, error) {
	const key = kubernetesKey + ".repository_cache"
	settled := defaultRepositoryCache
	if value == nil || value.Tag == "!!null" {
		return settled, nil
	}
	if value.Kind != yaml.MappingNode {
		return RepositoryCacheConfig{}, fmt.Errorf("%s must be a mapping", key)
	}
	fields, err := describedMembers(value, key, kubernetesKey+".repository_cache")
	if err != nil {
		return RepositoryCacheConfig{}, err
	}
	volume, err := readQuantity(fields["volume"], key+".volume")
	if err != nil {
		return RepositoryCacheConfig{}, err
	}
	settled.Volume = cmp.Or(volume, settled.Volume)
	for _, minutes := range []struct {
		field string
		into  *int
	}{{"refresh_minutes", &settled.RefreshMinutes}, {"retain_hours", &settled.RetainHours}} {
		read, err := readPositiveInteger(fields[minutes.field], key+"."+minutes.field, 0)
		if err != nil {
			return RepositoryCacheConfig{}, err
		}
		if read != nil {
			*minutes.into = *read
		}
	}
	if resources := fields["resources"]; resources != nil {
		field := key + ".resources"
		if resources.Kind != yaml.MappingNode {
			return RepositoryCacheConfig{}, fmt.Errorf("%s must be a mapping of cpu, memory and ephemeral storage", field)
		}
		parts, err := describedMembers(resources, field, kubernetesKey+".repository_cache.resources")
		if err != nil {
			return RepositoryCacheConfig{}, err
		}
		set, err := readReservation(parts, field)
		if err != nil {
			return RepositoryCacheConfig{}, err
		}
		settled.Resources = settleResources(set, settled.Resources)
	}
	if err := requestsUnderLimits(key+".resources", settled.Resources); err != nil {
		return RepositoryCacheConfig{}, err
	}
	if settled.Bucket, settled.ServiceAccount, err = readCacheBucket(fields, key, pod); err != nil {
		return RepositoryCacheConfig{}, err
	}
	return settled, nil
}

// defaultServiceAccount is the ServiceAccount Kubernetes runs a pod as when its spec names none:
// the namespace's own `default`, which the issue pods and the image probe's pod run as while
// runtime.kubernetes.pod.service_account is unset. The Sandbox runtime reads an unset account the
// same way (serviceAccountOr, internal/runtime/sandbox), whose own constant this package cannot
// import, since that package's imports reach this one.
const defaultServiceAccount = "default"

// readCacheBucket reads repository_cache's `bucket` and `service_account`, under key, from fields:
// the Cloud Storage bucket each cache keeps its packs in and the ServiceAccount the cache pods alone
// run as, both "" when the file sets neither, which is off. The pair is set whole or not at all,
// so one alone is refused naming the other: the cache pods run as an account of their own only to
// write the bucket, and they write it as no other. A blank value is refused, as optionalString
// refuses one, and so is one still holding a `${…}` placeholder (unfilledPlaceholder) and an
// account that is no ServiceAccount's name (serviceAccountName). The bucket must have the shape
// workspace.ValidBucketName holds it to, the one rule a provision holds a /packs manifest's bucket
// to as well; one it refuses is named as written only where it has a key's shape (wordNamed). The
// account must not be the one the issue pods run as: pod.ServiceAccount, the file's
// runtime.kubernetes.pod.service_account, or defaultServiceAccount where the file sets none, since
// the bucket's grant to that account would reach every issue pod of the deployment. Nor may it be
// pod.ControllerServiceAccount, the controller's own account where the file names one, since the
// grant would then reach the controller's pod. An account such a refusal names is quoted only
// where it holds no token's run (tokenShaped): a ServiceAccount's name is lower-case, and a
// lower-case token, such as a hex key, fits it.
func readCacheBucket(fields map[string]*yaml.Node, key string, pod PodConfig) (bucket, account string, err error) {
	podAccount := pod.ServiceAccount
	if bucket, err = optionalString(fields["bucket"], key+".bucket"); err != nil {
		return "", "", err
	}
	if account, err = optionalString(fields["service_account"], key+".service_account"); err != nil {
		return "", "", err
	}
	if err := unfilledPlaceholder(key+".bucket", bucket, "the Cloud Storage bucket's name"); err != nil {
		return "", "", err
	}
	if err := unfilledPlaceholder(key+".service_account", account, "the ServiceAccount the cache pods run as"); err != nil {
		return "", "", err
	}
	if err := serviceAccountName(key+".service_account", account); err != nil {
		return "", "", err
	}
	named := " " + strconv.Quote(account)
	if tokenShaped(account) {
		named = ""
	}
	switch {
	case bucket == "" && account == "":
		return "", "", nil
	case account == "":
		return "", "", fmt.Errorf("%s.bucket needs %s.service_account: the cache pods alone write the bucket, and they run as a ServiceAccount no other pod runs as to hold its grant alone", key, key)
	case bucket == "":
		return "", "", fmt.Errorf("%s.service_account needs %s.bucket: the cache pods run as a ServiceAccount of their own only to write the bucket", key, key)
	case !workspace.ValidBucketName(bucket):
		return "", "", fmt.Errorf("%s must be a Cloud Storage bucket's name: 3 to 222 lowercase letters, digits, dashes, underscores and dots, beginning and ending with a letter or a digit, with 1 to 63 of them between two dots", wordNamed(key+".bucket", bucket))
	case podAccount != "" && account == podAccount:
		return "", "", fmt.Errorf("%s.service_account%s must differ from %s.service_account, the account the issue pods run as: the bucket's grant to it would reach every issue pod", key, named, podKey)
	case podAccount == "" && account == defaultServiceAccount:
		return "", "", fmt.Errorf("%s.service_account %q must differ from the account the issue pods run as, the namespace's %s while %s.service_account is unset: the bucket's grant to it would reach every issue pod",
			key, account, defaultServiceAccount, podKey)
	case pod.ControllerServiceAccount != "" && account == pod.ControllerServiceAccount:
		return "", "", fmt.Errorf("%s.service_account%s must differ from %s.controller_service_account, the account the controller's pod runs as: the bucket's grant to it would reach the controller's pod", key, named, podKey)
	}
	return bucket, account, nil
}

// readIdleRelease reads `runtime.kubernetes.idle_release`, settled: each member the file sets and
// the default (DefaultIdleRelease) for each it leaves out, so release is on wherever the file
// says nothing. `idle_minutes: 0` is the one zero the block accepts — it turns release off, and
// the deployment's pods then live from an issue's first role start to its close — while a
// negative minute count, a zero backstop and a backstop below the idle period are refused naming
// the key: a backstop shorter than the idle period would wake a pod the daemon has only just
// released. Each is bounded at the timer bound in whole minutes (maxTimerMinutes, about 24
// days), as every duration key of the file is: a number of minutes beyond that is no wait the
// daemon could serve, and multiplied into a time.Duration (IdleReleaseConfig.Idle, Backstop) it
// wraps negative, which is an idle period every pod has already passed and a backstop every
// released worker is already due.
func readIdleRelease(value *yaml.Node) (IdleReleaseConfig, error) {
	const key = kubernetesKey + ".idle_release"
	settled := defaultIdleRelease
	if value == nil || value.Tag == "!!null" {
		return settled, nil
	}
	if value.Kind != yaml.MappingNode {
		return IdleReleaseConfig{}, fmt.Errorf("%s must be a mapping", key)
	}
	fields, err := describedMembers(value, key, kubernetesKey+".idle_release")
	if err != nil {
		return IdleReleaseConfig{}, err
	}
	idle, err := readInt(fields["idle_minutes"], key+".idle_minutes")
	if err != nil {
		return IdleReleaseConfig{}, err
	}
	if idle != nil {
		if *idle < 0 {
			return IdleReleaseConfig{}, fmt.Errorf("%s.idle_minutes must be a positive number of minutes, or 0 to release no pod", key)
		}
		if *idle > maxTimerMinutes {
			return IdleReleaseConfig{}, fmt.Errorf("%s.idle_minutes must be at most %d", key, maxTimerMinutes)
		}
		settled.IdleMinutes = *idle
	}
	backstop, err := readPositiveInteger(fields["backstop_minutes"], key+".backstop_minutes", maxTimerMinutes)
	if err != nil {
		return IdleReleaseConfig{}, err
	}
	if backstop != nil {
		settled.BackstopMinutes = *backstop
	}
	if settled.BackstopMinutes < settled.IdleMinutes {
		return IdleReleaseConfig{}, fmt.Errorf("%s.backstop_minutes (%d) is below %s.idle_minutes (%d): a backstop that short would wake a pod the daemon has only just released",
			key, settled.BackstopMinutes, key, settled.IdleMinutes)
	}
	return settled, nil
}

const (
	sandboxKey  = kubernetesKey + ".sandbox"
	microVMKey  = sandboxKey + ".microvm"
	metadataKey = microVMKey + ".metadata"
	// sandboxRuntimeLabel is the node label a GKE Sandbox RuntimeClass selects its nodes by, and
	// the key of the taint on them: the RuntimeClass adds the selector and the toleration to a pod
	// at admission.
	sandboxRuntimeLabel = "sandbox.gke.io/runtime"
	// defaultMicroVMRuntimeClass and defaultMicroVMMemory are what a microvm block that names no
	// runtime_class or no default_memory settles to: GKE Sandbox's own microVM RuntimeClass, and
	// 256 MiB of guest memory, which the pod asks of its Kata hypervisor before its container's
	// limit is added. The key table says them as each key's default.
	defaultMicroVMRuntimeClass = "microvm"
	defaultMicroVMMemory       = 256
	// workloadPoolForm and identityProviderForm are the two metadata members' forms, as the
	// refusals name them.
	workloadPoolForm     = "<PROJECT_ID>.svc.id.goog"
	identityProviderForm = "https://container.googleapis.com/v1/projects/<PROJECT_ID>/locations/<LOCATION>/clusters/<CLUSTER>"
)

var (
	// workloadPool is a Workload Identity pool: a non-empty project id, then .svc.id.goog.
	workloadPool = regexp.MustCompile(`^[^/\s?#]+\.svc\.id\.goog$`)
	// identityProvider is a GKE cluster's identity provider, each of its three names non-empty
	// and nothing after the cluster's.
	identityProvider = regexp.MustCompile(`^https://container\.googleapis\.com/v1/projects/[^/\s?#]+/locations/[^/\s?#]+/clusters/[^/\s?#]+$`)
	// metadataVariables are the variables Google's clients read the metadata server's address
	// from, which a microVM pod's launcher sets to the endpoint it serves.
	metadataVariables = []string{"GCE_METADATA_HOST", "GCE_METADATA_IP"}
)

// readSandbox reads `runtime.kubernetes.sandbox`, settled: gVisor, no canary and no microvm block
// when absent. type is one of the two words; each canary_issues entry is an issue key, named once,
// and an entry that is none is named as written only where it has a key's shape (entryNamed); the
// microvm block is read whether or not an issue pod uses it, and is required with its
// compute_class while one does. storageClass is `runtime.kubernetes.storage_class`, a microVM
// issue pod's storage class when the block names none.
func readSandbox(value *yaml.Node, storageClass string) (SandboxConfig, error) {
	settled := SandboxConfig{Type: SandboxGVisor}
	if value == nil {
		return settled, nil
	}
	if value.Kind != yaml.MappingNode {
		return SandboxConfig{}, fmt.Errorf("%s must be a mapping", sandboxKey)
	}
	fields, err := describedMembers(value, sandboxKey, sandboxKey)
	if err != nil {
		return SandboxConfig{}, err
	}
	kind, err := readString(fields["type"], sandboxKey+".type")
	if err != nil {
		return SandboxConfig{}, err
	}
	if kind != nil {
		switch SandboxType(*kind) {
		case SandboxGVisor, SandboxMicroVM:
			settled.Type = SandboxType(*kind)
		default:
			return SandboxConfig{}, fmt.Errorf("%s.type must be '%s' or '%s'", sandboxKey, SandboxGVisor, SandboxMicroVM)
		}
	}
	if issues := fields["canary_issues"]; issues != nil {
		const key = sandboxKey + ".canary_issues"
		named, err := readStrings(issues, key)
		if err != nil {
			return SandboxConfig{}, err
		}
		for index, issue := range named {
			earlier := slices.Index(settled.CanaryIssues, issue)
			switch {
			case !claim.IsIssueKey(issue):
				return SandboxConfig{}, fmt.Errorf("%s is not an issue key, such as LEGION-208", entryNamed(key, index, issue))
			case earlier >= 0 && tokenShaped(issue):
				// An issue key takes capitals and no bound on its length, so an upper-case token
				// with a "-" and a number after it fits it: such an entry is named by its place.
				return SandboxConfig{}, fmt.Errorf("%s entry %d names the issue entry %d names: an issue is named once", key, index+1, earlier+1)
			case earlier >= 0:
				return SandboxConfig{}, fmt.Errorf("%s names %s twice", key, issue)
			}
			settled.CanaryIssues = append(settled.CanaryIssues, issue)
		}
	}
	if block := fields["microvm"]; block != nil {
		if settled.MicroVM, err = readMicroVM(block, storageClass); err != nil {
			return SandboxConfig{}, err
		}
	}
	if settled.AnyMicroVM() && (settled.MicroVM == nil || settled.MicroVM.ComputeClass == "") {
		return SandboxConfig{}, fmt.Errorf("%s.compute_class is required while %s.type is microvm or %s.canary_issues names an issue: the ComputeClass whose nodes run the microVM pods",
			microVMKey, sandboxKey, sandboxKey)
	}
	return settled, nil
}

// readMicroVM reads `runtime.kubernetes.sandbox.microvm`: its compute_class, which readSandbox
// requires while an issue pod runs in a microVM; its runtime_class, a string a blank value
// refuses and that must be a RuntimeClass's name (a DNS-1123 subdomain),
// defaultMicroVMRuntimeClass when absent; its default_memory, a positive whole number of MiB,
// defaultMicroVMMemory when absent; its storage_class, storageClass when the block names none;
// its keep_volume, false when absent and otherwise only true or false, as readTestPostgres reads
// test_postgres; and its metadata block, nil when absent.
func readMicroVM(value *yaml.Node, storageClass string) (*MicroVMConfig, error) {
	if value.Kind != yaml.MappingNode {
		return nil, fmt.Errorf("%s must be a mapping", microVMKey)
	}
	fields, err := describedMembers(value, microVMKey, microVMKey)
	if err != nil {
		return nil, err
	}
	block := &MicroVMConfig{}
	if block.ComputeClass, err = optionalString(fields["compute_class"], microVMKey+".compute_class"); err != nil {
		return nil, err
	}
	if block.RuntimeClass, err = optionalString(fields["runtime_class"], microVMKey+".runtime_class"); err != nil {
		return nil, err
	}
	if err := dns1123SubdomainName(microVMKey+".runtime_class", block.RuntimeClass, "RuntimeClass", "a RuntimeClass"); err != nil {
		return nil, err
	}
	block.RuntimeClass = cmp.Or(block.RuntimeClass, defaultMicroVMRuntimeClass)
	memory, err := readPositiveInteger(fields["default_memory"], microVMKey+".default_memory", 0)
	if err != nil {
		return nil, err
	}
	block.DefaultMemory = defaultMicroVMMemory
	if memory != nil {
		block.DefaultMemory = *memory
	}
	if block.StorageClass, err = optionalString(fields["storage_class"], microVMKey+".storage_class"); err != nil {
		return nil, err
	}
	block.StorageClass = cmp.Or(block.StorageClass, storageClass)
	if keep := fields["keep_volume"]; keep != nil {
		if keep.Tag != "!!bool" || keep.Decode(&block.KeepVolume) != nil {
			return nil, fmt.Errorf("%s.keep_volume must be true or false", microVMKey)
		}
	}
	if block.Metadata, err = readMetadata(fields["metadata"]); err != nil {
		return nil, err
	}
	return block, nil
}

// readMetadata reads `runtime.kubernetes.sandbox.microvm.metadata`, nil when absent: both members
// are required, each in the one form GKE gives it. A member of another form is named as written
// only where it has a key's shape (wordNamed), which neither form has.
func readMetadata(value *yaml.Node) (*MetadataConfig, error) {
	if value == nil {
		return nil, nil
	}
	if value.Kind != yaml.MappingNode {
		return nil, fmt.Errorf("%s must be a mapping", metadataKey)
	}
	fields, err := describedMembers(value, metadataKey, metadataKey)
	if err != nil {
		return nil, err
	}
	block := &MetadataConfig{}
	for _, member := range []struct {
		name, what, form string
		pattern          *regexp.Regexp
		into             *string
	}{
		{"workload_pool", "the cluster's Workload Identity pool", workloadPoolForm, workloadPool, &block.WorkloadPool},
		{"identity_provider", "the cluster's identity provider", identityProviderForm, identityProvider, &block.IdentityProvider},
	} {
		key := metadataKey + "." + member.name
		if *member.into, err = requiredString(fields[member.name], key, ": "+member.what+", "+member.form); err != nil {
			return nil, err
		}
		if !member.pattern.MatchString(*member.into) {
			return nil, fmt.Errorf("%s must be %s, %s", wordNamed(key, *member.into), member.what, member.form)
		}
	}
	return block, nil
}

// checkSandboxAgainstTheBlock refuses, while an issue pod runs in a microVM (AnyMicroVM, which
// holds wherever the controller's pod runs in one too), what the operator's scheduling, pod and
// broker blocks would set that a microVM pod's own placement and endpoint own, an issue pod's or
// the controller's: a node selector or a toleration on sandbox.gke.io/runtime, since the pod's
// RuntimeClass adds both at admission; and, while the metadata endpoint is on, a pod.env variable
// the pod's launcher sets to that endpoint, and a broker audience (agent_secrets.audience or
// exchange_audience) that is the Workload Identity pool, since the cluster projects one volume
// per audience, so the two tokens would be one, and the broker's, which every role of an issue pod
// reads, would be the token the endpoint exchanges. Each refusal names the operator's key, and the
// broker audience's names the pool as written only where a refusal may name an audience
// (audienceShape): the pool's grammar (workloadPool) takes a token of mixed case before
// `.svc.id.goog`. With no issue pod in a microVM it refuses nothing, so a microvm block kept for a
// revert changes nothing.
func checkSandboxAgainstTheBlock(block *Kubernetes) error {
	sandbox := block.Sandbox
	if !sandbox.AnyMicroVM() {
		return nil
	}
	const why = "while an issue pod runs in a microVM (" + sandboxKey + "): the RuntimeClass places the pod"
	if _, set := block.Scheduling.NodeSelector[sandboxRuntimeLabel]; set {
		return fmt.Errorf("%s.scheduling.node_selector must not set %s %s", kubernetesKey, sandboxRuntimeLabel, why)
	}
	for index, toleration := range block.Scheduling.Tolerations {
		if toleration.Key == sandboxRuntimeLabel {
			return fmt.Errorf("%s.scheduling.tolerations[%d].key must not be %s %s", kubernetesKey, index, sandboxRuntimeLabel, why)
		}
	}
	if sandbox.MicroVM == nil || sandbox.MicroVM.Metadata == nil {
		return nil
	}
	for _, name := range metadataVariables {
		if _, set := block.Pod.Env[name]; set {
			return fmt.Errorf("%s.env must not set %s while %s is set and an issue pod runs in a microVM: that pod's launcher sets it to the metadata endpoint it serves",
				podKey, name, metadataKey)
		}
	}
	pool := sandbox.MicroVM.Metadata.WorkloadPool
	if secrets := block.AgentSecrets; secrets != nil {
		for _, member := range []struct{ name, audience string }{
			{"audience", secrets.Audience}, {"exchange_audience", secrets.ExchangeAudience},
		} {
			if member.audience == pool {
				values := "the two are one value"
				if audienceShape(pool) {
					values = "both " + pool
				}
				return fmt.Errorf("%s.%s must differ from %s.workload_pool (%s) while an issue pod runs in a microVM: the cluster projects one volume per audience, so the two tokens would be one",
					agentSecretsKey, member.name, metadataKey, values)
			}
		}
	}
	return nil
}

// checkWriterAudienceAgainstRoleTokens refuses a session database writer audience
// (session_database.writer_audience) that a token a pod carries for its roles also carries: the
// broker's two (agent_secrets.audience and exchange_audience), which a pod that enrolls with the
// broker mounts where every role of the pod reads them (podTokenMounts in
// internal/runtime/sandbox), and each projected service_account_token of the operator's
// pod.volumes, mounted or not: every pod carries the operator's pod volumes, and a volume_mounts
// entry shows one to every role of the pod. All these tokens and the writer token have one subject,
// the pod's ServiceAccount. So with a shared audience, a role's process that reads such a token (a
// broker's token at once, a pod volume's once a volume_mounts entry shows it to every role) could
// exchange it as the writer token and sign in as the session database's service account, past the
// socket's peer check, and the writer token must be the launcher's alone. A token of the writer
// audience's https: form is refused too: a provider whose allowed audiences are left empty takes a
// token whose audience is its full resource name "with or without the HTTPS prefix" (gcloud iam
// workload-identity-pools providers create-oidc, --allowed-audiences). The broker's tokens are
// checked first, then the volumes in order, and each refusal names both keys, and the audience
// only where a refusal may name it (writerAudienceNamed).
func checkWriterAudienceAgainstRoleTokens(block *Kubernetes) error {
	writer := block.SessionStore.Database.WriterAudience
	if writer == "" {
		return nil
	}
	// A writer audience never starts with https: (ompsessions.ValidWriterAudience), so trimming the
	// prefix leaves the writer audience exactly when the audience is it or its https: form.
	carries := func(audience string) bool { return strings.TrimPrefix(audience, "https:") == writer }
	refusal := func(key, audience, reason string) error {
		named := writerAudienceNamed(writer)
		switch {
		case audience == writer && named:
			return fmt.Errorf("%s.writer_audience must differ from %s (both %s): %s, and the writer token is the launcher's alone",
				sessionDatabaseKey, key, writer, reason)
		case audience == writer:
			return fmt.Errorf("%s.writer_audience must differ from %s (the two are one value): %s, and the writer token is the launcher's alone",
				sessionDatabaseKey, key, reason)
		}
		form := "its https: form"
		if named {
			form = audience
		}
		return fmt.Errorf("%s.writer_audience must differ from %s (%s), which a provider whose allowed audiences are empty takes as the same audience, its full resource name with the https: prefix: %s, and the writer token is the launcher's alone",
			sessionDatabaseKey, key, form, reason)
	}
	if secrets := block.AgentSecrets; secrets != nil {
		for _, member := range []struct{ key, audience string }{
			{agentSecretsKey + ".audience", secrets.Audience}, {agentSecretsKey + ".exchange_audience", secrets.ExchangeAudience},
		} {
			if carries(member.audience) {
				return refusal(member.key, member.audience, "the broker's tokens are mounted where every role of a pod reads them")
			}
		}
	}
	for i := range block.Pod.Volumes {
		projected := block.Pod.Volumes[i].Projected
		if projected == nil {
			continue
		}
		for j := range projected.Sources {
			if token := projected.Sources[j].ServiceAccountToken; token != nil && carries(token.Audience) {
				return refusal(fmt.Sprintf("%s.volumes[%d].projected.sources[%d].service_account_token.audience", podKey, i, j),
					token.Audience, "every pod carries the operator's pod volumes, and a volume_mounts entry shows one to every role of the pod")
			}
		}
	}
	return nil
}

// readMemoryGuard reads `runtime.kubernetes.memory_guard`, settled: a mapping by pod kind,
// `issue_pods` and `controller_pod`, each read by readMemoryGuardPod against its own key-table
// group, and the default (DefaultMemoryGuard) for every member the file leaves out, so the guard
// runs wherever the file says nothing. Each kind is settled from its own block and its own
// defaults, so a value written under one never moves the other. Any other member is refused by
// name. Whether `issue_pods` sets an act share is kept beside it (IssuePodsActPercentSet): a share
// the block sets is the one every issue pod launcher is sent, one whose hello does not say that its
// guard acts again after a give-up too, so the deployment's value reaches each; where the block
// sets none, that launcher is sent the earlier launchers' default.
func readMemoryGuard(value *yaml.Node) (MemoryGuardConfig, error) {
	const key = kubernetesKey + ".memory_guard"
	settled := DefaultMemoryGuard()
	if value == nil || value.Tag == "!!null" {
		return settled, nil
	}
	if value.Kind != yaml.MappingNode {
		return MemoryGuardConfig{}, fmt.Errorf("%s must be a mapping", key)
	}
	fields, err := describedMembers(value, key, kubernetesKey+".memory_guard")
	if err != nil {
		return MemoryGuardConfig{}, err
	}
	if settled.IssuePods, settled.IssuePodsActPercentSet, err = readMemoryGuardPod(fields["issue_pods"], key+".issue_pods", settled.IssuePods, issuePodsGuardMembers); err != nil {
		return MemoryGuardConfig{}, err
	}
	if settled.ControllerPod, _, err = readMemoryGuardPod(fields["controller_pod"], key+".controller_pod", settled.ControllerPod, controllerPodGuardMembers); err != nil {
		return MemoryGuardConfig{}, err
	}
	return settled, nil
}

// readMemoryGuardPod reads one pod kind's block of `runtime.kubernetes.memory_guard` under key:
// each member the file sets and settled's for each it leaves out, and settled whole for a block
// the file leaves null (`issue_pods:` or `controller_pod:` with no value), as every other block of
// the file reads a null. `enabled` is read from the settled default rather than from the key's
// presence, because the default is on: an operator writing `enabled: true` back must get the
// guard, and a value that is no YAML boolean — `off` and `yes` among them, which this loader's
// reader tags as strings — is refused rather than read as a word nobody meant. It also answers
// whether the block sets `act_percent`, which readMemoryGuard reads for `issue_pods`.
//
// described is the kind's own key-table group, read by that kind's members reader below
// (issuePodsGuardMembers, controllerPodGuardMembers), as readObjectSource takes its place's group:
// the two blocks carry the same five names, but each kind's lines are its own in `legion
// config-reference`, and a group derived from one kind would leave the other's keys undescribed.
//
// Each number is held to the wire's own range (shimwire.MemoryGuardActMin and its siblings), which
// the launcher's guard checks the settings against a second time on its side of the connection: a
// range widened here alone would load cleanly and then be refused by every pod's guard, which
// keeps the settings it ran by and logs the refusal instead (memoryguard's Guard.Apply). The act
// share's highest is shimwire.MemoryGuardConfigActMax, 90, below the wire's 95, for both kinds, so
// that the urgent share stays at most 95% of the limit, below the kill point measured at 4 GiB
// (INFRA-3531 R4 of spec version 43); a range narrowed here alone loads nothing the launcher
// refuses. A refusal names the whole key and both ends of its range, as the loader's other range
// refusals do (agent_secrets' token_expiry_seconds).
func readMemoryGuardPod(value *yaml.Node, key string, settled MemoryGuardPodConfig, described func(*yaml.Node, string) (map[string]*yaml.Node, error)) (MemoryGuardPodConfig, bool, error) {
	if value == nil || value.Tag == "!!null" {
		return settled, false, nil
	}
	if value.Kind != yaml.MappingNode {
		return MemoryGuardPodConfig{}, false, fmt.Errorf("%s must be a mapping", key)
	}
	fields, err := described(value, key)
	if err != nil {
		return MemoryGuardPodConfig{}, false, err
	}
	if enabled := fields["enabled"]; enabled != nil {
		var on bool
		if enabled.Tag != "!!bool" || enabled.Decode(&on) != nil {
			return MemoryGuardPodConfig{}, false, fmt.Errorf("%s.enabled must be true or false", key)
		}
		settled.Enabled = on
	}
	setsAct := false
	for _, number := range []struct {
		field    string
		min, max int
		into     *int
	}{
		{"act_percent", shimwire.MemoryGuardActMin, shimwire.MemoryGuardConfigActMax, &settled.ActPercent},
		{"floor_percent", shimwire.MemoryGuardFloorMin, shimwire.MemoryGuardFloorMax, &settled.FloorPercent},
		{"wait_seconds", shimwire.MemoryGuardWaitMin, shimwire.MemoryGuardWaitMax, &settled.WaitSeconds},
		{"interval_milliseconds", shimwire.MemoryGuardIntervalMin, shimwire.MemoryGuardIntervalMax, &settled.IntervalMilliseconds},
	} {
		read, err := readInt(fields[number.field], key+"."+number.field)
		if err != nil {
			return MemoryGuardPodConfig{}, false, err
		}
		if read == nil {
			continue
		}
		if *read < number.min || *read > number.max {
			return MemoryGuardPodConfig{}, false, fmt.Errorf("%s.%s must be between %d and %d", key, number.field, number.min, number.max)
		}
		*number.into = *read
		setsAct = setsAct || number.field == "act_percent"
	}
	return settled, setsAct, nil
}

// The two members readers a pod kind's block names (readMemoryGuardPod): `issue_pods`' and
// `controller_pod`'s. Each names its group as a constant of its own, as readObjectSource's four
// readers do, which is what carries both kinds' keys into `legion config-reference` and holds the
// two to the key table (TestNoKeyBypassesTheKeyTable).

func issuePodsGuardMembers(value *yaml.Node, key string) (map[string]*yaml.Node, error) {
	return describedMembers(value, key, kubernetesKey+".memory_guard.issue_pods")
}

func controllerPodGuardMembers(value *yaml.Node, key string) (map[string]*yaml.Node, error) {
	return describedMembers(value, key, kubernetesKey+".memory_guard.controller_pod")
}

// readVolumeTrim reads `runtime.kubernetes.volume_trim`, settled: each member the file sets and
// the default (DefaultVolumeTrim) for each it leaves out, so the trimmer runs wherever the file
// says nothing. `enabled` is read from the settled default rather than from the key's presence,
// as every number of the block is and unlike `test_postgres` (readTestPostgres), because this
// block's default is on: an operator writing `enabled: true` back must get the trimmer, and a
// value that is no YAML boolean — `off` and `yes` among them, which this loader's reader tags
// as strings, as `production_check`'s `off` reaches readProject as one — is refused rather than
// read as a word nobody meant. Each mark is a whole percentage of the volume from 1 to
// shimwire.VolumeMarkMax, and the low mark must be strictly below the high one, refused naming
// both: marks that met would leave the sweep no fraction to stop at. min_age_minutes is bounded
// at shimwire.VolumeMinAgeMax and interval_seconds at shimwire.VolumeIntervalMax, and neither
// may be 0: the trimmer arms a time.Ticker with the interval, which panics on a non-positive
// period. An interval of 0 that reached the launcher would be refused there too, before any clock
// is armed, logged, and the pod's trimmer would stay off with no fault counted (launcher's
// refusedTrimSettings); armed with it, the trimmer would fault each time its interval loop
// started, and three of those in a row would switch it off for the life of its launcher process
// (launcher's trimmer.run).
//
// The maximum of a mark, of the age and of the interval are the wire's own
// (shimwire.VolumeMarkMax, shimwire.VolumeMinAgeMax, shimwire.VolumeIntervalMax), which the
// launcher's trimmer checks the settings against a second time on its side of the connection: a
// maximum widened here alone would load cleanly and then be refused by every pod's trimmer,
// which then sweeps nothing until a daemon sends settings inside the launcher's ranges.
func readVolumeTrim(value *yaml.Node) (VolumeTrimConfig, error) {
	const key = kubernetesKey + ".volume_trim"
	settled := defaultVolumeTrim
	if value == nil || value.Tag == "!!null" {
		return settled, nil
	}
	if value.Kind != yaml.MappingNode {
		return VolumeTrimConfig{}, fmt.Errorf("%s must be a mapping", key)
	}
	fields, err := describedMembers(value, key, kubernetesKey+".volume_trim")
	if err != nil {
		return VolumeTrimConfig{}, err
	}
	if enabled := fields["enabled"]; enabled != nil {
		var on bool
		if enabled.Tag != "!!bool" || enabled.Decode(&on) != nil {
			return VolumeTrimConfig{}, fmt.Errorf("%s.enabled must be true or false", key)
		}
		settled.Enabled = on
	}
	for _, number := range []struct {
		field string
		max   int
		into  *int
	}{
		{"high_percent", shimwire.VolumeMarkMax, &settled.HighPercent},
		{"low_percent", shimwire.VolumeMarkMax, &settled.LowPercent},
		// The age is bounded because an unbounded one is not the trimmer switched off but the
		// trimmer deleting everything: the sweep's cutoff is its start less min_age_minutes of
		// time.Duration, which is int64 nanoseconds, so a large age wraps the cutoff past the
		// sweep's own start and every entry of every root is then eligible however recently it
		// was written (launcher's sweep, shimwire.VolumeMinAgeMax). `enabled: false` is how an
		// operator switches the trimmer off.
		{"min_age_minutes", shimwire.VolumeMinAgeMax, &settled.MinAgeMinutes},
		{"interval_seconds", shimwire.VolumeIntervalMax, &settled.IntervalSeconds},
	} {
		read, err := readPositiveInteger(fields[number.field], key+"."+number.field, number.max)
		if err != nil {
			return VolumeTrimConfig{}, err
		}
		if read != nil {
			*number.into = *read
		}
	}
	if settled.LowPercent >= settled.HighPercent {
		return VolumeTrimConfig{}, fmt.Errorf("%s.low_percent (%d) is not below %s.high_percent (%d): the sweep stops at the low mark, so marks that meet leave it nothing to stop at",
			key, settled.LowPercent, key, settled.HighPercent)
	}
	return settled, nil
}

// ReadPodFile reads a `runtime.kubernetes.pod` block kept in a file of its own, such as an
// operator's own route (deploy/kubernetes/operator-route/pod.yml), with every check the
// loader makes of the block inside a legion.yaml.
func ReadPodFile(path string) (PodConfig, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return PodConfig{}, fmt.Errorf("read %s: %w", path, err)
	}
	// yamlerr: the block's env values and volumes can hold a credential, and yaml.v3's text quotes
	// the document.
	var document yaml.Node
	if err := yaml.Unmarshal(raw, &document); err != nil {
		return PodConfig{}, fmt.Errorf("parse %s: %s", path, yamlerr.Reason(err))
	}
	if len(document.Content) != 1 {
		return PodConfig{}, fmt.Errorf("%s holds no %s mapping", path, podKey)
	}
	pod, err := readPod(document.Content[0])
	if err != nil {
		return PodConfig{}, fmt.Errorf("%s: %w", path, err)
	}
	return pod, nil
}

// readPod reads `runtime.kubernetes.pod`, refusing a shape no pod could carry, and a
// ServiceAccount, the pods' or the controller's, still holding a ${…} placeholder: nothing in
// Legion expands one, as the token projection says, so the API server would refuse every pod for
// an account that does not exist. A ServiceAccount, the pods' or the controller's, that is no
// ServiceAccount's name is refused too (serviceAccountName), a DNS-1123 subdomain as the API server
// requires, as readClaimSource refuses a claim's: for the controller's, no pod at boot runs as that
// account, so the API server would refuse the name only at the controller's launch, after load,
// `legion config check` and boot had all passed it.
func readPod(value *yaml.Node) (PodConfig, error) {
	if value == nil {
		return PodConfig{}, nil
	}
	if value.Kind != yaml.MappingNode {
		return PodConfig{}, fmt.Errorf("%s must be a mapping", podKey)
	}
	fields, err := describedMembers(value, podKey, podKey)
	if err != nil {
		return PodConfig{}, err
	}
	var pod PodConfig
	if pod.Env, err = readPodEnv(fields["env"]); err != nil {
		return PodConfig{}, err
	}
	if pod.Volumes, err = readPodVolumes(fields["volumes"]); err != nil {
		return PodConfig{}, err
	}
	if pod.VolumeMounts, err = readPodMounts(fields["volume_mounts"], pod.Volumes); err != nil {
		return PodConfig{}, err
	}
	readOnlyShares(pod.Volumes, pod.VolumeMounts)
	if pod.ServiceAccount, err = optionalString(fields["service_account"], podKey+".service_account"); err != nil {
		return PodConfig{}, err
	}
	if err := unfilledPlaceholder(podKey+".service_account", pod.ServiceAccount, "the ServiceAccount the pods run as"); err != nil {
		return PodConfig{}, err
	}
	if err := serviceAccountName(podKey+".service_account", pod.ServiceAccount); err != nil {
		return PodConfig{}, err
	}
	if pod.ControllerServiceAccount, err = optionalString(fields["controller_service_account"], podKey+".controller_service_account"); err != nil {
		return PodConfig{}, err
	}
	if err := unfilledPlaceholder(podKey+".controller_service_account", pod.ControllerServiceAccount, "the ServiceAccount the controller's pod runs as"); err != nil {
		return PodConfig{}, err
	}
	if err := serviceAccountName(podKey+".controller_service_account", pod.ControllerServiceAccount); err != nil {
		return PodConfig{}, err
	}
	return pod, nil
}

// unfilledPlaceholder refuses a value still holding a `${…}` placeholder: nothing in Legion expands
// one, so the value would be read as the placeholder's own text — a ServiceAccount no namespace
// has, an audience no service issues a token for — and whatever uses it would refuse it far from
// the configuration that wrote it, in a message naming neither. key is the key as the operator
// wrote it and put what belongs in its place, so the one refusal still reads as the key's own
// sentence. The value is never quoted: one holding a placeholder fits no grammar of the key, and
// what stands around the placeholder need not be a name at all. A value holding no placeholder, an
// unset key's "" included, is no error.
func unfilledPlaceholder(key, value, put string) error {
	if !strings.Contains(value, "${") {
		return nil
	}
	return fmt.Errorf("%s is an unfilled placeholder: put %s in its place", key, put)
}

// dns1123SubdomainName refuses value, key's, where it is set and is no DNS-1123 subdomain, the
// name the API server holds ServiceAccounts, PersistentVolumeClaims and RuntimeClasses to. The
// value is named as written only where it has a key's shape (wordNamed). An unset key's "" is no
// error.
func dns1123SubdomainName(key, value, kind, article string) error {
	if value == "" || len(validation.IsDNS1123Subdomain(value)) == 0 {
		return nil
	}
	return fmt.Errorf("%s is no %s's name: %s is named with lowercase letters, digits, '-' and '.', starting and ending with a letter or digit, in at most 253 characters",
		wordNamed(key, value), kind, article)
}

// serviceAccountName refuses value, key's, where it is set and is no ServiceAccount's name: the API
// server names a ServiceAccount by a DNS-1123 subdomain, as it does a claim (readClaimSource), and
// refuses a pod that names any other, so a name such as `Legion_Cache` or `a/b` would show only
// when the first pod that runs as it was refused, far from the key that wrote it. The value is
// named as written only where it has a key's shape (wordNamed). Its caller refuses a placeholder
// first (unfilledPlaceholder), whose own sentence says what to put there. An unset key's "" is no
// error.
func serviceAccountName(key, value string) error {
	return dns1123SubdomainName(key, value, "ServiceAccount", "a ServiceAccount")
}

// readPodEnv is `pod.env`: a mapping of variable to value, refusing a variable shaped like a
// credential's value (runtime.HoldsSecretValue, as a spec's Env is judged in
// runtime.ValidateSpawnSpec): a credential travels in a Secret, never as a plain value in the pod's
// spec.
//
// One variable is read for its content and not its name alone: runtime.SpendAttributesVariable,
// the operator's own resource attributes, which the runtime appends the launch's issue and role
// to. runtime.SpendAttributesRefusal holds the detector's measured rules, and what it refuses is
// refused here, where a person reads the refusal — under `legion config check` as at boot
// — rather than at a launch nobody watches.
func readPodEnv(value *yaml.Node) (map[string]string, error) {
	const key = podKey + ".env"
	if value == nil {
		return nil, nil
	}
	if value.Kind != yaml.MappingNode {
		return nil, fmt.Errorf("%s must be a mapping of variable to value", key)
	}
	env := map[string]string{}
	for i := 0; i+1 < len(value.Content); i += 2 {
		nameNode, entry := value.Content[i], value.Content[i+1]
		name := nameNode.Value
		// The refusals below name the entry by its position, never its name, as envNameRefusal
		// does: a credential made only of letters, digits and underscores passes envVarName, and
		// these refusals are printed as they are.
		if nameNode.Kind != yaml.ScalarNode || !envVarName.MatchString(name) {
			return nil, envNameRefusal(key, i/2+1)
		}
		var text string
		if entry.Kind != yaml.ScalarNode || entry.Tag == "!!null" || entry.Decode(&text) != nil {
			return nil, fmt.Errorf("%s entry %d: its value must be a string", key, i/2+1)
		}
		switch _, twice := env[name]; {
		case twice:
			return nil, fmt.Errorf("%s entry %d names a variable an earlier entry names", key, i/2+1)
		case runtime.HoldsSecretValue(name):
			return nil, fmt.Errorf("%s entry %d sets a credential-shaped variable: a credential comes from a Secret, so mount one with %s.volumes or name its key in provider_keys",
				key, i/2+1, podKey)
		}
		if name == runtime.SpendAttributesVariable {
			if why := spendAttributesRefusal(text); why != "" {
				return nil, fmt.Errorf("%s sets %s to %s: %s", key, name, spendAttributesRule, why)
			}
		}
		env[name] = text
	}
	return env, nil
}

// readOnlyShares marks a share's own source read-only when no volume_mounts entry mounts it
// writable. A read-only container mount alone leaves the volume writable to the kubelet, which, for
// a claim whose CSI driver's fsGroupPolicy is File, changes the group and mode of every file on the
// share to the pods' fsGroup at each mount (pkg/volume/csi/csi_mounter.go, supportsFSGroup, which
// only the source's readOnly turns off); the source's readOnly also mounts an NFS export `-o ro` on
// the node, and lets a ReadOnlyMany claim attach. A share any mount writes keeps a writable source.
func readOnlyShares(volumes []corev1.Volume, mounts []corev1.VolumeMount) {
	for i := range volumes {
		v := &volumes[i]
		if v.PersistentVolumeClaim == nil && v.NFS == nil {
			continue
		}
		writable := slices.ContainsFunc(mounts, func(m corev1.VolumeMount) bool { return m.Name == v.Name && !m.ReadOnly })
		if v.PersistentVolumeClaim != nil {
			v.PersistentVolumeClaim.ReadOnly = !writable
		} else {
			v.NFS.ReadOnly = !writable
		}
	}
}

// readPodVolumes is `pod.volumes`: each named once, with exactly one source. A name two volumes
// carry is named as written only where it has a key's shape, and by the two volumes' places
// otherwise, since the reader holds a volume's name to no grammar of its own.
func readPodVolumes(value *yaml.Node) ([]corev1.Volume, error) {
	const key = podKey + ".volumes"
	if value == nil {
		return nil, nil
	}
	if value.Kind != yaml.SequenceNode {
		return nil, fmt.Errorf("%s must be an array", key)
	}
	named := map[string]int{}
	volumes := make([]corev1.Volume, 0, len(value.Content))
	for index, entry := range value.Content {
		field := fmt.Sprintf("%s[%d]", key, index)
		if entry.Kind != yaml.MappingNode {
			return nil, fmt.Errorf("%s must be a mapping", field)
		}
		fields, err := describedMembers(entry, field, podKey+".volumes[]")
		if err != nil {
			return nil, err
		}
		var volume corev1.Volume
		if volume.Name, err = requiredString(fields["name"], field+".name", ""); err != nil {
			return nil, err
		}
		earlier, twice := named[volume.Name]
		switch {
		case twice && !keyShape(volume.Name):
			return nil, fmt.Errorf("%s.name is the name %s[%d] carries too: each volume is named once", field, key, earlier)
		case twice:
			return nil, fmt.Errorf("%s names %s twice", key, volume.Name)
		case setCount(fields, volumeSources...) != 1:
			return nil, fmt.Errorf("%s must set exactly one of %s", field, strings.Join(volumeSources, ", "))
		}
		named[volume.Name] = index
		var source objectSource
		switch {
		case fields["secret"] != nil:
			if source, err = readObjectSource(fields["secret"], field+".secret", volumeSecretMembers); err == nil {
				volume.Secret = &corev1.SecretVolumeSource{SecretName: source.name, Items: source.items, DefaultMode: source.mode}
			}
		case fields["config_map"] != nil:
			if source, err = readObjectSource(fields["config_map"], field+".config_map", volumeConfigMapMembers); err == nil {
				volume.ConfigMap = &corev1.ConfigMapVolumeSource{
					LocalObjectReference: corev1.LocalObjectReference{Name: source.name}, Items: source.items, DefaultMode: source.mode,
				}
			}
		case fields["projected"] != nil:
			volume.Projected, err = readProjected(fields["projected"], field+".projected")
		case fields["persistent_volume_claim"] != nil:
			volume.PersistentVolumeClaim, err = readClaimSource(fields["persistent_volume_claim"], field+".persistent_volume_claim")
		default:
			volume.NFS, err = readNFSSource(fields["nfs"], field+".nfs")
		}
		if err != nil {
			return nil, err
		}
		if claim := volume.PersistentVolumeClaim; claim != nil {
			if other := slices.IndexFunc(volumes, func(v corev1.Volume) bool {
				return v.PersistentVolumeClaim != nil && v.PersistentVolumeClaim.ClaimName == claim.ClaimName
			}); other >= 0 {
				// The kubelet mounts a PersistentVolume once per pod, from whichever of the two volume
				// specs it reads last, so one volume's read_only would silently decide the other's.
				claimNamed := " " + claim.ClaimName
				if tokenShaped(claim.ClaimName) {
					// A claim's name is lower-case, and a lower-case token fits it.
					claimNamed = ""
				}
				return nil, fmt.Errorf("%s.persistent_volume_claim.name%s is the claim of %s[%d] too: mount the one volume at each path (volume_mounts takes sub_path) instead of naming the claim twice", field, claimNamed, key, other)
			}
		}
		volumes = append(volumes, volume)
	}
	return volumes, nil
}

// volumeSources are the sources a `pod.volumes` entry may name, exactly one each: an object of the
// daemon's namespace (secret, config_map, projected), or an existing share — a
// PersistentVolumeClaim of the namespace, or an NFS export the nodes reach. The entry's own
// mapping is the key table's `runtime.kubernetes.pod.volumes[]` group, which carries these five
// names beside `name` and is what readPodVolumes accepts, so a source added here is a line added
// there.
var volumeSources = []string{"secret", "config_map", "projected", "persistent_volume_claim", "nfs"}

// readClaimSource is a PersistentVolumeClaim source: the name of a claim the operator made in the
// daemon's namespace, a DNS-1123 subdomain as the API server requires of a claim's name, a name of
// another shape named as written only where it has a key's shape (wordNamed). Whether a pod mounts
// it read-only is its `volume_mounts` entry's (read_only); the source sets nothing of its own.
func readClaimSource(value *yaml.Node, key string) (*corev1.PersistentVolumeClaimVolumeSource, error) {
	if value.Kind != yaml.MappingNode {
		return nil, fmt.Errorf("%s must be a mapping", key)
	}
	fields, err := describedMembers(value, key, podKey+".volumes[].persistent_volume_claim")
	if err != nil {
		return nil, err
	}
	name, err := requiredString(fields["name"], key+".name", "")
	if err != nil {
		return nil, err
	}
	if err := dns1123SubdomainName(key+".name", name, "PersistentVolumeClaim", "a claim"); err != nil {
		return nil, err
	}
	return &corev1.PersistentVolumeClaimVolumeSource{ClaimName: name}, nil
}

// readNFSSource is an NFS source: the server, an IP address or a DNS name the nodes resolve, with no
// scheme, port, path or brackets (the kubelet mounts `<server>:<path>` and brackets an IPv6
// address itself), never an IPv4 address in IPv6 form (`::ffff:a.b.c.d`, which the kubelet reads as
// IPv4 and leaves unbracketed), and the export's clean absolute path. Whether a pod mounts it read-only is its
// `volume_mounts` entry's (read_only).
func readNFSSource(value *yaml.Node, key string) (*corev1.NFSVolumeSource, error) {
	if value.Kind != yaml.MappingNode {
		return nil, fmt.Errorf("%s must be a mapping", key)
	}
	fields, err := describedMembers(value, key, podKey+".volumes[].nfs")
	if err != nil {
		return nil, err
	}
	server, err := requiredString(fields["server"], key+".server", "")
	if err != nil {
		return nil, err
	}
	if err := refuseNonASCIIValue(key+".server", server); err != nil {
		return nil, err
	}
	// The value is not quoted here, for the reason advertise_host's is not (readAdvertiseHost).
	if net.ParseIP(server) == nil && (len(validation.IsDNS1123Subdomain(strings.ToLower(server))) != 0 || numericLastLabel(server)) {
		return nil, fmt.Errorf("%s.server must be an IP address or a DNS name, with no scheme, port, path or brackets", key)
	}
	if ip := net.ParseIP(server); ip != nil && ip.To4() != nil && strings.Contains(server, ":") {
		return nil, fmt.Errorf("%s.server %q is an IPv4 address in IPv6 form, which the kubelet mounts unbracketed and mount.nfs cannot parse: write %s", key, server, ip.To4())
	}
	if IsLoopbackHost(server) || isUnspecifiedHost(server) {
		return nil, fmt.Errorf("%s.server %s is the node itself or no address: the node's kubelet mounts the share, so name the server's own address", key, server)
	}
	exportPath, err := requiredString(fields["path"], key+".path", "")
	if err != nil {
		return nil, err
	}
	if !path.IsAbs(exportPath) || path.Clean(exportPath) != exportPath {
		// The path is not quoted: one that is no clean absolute path need not be a path at all.
		return nil, fmt.Errorf("%s.path must be a clean absolute path", key)
	}
	return &corev1.NFSVolumeSource{Server: server, Path: exportPath}, nil
}

// numericLastLabel reports whether host, not an IP address in Go's strict form, still ends in an
// all-digit label or a 0x one: glibc's resolver reads `010.0.0.2`, `1.2.3` and `0x0a000002` as IPv4
// addresses (inet_aton's octal, short and hexadecimal forms), so the node would mount another
// address than the one written. No DNS name a server is reached by ends so.
func numericLastLabel(host string) bool {
	labels := strings.Split(strings.TrimSuffix(host, "."), ".")
	last := strings.ToLower(labels[len(labels)-1])
	if strings.HasPrefix(last, "0x") {
		return true
	}
	return last != "" && strings.Trim(last, "0123456789") == ""
}

// setCount is how many of names fields sets.
func setCount(fields map[string]*yaml.Node, names ...string) int {
	count := 0
	for _, name := range names {
		if fields[name] != nil {
			count++
		}
	}
	return count
}

// objectSource is a Secret or ConfigMap source as `pod.volumes` names it: the object, the keys it
// projects, each with the file it becomes (every key, each a file of its own name, when it lists
// none), and the mode of every file, nil for the API server's default (0644).
type objectSource struct {
	name  string
	items []corev1.KeyToPath
	mode  *int32
}

// readObjectSource is a Secret or ConfigMap source, read under the mapping its place in the block
// makes it: described is that place's own key-table group, read by the call site's own reader
// below, since the four places a source stands in are four groups — a volume's `secret` and its
// `config_map`, which take default_mode, and a projected source's two, which do not, Kubernetes
// setting the mode of a projected volume's files for the whole volume and never per source. The
// group decides which names the mapping may carry, so deriving it from one of the four, as this
// read did, left the other three's keys out of `legion config reference` and the page generated
// from it.
func readObjectSource(value *yaml.Node, key string, described func(*yaml.Node, string) (map[string]*yaml.Node, error)) (objectSource, error) {
	if value.Kind != yaml.MappingNode {
		return objectSource{}, fmt.Errorf("%s must be a mapping", key)
	}
	fields, err := described(value, key)
	if err != nil {
		return objectSource{}, err
	}
	var source objectSource
	if source.name, err = requiredString(fields["name"], key+".name", ""); err != nil {
		return objectSource{}, err
	}
	if mode := fields["default_mode"]; mode != nil {
		if source.mode, err = readFileMode(mode, key+".default_mode"); err != nil {
			return objectSource{}, err
		}
	}
	items := fields["items"]
	if items == nil {
		return source, nil
	}
	if items.Kind != yaml.SequenceNode {
		return objectSource{}, fmt.Errorf("%s.items must be an array", key)
	}
	for index, entry := range items.Content {
		field := fmt.Sprintf("%s.items[%d]", key, index)
		if entry.Kind != yaml.MappingNode {
			return objectSource{}, fmt.Errorf("%s must be a mapping", field)
		}
		item, err := describedMembers(entry, field, podKey+".volumes[].secret.items[]")
		if err != nil {
			return objectSource{}, err
		}
		var one corev1.KeyToPath
		if one.Key, err = requiredString(item["key"], field+".key", ""); err != nil {
			return objectSource{}, err
		}
		if one.Path, err = requiredString(item["path"], field+".path", ""); err != nil {
			return objectSource{}, err
		}
		source.items = append(source.items, one)
	}
	return source, nil
}

// The four members readers a source's place names (readObjectSource): a volume's own `secret` and
// `config_map`, which take default_mode, and a projected source's `secret` and `config_map`,
// which do not. Each names its group as a constant of its own, which is what carries every one of
// those keys into `legion config reference` and holds the four to the key table
// (TestNoKeyBypassesTheKeyTable).

func volumeSecretMembers(value *yaml.Node, key string) (map[string]*yaml.Node, error) {
	return describedMembers(value, key, podKey+".volumes[].secret")
}

func volumeConfigMapMembers(value *yaml.Node, key string) (map[string]*yaml.Node, error) {
	return describedMembers(value, key, podKey+".volumes[].config_map")
}

func projectedSecretMembers(value *yaml.Node, key string) (map[string]*yaml.Node, error) {
	return describedMembers(value, key, podKey+".volumes[].projected.sources[].secret")
}

func projectedConfigMapMembers(value *yaml.Node, key string) (map[string]*yaml.Node, error) {
	return describedMembers(value, key, podKey+".volumes[].projected.sources[].config_map")
}

// modeWord is a default_mode a refusal may name as written: a short number as an operator writes
// one, a sign, then a digit and at most six letters, digits or "_" (`440`, `0o448`, `0x120`,
// `-0440`). A value of any other shape need not be a number at all, so its refusal names it by
// the key alone.
var modeWord = regexp.MustCompile(`^[-+]?[0-9][0-9A-Za-z_]{0,6}$`)

// readFileMode is a volume's default_mode: octal digits after YAML 1.1's leading 0 (kubectl's
// spelling) or YAML 1.2's 0o, from 0 to 0777, the bits the API server admits, written as a YAML
// integer or as a string ("0440", the one octal spelling a block written as JSON can carry). A
// mode written in decimal is refused rather than read, quoted or not: `440` is 0670, which would
// let the file's group write it. The refusal quotes the value only where it has a number's shape
// (modeWord).
func readFileMode(value *yaml.Node, key string) (*int32, error) {
	digits, octal := strings.CutPrefix(value.Value, "0o")
	if !octal {
		if digits, octal = strings.CutPrefix(value.Value, "0"); octal && digits == "" {
			digits = "0"
		}
	}
	mode, err := strconv.ParseUint(digits, 8, 32)
	if value.Kind != yaml.ScalarNode || (value.Tag != "!!int" && value.Tag != "!!str") || !octal || err != nil || mode > 0o777 {
		got := "a value that is no number"
		switch {
		case value.Kind == yaml.MappingNode:
			got = "a mapping"
		case value.Kind == yaml.SequenceNode:
			got = "a sequence"
		case modeWord.MatchString(value.Value):
			got = strconv.Quote(value.Value)
		}
		return nil, fmt.Errorf(`%s must be a file mode in octal digits with a leading 0 or 0o, from 0 to 0777, such as 0440 or "0440"; got %s`, key, got)
	}
	bits := int32(mode)
	return &bits, nil
}

// readProjected is a projected volume: one or more sources, each exactly one of a ServiceAccount
// token, a Secret, or a ConfigMap.
func readProjected(value *yaml.Node, key string) (*corev1.ProjectedVolumeSource, error) {
	if value.Kind != yaml.MappingNode {
		return nil, fmt.Errorf("%s must be a mapping", key)
	}
	fields, err := describedMembers(value, key, podKey+".volumes[].projected")
	if err != nil {
		return nil, err
	}
	sources := fields["sources"]
	switch {
	case sources != nil && sources.Kind != yaml.SequenceNode:
		return nil, fmt.Errorf("%s.sources must be an array", key)
	case sources == nil || len(sources.Content) == 0:
		return nil, fmt.Errorf("%s.sources must name at least one source", key)
	}
	projected := &corev1.ProjectedVolumeSource{}
	for index, entry := range sources.Content {
		field := fmt.Sprintf("%s.sources[%d]", key, index)
		if entry.Kind != yaml.MappingNode {
			return nil, fmt.Errorf("%s must be a mapping", field)
		}
		kinds, err := describedMembers(entry, field, podKey+".volumes[].projected.sources[]")
		if err != nil {
			return nil, err
		}
		if setCount(kinds, "service_account_token", "secret", "config_map") != 1 {
			return nil, fmt.Errorf("%s must set exactly one of service_account_token, secret, config_map", field)
		}
		var source corev1.VolumeProjection
		var object objectSource
		switch {
		case kinds["service_account_token"] != nil:
			source.ServiceAccountToken, err = readTokenProjection(kinds["service_account_token"], field+".service_account_token")
		case kinds["secret"] != nil:
			if object, err = readObjectSource(kinds["secret"], field+".secret", projectedSecretMembers); err == nil {
				source.Secret = &corev1.SecretProjection{LocalObjectReference: corev1.LocalObjectReference{Name: object.name}, Items: object.items}
			}
		default:
			if object, err = readObjectSource(kinds["config_map"], field+".config_map", projectedConfigMapMembers); err == nil {
				source.ConfigMap = &corev1.ConfigMapProjection{LocalObjectReference: corev1.LocalObjectReference{Name: object.name}, Items: object.items}
			}
		}
		if err != nil {
			return nil, err
		}
		projected.Sources = append(projected.Sources, source)
	}
	return projected, nil
}

// minTokenExpiry is the shortest lifetime, in seconds, the API server issues a projected
// ServiceAccount token for.
const minTokenExpiry = 600

// readTokenProjection is a projected ServiceAccount token: the file it is written to, and the
// audience and lifetime it is issued for when set (the API server's own audience and default
// lifetime when not). An audience still holding a ${…} placeholder is refused: nothing in Legion
// expands one, so the pod would carry a token for the placeholder's text and every call made with
// it would be refused.
func readTokenProjection(value *yaml.Node, key string) (*corev1.ServiceAccountTokenProjection, error) {
	if value.Kind != yaml.MappingNode {
		return nil, fmt.Errorf("%s must be a mapping", key)
	}
	fields, err := describedMembers(value, key, podKey+".volumes[].projected.sources[].service_account_token")
	if err != nil {
		return nil, err
	}
	token := &corev1.ServiceAccountTokenProjection{}
	if token.Path, err = requiredString(fields["path"], key+".path", ""); err != nil {
		return nil, err
	}
	if token.Audience, err = optionalString(fields["audience"], key+".audience"); err != nil {
		return nil, err
	}
	if err := unfilledPlaceholder(key+".audience", token.Audience, "the audience the token is for"); err != nil {
		return nil, err
	}
	expiry, err := readInt(fields["expiration_seconds"], key+".expiration_seconds")
	switch {
	case err != nil:
		return nil, err
	case expiry != nil && *expiry <= 0:
		return nil, fmt.Errorf("%s.expiration_seconds must be a positive integer", key)
	case expiry != nil && *expiry < minTokenExpiry:
		return nil, fmt.Errorf("%s.expiration_seconds must be at least %d: the API server issues no projected token for less than 10 minutes", key, minTokenExpiry)
	case expiry != nil:
		seconds := int64(*expiry)
		token.ExpirationSeconds = &seconds
	}
	return token, nil
}

// readPodMounts is `pod.volume_mounts`: each a volume of `pod.volumes` at a clean absolute path no
// other mount of the operator's takes. A `volume` that names no volume is named as written only
// where it has a key's shape, and a `mount_path` that is no clean absolute path never, since
// neither then fits a grammar of its key.
func readPodMounts(value *yaml.Node, volumes []corev1.Volume) ([]corev1.VolumeMount, error) {
	const key = podKey + ".volume_mounts"
	if value == nil {
		return nil, nil
	}
	if value.Kind != yaml.SequenceNode {
		return nil, fmt.Errorf("%s must be an array", key)
	}
	declared := map[string]bool{}
	for _, volume := range volumes {
		declared[volume.Name] = true
	}
	mountedBy := map[string]string{}
	mounts := make([]corev1.VolumeMount, 0, len(value.Content))
	for index, entry := range value.Content {
		field := fmt.Sprintf("%s[%d]", key, index)
		if entry.Kind != yaml.MappingNode {
			return nil, fmt.Errorf("%s must be a mapping", field)
		}
		fields, err := describedMembers(entry, field, podKey+".volume_mounts[]")
		if err != nil {
			return nil, err
		}
		mount := corev1.VolumeMount{ReadOnly: true}
		if mount.Name, err = requiredString(fields["volume"], field+".volume", ""); err != nil {
			return nil, err
		}
		switch {
		case !declared[mount.Name] && !keyShape(mount.Name):
			return nil, fmt.Errorf("%s.volume names no volume of %s.volumes", field, podKey)
		case !declared[mount.Name]:
			return nil, fmt.Errorf("%s.volume %s names no volume of %s.volumes", field, mount.Name, podKey)
		}
		if mount.MountPath, err = requiredString(fields["mount_path"], field+".mount_path", ""); err != nil {
			return nil, err
		}
		if !path.IsAbs(mount.MountPath) || path.Clean(mount.MountPath) != mount.MountPath {
			return nil, fmt.Errorf("%s.mount_path must be a clean absolute path", field)
		}
		if earlier, taken := mountedBy[mount.MountPath]; taken {
			// A clean absolute path is the key's one grammar, which "/" and a token fit, so the
			// path is named only where it has a path's shape (pathShape).
			if !pathShape(mount.MountPath) {
				return nil, fmt.Errorf("%s.mount_path is also %s's", field, earlier)
			}
			return nil, fmt.Errorf("%s.mount_path %s is also %s's", field, mount.MountPath, earlier)
		}
		mountedBy[mount.MountPath] = field
		if mount.SubPath, err = optionalString(fields["sub_path"], field+".sub_path"); err != nil {
			return nil, err
		}
		if readOnly := fields["read_only"]; readOnly != nil {
			if readOnly.Tag != "!!bool" || readOnly.Decode(&mount.ReadOnly) != nil {
				return nil, fmt.Errorf("%s.read_only must be true or false", field)
			}
		}
		mounts = append(mounts, mount)
	}
	return mounts, nil
}

// resolveKubernetes settles `runtime: kubernetes`: the keys outside the block every pod needs, and
// the block, its kubeconfig resolved against the file's directory and both pods' reservations
// filled — the file's cpu, memory, ephemeral storage and their requests where it set them, the
// default for each field it left out, except a cpu or memory request beside a limit the file set,
// which takes that limit (settledRequest: a file that raises a limit alone keeps the pod
// Guaranteed) — so the daemon translates two complete reservations and never one with a side
// missing. A pod whose settled request exceeds its limit is refused naming both keys, since the
// API server would refuse the pod (the file set one of the two, or both: the defaults never
// exceed). The file's own block (file.Kubernetes) keeps only what the file set, which
// resolveControllerLaunch reads to tell a controller the operator sized from one the default sized.
func resolveKubernetes(file fileConfig, configDir string, cfg *Config) error {
	if err := checkKubernetesKeys(file); err != nil {
		return err
	}
	block := *file.Kubernetes
	if block.Kubeconfig != "" {
		block.Kubeconfig = underConfig(block.Kubeconfig, configDir)
	}
	set, defaults := file.Kubernetes.Resources, DefaultResources()
	block.Resources = PodResources{
		Issue:      settleResources(set.Issue, defaults.Issue),
		Controller: settleResources(set.Controller, defaults.Controller),
	}
	for _, pod := range []struct {
		key     string
		settled Reservation
	}{{"issue", block.Resources.Issue}, {"controller", block.Resources.Controller}} {
		if err := requestsUnderLimits(kubernetesKey+".resources."+pod.key, pod.settled); err != nil {
			return err
		}
	}
	cfg.Runtime = Runtime{Name: "kubernetes", Kubernetes: &block}
	return nil
}

// settledRequest is a cpu or memory request as resolveKubernetes settles it for a role the file
// names: the file's request where it set one; else the file's limit where it set that, so a raised
// limit alone is requested in full; else the default's request, so a field the file never touched
// keeps the default's shape, whatever request it carries.
func settledRequest(request, limit, defaultRequest string) string {
	return cmp.Or(request, limit, defaultRequest)
}

// settleResources is the reservation set settled over defaults: each limit and ephemeral-storage
// request set gives, else the default's; each cpu or memory request as settledRequest settles it.
func settleResources(set, defaults Reservation) Reservation {
	return Reservation{
		CPU: cmp.Or(set.CPU, defaults.CPU), CPURequest: settledRequest(set.CPURequest, set.CPU, defaults.CPURequest),
		Memory: cmp.Or(set.Memory, defaults.Memory), MemoryRequest: settledRequest(set.MemoryRequest, set.Memory, defaults.MemoryRequest),
		EphemeralStorage:        cmp.Or(set.EphemeralStorage, defaults.EphemeralStorage),
		EphemeralStorageRequest: cmp.Or(set.EphemeralStorageRequest, defaults.EphemeralStorageRequest),
	}
}

// requestsUnderLimits refuses a settled reservation whose cpu, memory or ephemeral-storage request
// exceeds its limit, naming both keys under prefix, since the API server would refuse the pod.
func requestsUnderLimits(prefix string, settled Reservation) error {
	for _, bound := range []struct{ requestKey, request, limitKey, limit string }{
		{"cpu_request", settled.CPURequest, "cpu", settled.CPU},
		{"memory_request", settled.MemoryRequest, "memory", settled.Memory},
		{"ephemeral_storage_request", settled.EphemeralStorageRequest, "ephemeral_storage", settled.EphemeralStorage},
	} {
		request, limit := resource.MustParse(bound.request), resource.MustParse(bound.limit)
		if request.Cmp(limit) > 0 {
			// A quantity of many digits holds a token's run, which a refusal never prints.
			named := func(quantity string) string {
				if tokenShaped(quantity) {
					return ""
				}
				return " " + quantity
			}
			return fmt.Errorf("%s.%s%s exceeds %s%s", prefix, bound.requestKey, named(bound.request), bound.limitKey, named(bound.limit))
		}
	}
	return nil
}

// secretDataKey is what Kubernetes accepts as a Secret's data key.
var secretDataKey = regexp.MustCompile(`^[-._a-zA-Z0-9]+$`)

const (
	sessionStoreKey    = kubernetesKey + ".session_store"
	sessionDSNKey      = kubernetesKey + ".session_dsn_secret"
	sessionDatabaseKey = kubernetesKey + ".session_database"
)

// readSessionStore reads `session_store` with the one key its kind carries: `session_dsn_secret`,
// the providers Secret's key holding the session database's whole URL, under `postgres`;
// `session_database`, the Cloud SQL instance, database and IAM login each pod signs in as, and
// the Google service account, if the block names one, that the pod impersonates to sign in as that
// login, under `cloudsql-iam`. Each kind names its own key and refuses the other's: an inert key is
// refused, never ignored. The store is required, and must keep sessions in a database: `pvc`,
// which an omitted `session_store` also settles to, is refused rather than taken as a silent default
// (INFRA-80). It kept each session as a file on the issue's disk, and that disk is now the pod's
// own generic ephemeral volume, deleted with it: the file would die with the pod, and the next
// launch would find no session to resume, so the claim would start a fresh agent without that
// conversation (internal/supervise's startFresh).
func readSessionStore(store, dsnSecret, database *yaml.Node) (ompsessions.Store, error) {
	name, err := readString(store, sessionStoreKey)
	if err != nil {
		return ompsessions.Store{}, err
	}
	kind := ompsessions.StoreVolume
	if name != nil {
		kind = ompsessions.StoreKind(*name)
	}
	switch kind {
	case ompsessions.StorePostgres, ompsessions.StoreCloudSQLIAM:
	case ompsessions.StoreVolume:
		return ompsessions.Store{}, errors.New(sessionStoreKey + " must name a store that keeps sessions in a database, and is required (INFRA-80):" +
			" an issue pod's disk is the pod's own ephemeral volume, deleted with the pod, so a session kept as a file on it ('pvc', also what an omitted session_store means) dies with it," +
			" and the next launch finds no session to resume, so the claim starts a fresh agent without that conversation (internal/supervise's startFresh)")
	default:
		// A name this runtime does not take is told the two it does, and not `pvc`: the kind above
		// refuses that one by name with its own reason, and a list of accepted values that holds a
		// refused one sends an operator who mistyped to a value the next line would refuse again.
		return ompsessions.Store{}, errors.New(sessionStoreKey + " must be 'postgres' or 'cloudsql-iam'")
	}
	if dsnSecret != nil && kind != ompsessions.StorePostgres {
		return ompsessions.Store{}, inertSessionKey(sessionDSNKey, kind)
	}
	if database != nil && kind != ompsessions.StoreCloudSQLIAM {
		return ompsessions.Store{}, inertSessionKey(sessionDatabaseKey, kind)
	}
	settled := ompsessions.Store{Kind: kind}
	switch kind {
	case ompsessions.StorePostgres:
		if settled.DSNSecret, err = requiredString(dsnSecret, sessionDSNKey,
			" with runtime.kubernetes.session_store postgres: the key of the providers Secret that holds the session database's postgres:// URL"); err != nil {
			return ompsessions.Store{}, err
		}
		if !secretDataKey.MatchString(settled.DSNSecret) {
			// By the key alone, never its value: a DSN pasted where the key's name goes is the
			// postgres URL itself, its password included, and `legion stop` prints this as it is.
			return ompsessions.Store{}, fmt.Errorf("%s is not a Secret data key ([-._a-zA-Z0-9]+)", sessionDSNKey)
		}
	case ompsessions.StoreCloudSQLIAM:
		if settled.Database, err = readSessionDatabase(database); err != nil {
			return ompsessions.Store{}, err
		}
	}
	return settled, nil
}

// inertSessionKey refuses a session-store key the chosen kind does not use, naming both.
func inertSessionKey(key string, kind ompsessions.StoreKind) error {
	return fmt.Errorf("%s is not used when %s is %s; remove it", key, sessionStoreKey, kind)
}

// readSessionDatabase reads `session_database` under `cloudsql-iam`: the instance's connection
// name, project:region:instance or domain:project:region:instance, which the pod's proxy dials
// (internal/sessionproxy) and which must pass ompsessions.ValidInstance, the connector's own rule;
// the database in it; the IAM login the pod signs in as; `impersonate_service_account`, the
// Google service account the pod's proxy impersonates with the pod's own credentials and signs in
// as; and `writer_audience`, the audience of the projected ServiceAccount token only the pod's
// launcher reads, which the proxy exchanges at Google's security token service to impersonate
// that account in place of the pod's own credentials. The first three are required, since no pod
// can reach the database without them; the last two are optional, and without them each pod
// signs in as itself. A named account must be a service account's email by
// ompsessions.ServiceAccountLogin, the rule the proxy holds to as well, and `user` must then be
// that account's login: the proxy signs in as the account it impersonates, so any other login,
// let through here, would fail every generation's first dial instead. A named audience must be a
// workload identity provider's full resource name by ompsessions.ValidWriterAudience, the rule the
// launcher and the proxy hold to as well, and needs `impersonate_service_account`: the writer
// token signs in only by impersonating that account, so without one it would sign in as nobody.
func readSessionDatabase(value *yaml.Node) (ompsessions.Database, error) {
	if value == nil {
		return ompsessions.Database{}, errors.New(sessionDatabaseKey +
			" is required with runtime.kubernetes.session_store cloudsql-iam: the Cloud SQL instance, the database in it, and the IAM login each pod signs in as")
	}
	if value.Kind != yaml.MappingNode {
		return ompsessions.Database{}, errors.New(sessionDatabaseKey + " must be a mapping")
	}
	fields, err := describedMembers(value, sessionDatabaseKey, sessionDatabaseKey)
	if err != nil {
		return ompsessions.Database{}, err
	}
	var database ompsessions.Database
	if database.Instance, err = requiredString(fields["instance"], sessionDatabaseKey+".instance",
		": the Cloud SQL instance the pod's session proxy dials"); err != nil {
		return ompsessions.Database{}, err
	}
	if database.Name, err = requiredString(fields["name"], sessionDatabaseKey+".name",
		": the database in that instance"); err != nil {
		return ompsessions.Database{}, err
	}
	if database.User, err = requiredString(fields["user"], sessionDatabaseKey+".user",
		": the IAM login each pod signs in as"); err != nil {
		return ompsessions.Database{}, err
	}
	if database.ImpersonateServiceAccount, err = optionalString(fields["impersonate_service_account"],
		sessionDatabaseKey+".impersonate_service_account"); err != nil {
		return ompsessions.Database{}, err
	}
	if database.WriterAudience, err = optionalString(fields["writer_audience"],
		sessionDatabaseKey+".writer_audience"); err != nil {
		return ompsessions.Database{}, err
	}
	// None of these refusals quotes the value: a DSN pasted as the instance (a key=value DSN with
	// its password among them), a key pasted as the account or the audience, would print. A value
	// holding "@", "/", "?" or "://" is named as a DSN or a URL, the shape such a paste has.
	if strings.ContainsAny(database.Instance, "@/?") || strings.Contains(database.Instance, "://") {
		return ompsessions.Database{}, fmt.Errorf("%s.instance must be the Cloud SQL instance's connection name, project:region:instance, or domain:project:region:instance for a domain-scoped project; it holds an \"@\", \"/\" or \"?\", as a DSN or a URL does", sessionDatabaseKey)
	}
	if !ompsessions.ValidInstance(database.Instance) {
		return ompsessions.Database{}, fmt.Errorf("%s.instance must be the Cloud SQL instance's connection name, project:region:instance, or domain:project:region:instance for a domain-scoped project", sessionDatabaseKey)
	}
	if database.WriterAudience != "" {
		if !ompsessions.ValidWriterAudience(database.WriterAudience) {
			return ompsessions.Database{}, fmt.Errorf("%s.writer_audience must be a workload identity provider's full resource name, %s",
				sessionDatabaseKey, ompsessions.WriterAudienceForm)
		}
		if database.ImpersonateServiceAccount == "" {
			return ompsessions.Database{}, fmt.Errorf("%s.writer_audience needs %s.impersonate_service_account:"+
				" the writer token signs in to Cloud SQL only by impersonating that service account", sessionDatabaseKey, sessionDatabaseKey)
		}
	}
	if database.ImpersonateServiceAccount == "" {
		return database, nil
	}
	login, ok := ompsessions.ServiceAccountLogin(database.ImpersonateServiceAccount)
	if !ok {
		return ompsessions.Database{}, fmt.Errorf("%s.impersonate_service_account must be a Google service account's email, such as <name>@<project>.iam.gserviceaccount.com", sessionDatabaseKey)
	}
	if database.User != login {
		// The login is the account's email, which holds no bound on its name, so it is quoted only
		// where it holds no token's run.
		if tokenShaped(login) {
			return ompsessions.Database{}, fmt.Errorf("%s.user must be Cloud SQL's IAM login for the service account impersonate_service_account names, its email without .gserviceaccount.com", sessionDatabaseKey)
		}
		return ompsessions.Database{}, fmt.Errorf("%s.user must be %q: Cloud SQL's IAM login for the service account impersonate_service_account names is its email without .gserviceaccount.com", sessionDatabaseKey, login)
	}
	return database, nil
}

// readQuantity reads a positive Kubernetes quantity as the file wrote it, "" when unset. A bare
// YAML number (`issue_volume: 20`) is its text. Zero is refused with the negatives: it is no size,
// and the runtime refuses a zero issue volume.
func readQuantity(value *yaml.Node, key string) (string, error) {
	if value == nil || value.Tag == "!!null" {
		return "", nil
	}
	if value.Kind == yaml.ScalarNode {
		if quantity, err := resource.ParseQuantity(value.Value); err == nil && quantity.Sign() > 0 {
			return value.Value, nil
		}
	}
	return "", fmt.Errorf("%s must be a positive Kubernetes quantity (e.g. 20Gi or 500m)", key)
}

func readScheduling(value *yaml.Node) (Scheduling, error) {
	const key = kubernetesKey + ".scheduling"
	if value == nil {
		return Scheduling{}, nil
	}
	if value.Kind != yaml.MappingNode {
		return Scheduling{}, fmt.Errorf("%s must be a mapping", key)
	}
	fields, err := describedMembers(value, key, kubernetesKey+".scheduling")
	if err != nil {
		return Scheduling{}, err
	}
	var scheduling Scheduling
	if scheduling.NodeSelector, err = readNodeSelector(fields["node_selector"], key+".node_selector"); err != nil {
		return Scheduling{}, err
	}
	if scheduling.Tolerations, err = readTolerations(fields["tolerations"], key+".tolerations"); err != nil {
		return Scheduling{}, err
	}
	if scheduling.PriorityClass, err = optionalString(fields["priority_class"], key+".priority_class"); err != nil {
		return Scheduling{}, err
	}
	return scheduling, nil
}

// readNodeSelector is a mapping of label to value, which the runtime gives every pod as written (a
// microVM pod its own ComputeClass in place of any class this names), and which may not name the
// Legion pool's label: Legion's pods share the cluster's general nodes. A label named twice is
// named as written only where it has a key's shape, and by its line otherwise, since the reader
// holds a label to no grammar of its own.
func readNodeSelector(value *yaml.Node, key string) (map[string]string, error) {
	if value == nil {
		return nil, nil
	}
	refusal := fmt.Errorf("%s must be a mapping of strings", key)
	if value.Kind != yaml.MappingNode {
		return nil, refusal
	}
	var selector map[string]string
	for i := 0; i+1 < len(value.Content); i += 2 {
		label, entry := value.Content[i].Value, value.Content[i+1]
		var text string
		if entry.Kind != yaml.ScalarNode || entry.Tag == "!!null" || entry.Decode(&text) != nil {
			return nil, refusal
		}
		if label == poolLabel {
			return nil, fmt.Errorf("%s must not set %s: Legion's pods share the cluster's general nodes, and the retired Legion pool's label would set them apart on nodes of their own", key, poolLabel)
		}
		if _, exists := selector[label]; exists {
			if !keyShape(label) {
				return nil, fmt.Errorf("%s names the label at line %d twice", key, value.Content[i].Line)
			}
			return nil, fmt.Errorf("%s names %s twice", key, label)
		}
		if selector == nil {
			selector = map[string]string{}
		}
		selector[label] = text
	}
	return selector, nil
}

// readTolerations reads the scheduling tolerations: each a key, operator Equal or Exists, an
// effect, and a value only under Equal.
func readTolerations(value *yaml.Node, key string) ([]Toleration, error) {
	if value == nil {
		return nil, nil
	}
	if value.Kind != yaml.SequenceNode {
		return nil, fmt.Errorf("%s must be an array", key)
	}
	tolerations := make([]Toleration, 0, len(value.Content))
	for index, entry := range value.Content {
		field := fmt.Sprintf("%s[%d]", key, index)
		if entry.Kind != yaml.MappingNode {
			return nil, fmt.Errorf("%s must be a mapping", field)
		}
		fields, err := describedMembers(entry, field, kubernetesKey+".scheduling.tolerations[]")
		if err != nil {
			return nil, err
		}
		var toleration Toleration
		for _, part := range []struct {
			name   string
			target *string
		}{
			{"key", &toleration.Key}, {"operator", &toleration.Operator},
			{"value", &toleration.Value}, {"effect", &toleration.Effect},
		} {
			read, err := readString(fields[part.name], field+"."+part.name)
			if err != nil {
				return nil, err
			}
			if read != nil {
				*part.target = *read
			}
		}
		switch {
		case strings.TrimSpace(toleration.Key) == "":
			return nil, fmt.Errorf("%s.key must not be empty", field)
		case toleration.Operator != "Equal" && toleration.Operator != "Exists":
			return nil, fmt.Errorf("%s.operator must be Equal or Exists", field)
		case toleration.Effect != "NoSchedule" && toleration.Effect != "NoExecute" && toleration.Effect != "PreferNoSchedule":
			return nil, fmt.Errorf("%s.effect must be NoSchedule, NoExecute, or PreferNoSchedule", field)
		case toleration.Operator == "Exists" && toleration.Value != "":
			return nil, fmt.Errorf("%s.value must be omitted with operator Exists", field)
		}
		tolerations = append(tolerations, toleration)
	}
	return tolerations, nil
}

// readResources is the file's own reservations of the two pods the daemon builds: `issue`, every
// issue pod's, and `controller`, the pod a daemon under `controller: daemon` launches
// (resolveControllerLaunch refuses its key otherwise, so the second result says whether the file
// named it, an entry setting no field included). An entry sets any of `cpu` and `memory` (the
// pod's limits), `cpu_request` and `memory_request` (what the scheduler reserves of each, at most
// its limit), `ephemeral_storage` (the pod's limit on the node's disk) and
// `ephemeral_storage_request` (what the scheduler reserves of it); what it leaves out is "" here
// and settled by resolveKubernetes, which also holds each request to its limit. A workflow role's
// key, the shape before an issue pod ran in one container, and a role entry's `requests` and
// `limits` mappings, the shape before that, are known so that each is refused naming the key that
// replaced it.
func readResources(value *yaml.Node) (PodResources, bool, error) {
	const key = kubernetesKey + ".resources"
	var resources PodResources
	if value == nil {
		return resources, false, nil
	}
	if value.Kind != yaml.MappingNode {
		return resources, false, fmt.Errorf("%s must be a mapping of issue and controller to each pod's cpu and memory reservation", key)
	}
	seen := map[string]bool{}
	for i := 0; i+1 < len(value.Content); i += 2 {
		name, entry := value.Content[i].Value, value.Content[i+1]
		var into *Reservation
		switch {
		case name == "issue":
			into = &resources.Issue
		case name == string(claim.RoleController):
			into = &resources.Controller
		case claim.IsBuiltin(claim.Role(name)):
			return resources, false, fmt.Errorf("%s.%s is gone: an issue pod has one reservation, %s.issue", key, name, key)
		case !keyShape(name):
			return resources, false, fmt.Errorf("%s: it must be issue or controller", unknownKeyAt(value.Content[i], key))
		default:
			return resources, false, fmt.Errorf("%s key %q must be issue or controller", key, name)
		}
		if seen[name] {
			return resources, false, fmt.Errorf("%s names %s twice", key, name)
		}
		seen[name] = true
		field := key + "." + name
		if entry.Kind != yaml.MappingNode {
			return resources, false, fmt.Errorf("%s must be a mapping of cpu and memory", field)
		}
		fields, err := describedMembers(entry, field, kubernetesKey+".resources.<POD>")
		if err != nil {
			return resources, false, err
		}
		for _, gone := range []string{"requests", "limits"} {
			if fields[gone] != nil {
				return resources, false, fmt.Errorf("%s.%s is gone: a reservation is its cpu and memory limits, with cpu_request and memory_request below them where set", field, gone)
			}
		}
		if *into, err = readReservation(fields, field); err != nil {
			return resources, false, err
		}
	}
	return resources, seen[string(claim.RoleController)], nil
}

// readReservation reads a reservation's six quantities from fields, the members of the mapping at
// field: its cpu, memory and ephemeral-storage limits and requests, each empty where unset.
func readReservation(fields map[string]*yaml.Node, field string) (Reservation, error) {
	var read Reservation
	for _, quantity := range []struct {
		key    string
		target *string
	}{
		{"cpu", &read.CPU}, {"cpu_request", &read.CPURequest},
		{"memory", &read.Memory}, {"memory_request", &read.MemoryRequest},
		{"ephemeral_storage", &read.EphemeralStorage}, {"ephemeral_storage_request", &read.EphemeralStorageRequest},
	} {
		var err error
		if *quantity.target, err = readQuantity(fields[quantity.key], field+"."+quantity.key); err != nil {
			return Reservation{}, err
		}
	}
	return read, nil
}

// checkKubernetesKeys refuses a file whose keys outside the block leave a pod unable to run, or
// set something no pod uses. Every URL a pod dials must be one it can reach, so none of them may
// fall back to a loopback default; the host's Oh My Pi has no counterpart in a pod. The Envoy
// bearer's file is required unless the block's agent_secrets sets exchange_audience: then every
// enrolled pod carries an identity its sessions trade for broker tokens of their own, and the
// daemon presents its own broker token to the listener (ListenerPresentsBrokerToken).
func checkKubernetesKeys(file fileConfig) error {
	secrets := file.Kubernetes.AgentSecrets
	exchange := secrets != nil && secrets.ExchangeAudience != ""
	for _, rule := range []struct {
		key    string
		absent bool
		why    string
	}{
		{"daemon_url", file.DaemonURL == nil, "a pod cannot reach the daemon's loopback address"},
		{"envoy_url", file.EnvoyURL == nil, "a pod cannot reach the loopback listener it defaults to"},
		{"nats_urls", len(file.NatsURLs) == 0, "every pod's Envoy client connects to NATS"},
		{"envoy_token_file", file.EnvoyTokenFile == nil && !exchange, "every pod receives the Envoy bearer unless " +
			agentSecretsKey + ".exchange_audience is set, under which each pod's sessions trade their own broker token and the daemon presents its own"},
		{"operator_token_file", file.OperatorTokenFile == nil, "legion claims presents this token, as legion controller start does under controller: operator"},
		{"dispatch_url", file.DispatchURL == nil, "the workflow is what launches every pod"},
		{"github_apps", file.GitHubApps == nil, "every pod's workspace is cloned with the implement App's token"},
		{"projects", file.Projects == nil, "every pod works one issue of one of the projects it names"},
	} {
		if rule.absent {
			return fmt.Errorf("%s is required when runtime is kubernetes: %s", rule.key, rule.why)
		}
	}
	for _, rule := range []struct {
		key string
		set bool
		why string
	}{
		{"omp_invocation", file.OmpInvocation != nil, "every pod runs the worker image's Oh My Pi"},
		{"omp_launch_prefix", file.OmpLaunchPrefix != nil, "every pod runs the worker image's Oh My Pi"},
	} {
		if rule.set {
			return fmt.Errorf("%s is not used when runtime is kubernetes: %s; remove %s", rule.key, rule.why, rule.key)
		}
	}
	return nil
}

// ListenerPresentsBrokerToken reports whether the daemon's own calls to the Envoy listener present
// its broker token, `Authorization: DPoP` beside a proof of each request's URL, rather than the
// bearer envoy_token_file holds: under runtime: kubernetes with no envoy_token_file, which the
// loader takes only where agent_secrets sets exchange_audience (checkKubernetesKeys). The token is
// the daemon's own pod identity traded at the secrets broker, as its Dispatch credential is under
// dispatch_token_broker. Everywhere else the daemon sends the bearer, or no credential where it
// has none.
func (c Config) ListenerPresentsBrokerToken() bool {
	k := c.Runtime.Kubernetes
	return c.EnvoyTokenFile == "" && k != nil && k.AgentSecrets != nil && k.AgentSecrets.ExchangeAudience != ""
}

// checkPodReachable refuses an address pods are handed that no pod can reach. Every pod's shim
// dials the worker stream at tcp://<host>:<worker_stream_port>, the host being AdvertiseHost when
// the file sets one and Bind otherwise, so that host may be neither loopback nor the unspecified
// address. Bind beside an AdvertiseHost is only where the daemon listens, so it may be the
// unspecified address, but not loopback, where no pod reaches the listener at all. Every Legion URL
// a pod is handed - daemon_url, envoy_url, dispatch_url, and each nats_urls entry - must name
// neither: a loopback host is, in a pod, the pod itself, and the unspecified address is no host at
// all. Bind and every one of those hosts must also be ASCII (refuseNonASCIIHost): a pod's HTTP
// client maps a full-width `ｌｏｃａｌｈｏｓｔ` to localhost, which no check here would see.
func checkPodReachable(cfg Config) error {
	key, host, why := "bind", cfg.Bind, "bind the daemon host's own address when runtime is kubernetes"
	if err := refuseNonASCIIValue("bind", cfg.Bind); err != nil {
		return err
	}
	if cfg.AdvertiseHost != "" {
		if IsLoopbackHost(cfg.Bind) {
			return fmt.Errorf("bind %s is loopback, where no pod reaches the worker stream, whatever advertise_host names; bind 0.0.0.0 or the daemon host's own address when runtime is kubernetes", cfg.Bind)
		}
		key, host, why = "advertise_host", cfg.AdvertiseHost, "name the host pods reach it at when runtime is kubernetes"
	}
	if IsLoopbackHost(host) || isUnspecifiedHost(host) {
		return fmt.Errorf("%s %s is not an address a pod can reach, and every pod's shim dials the worker stream at tcp://%s; %s",
			key, host, net.JoinHostPort(host, strconv.Itoa(cfg.WorkerStreamPort)), why)
	}
	addresses := []struct{ key, value string }{
		{"daemon_url", cfg.DaemonURL}, {"envoy_url", cfg.EnvoyURL}, {"dispatch_url", cfg.DispatchURL},
	}
	for _, raw := range cfg.NatsURLs {
		addresses = append(addresses, struct{ key, value string }{"nats_urls", raw})
	}
	for _, address := range addresses {
		parsed, err := url.Parse(address.value)
		if err != nil {
			return fmt.Errorf("%s must be a valid URL", address.key)
		}
		host := parsed.Hostname()
		if err := refuseNonASCIIHost(address.key+" host", parsed); err != nil {
			return err
		}
		var why string
		switch {
		case IsLoopbackHost(host):
			why = "names a loopback host, which in a pod is the pod itself"
		case isUnspecifiedHost(host):
			why = "names the unspecified address, which is no host a pod can dial"
		default:
			continue
		}
		// By its scheme and host alone: the refusal is about the host, and the URL's userinfo is
		// where these keys take a credential, which `legion stop` prints this error with.
		// The scheme and the port are named only where neither holds a token's run: url.Parse
		// takes any scheme of letters, digits, "+", "-" and ".", and a port of any digits.
		if !keyShape(parsed.Scheme) || tokenShaped(parsed.Port()) {
			return fmt.Errorf("%s %s; name the host pods reach it at when runtime is kubernetes", address.key, why)
		}
		named := (&url.URL{Scheme: parsed.Scheme, Host: parsed.Host}).String()
		return fmt.Errorf("%s %s %s; name the host pods reach it at when runtime is kubernetes", address.key, named, why)
	}
	return nil
}
