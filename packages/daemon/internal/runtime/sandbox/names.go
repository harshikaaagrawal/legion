package sandbox

import (
	"crypto/sha256"
	"encoding/hex"
	"maps"
	"regexp"
	"slices"
	"strings"

	"github.com/sjawhar/legion/daemon/internal/claim"
	"github.com/sjawhar/legion/daemon/internal/ghrepo"
	"github.com/sjawhar/legion/daemon/internal/launcher"
	"github.com/sjawhar/legion/daemon/internal/runtime"
	"github.com/sjawhar/legion/daemon/internal/shimwire"
	corev1 "k8s.io/api/core/v1"
)

// The pod's own paths. The issue's disk is the pod's own generic ephemeral volume, created with the
// pod and deleted with it; it is mounted whole at TreeRoot in workspace-init and the pod's one
// launcher container, and no session is on it — every session is a row in the session database the
// deployment names (Options.SessionStore). Workspace-init fills the clone directly on that volume
// from the repository cache and GitHub. An ephemeral issue volume is created with its pod and
// deleted with it (INFRA-80); a kept volume (runtime.kubernetes.sandbox.microvm.keep_volume) is
// carried to the issue's next pod as the last pod left it.
// LauncherDir, LauncherPrivateDir, StateDir, GHConfigDir and AgentSecretsKeyDir are where a
// launcher role's process finds its own launcher token projection, memory-backed private directory
// (where its launcher writes each generation's boot token and launch credentials), state directory,
// gh bundle and agent-secrets key directory. The controller's pod mounts them there in its one
// container, unless the session database names a writer audience (controllerPod.launcherContainer).
// An issue pod's one container runs every workflow role, so it mounts each role's under RolesDir
// (roleDir) instead, and so does the controller's pod for its one role under a writer audience
// (rolesDirLayout). Each role's namespace (`legion launcher role-init`) covers RolesDir and binds
// its own back at these paths, all but the launcher token, which no role's process sees.
// GHConfigDir is the role's gh bundle root (LEGION_GH_OWNERS_DIR): the read-only
// projection of its role Secret's gh files, one directory per entry of the role's gh bundle
// (GitHubHostsKey(dir) as <dir>/ghconfig.HostsFile, GitHubConfigKey(dir) as
// <dir>/ghconfig.ConfigFile, where a dir is a GitHub owner account, a bundle of this daemon
// holding no repository directory), with the bundle's configured renames beside them in the root
// (GitHubPairsKey as ghconfig.PairsFile) and the default owner's directory (GitHubDefaultKey)
// its GH_CONFIG_DIR, and which its gh (the image's `legion gh`) and the clone's `legion
// git-credential` helper read the token that answers for the repository a command names from —
// the owner's own directory, or, for a repository one of those renames moved, the directory of
// the owner it moved to. The helper alone also answers a fork whose owner has no directory with
// the directory of its parent's or else its source's owner, which it reads from GitHub with
// GH_CONFIG_DIR's token. The kubelet rewrites a whole-volume
// Secret projection in place when the Secret changes, and a bind of it sees the rewrite, so the
// refresher's Secret update is what the next gh runs with. CacheRoot is where a repository cache's
// pod mounts its own volume. The
// issue's scratch is `/legion/scratch` (scratchRoot) on its volume, and the roles of the issue
// share it: one temporary directory, one cache home, one data home and one bun install cache,
// `/legion/scratch/{tmp,cache,data,bun/install/cache}`, every role told the same four
// (roleEnvironment). Each agent has its own state home, `/legion/scratch/state/<agent>`
// (roleStateHome), so one agent's browser broker lock cannot block its siblings'.
// The go command's two caches are the issue's too, one pair every role of
// it is told, `/legion/go/build` and `/legion/go/mod` (goBuildCache, goModCache) under
// `/legion/go`, a top-level directory of the volume beside the workspaces, the repositories and
// uv's own (uvPythonRoot, uvCacheDir). The pod's ephemeral storage bounds none of them.
const (
	TreeRoot = "/legion"
	// SessionsSubPath is the sessions directory of a legion-v10.0.0 tree volume, which no pod
	// mounts any more: its one reader is `legion sessions import --tree-volume`, the copy of such
	// a deployment's session files into the session table (SessionOnVolume).
	SessionsSubPath    = "sessions"
	CacheRoot          = "/legion/cache"
	LauncherDir        = launcher.FixedRoot + "/" + launcher.RoleLauncherDir
	LauncherPrivateDir = launcher.FixedRoot + "/" + launcher.RolePrivateDir
	LauncherTokenFile  = launcher.LauncherTokenFile
	GHConfigDir        = launcher.FixedRoot + "/" + launcher.RoleGHDir
	ProvisionDir       = launcher.FixedRoot + "/provision"
	StateDir           = launcher.FixedRoot + "/" + launcher.RoleStateDir
	ProvidersDir       = launcher.FixedRoot + "/providers"
)

// RolesDir is where an issue pod's one container mounts every workflow role's own volumes, one
// directory per role (roleDir), and the role homes volume at RoleHomesDir, as the controller's pod
// does for the controller where the session database names a writer audience (rolesDirLayout).
// `legion launcher --roles-dir` reads each role's launcher token there, and `legion launcher
// role-init` covers the whole directory inside the role's namespaces and binds the role's own gh,
// private, state and agent-secrets directories back at GHConfigDir, LauncherPrivateDir, StateDir
// and AgentSecretsKeyDir, and makes the role's home overlay, temporary directories and own config
// home under its directory of RoleHomesDir. The names under it are internal/launcher's layout
// (launcher.RoleGHDir and its siblings), which both sides read.
const (
	RolesDir     = launcher.FixedRoot + "/roles"
	RoleHomesDir = RolesDir + "/" + launcher.RoleHomesDir
	// TestPGDir is where an issue pod whose deployment sets `runtime.kubernetes.test_postgres`
	// keeps the pod's own PostgreSQL for tests: its data directory and admin socket, on a volume
	// of the pod's own (testPGVolume) — a disk emptyDir, or a generic ephemeral volume of its own
	// where `runtime.kubernetes.test_postgres_disk` sizes one. It is under RolesDir, which every
	// role's namespace covers, so no role's process reaches the cluster's files — a role that
	// could write postgresql.auto.conf would have the launcher load it, outside every role
	// namespace, at the server's next start.
	TestPGDir = RolesDir + "/" + launcher.TestPGDirName
	// TestPGLogFile is where `legion launcher role-init` binds that cluster's server log, the one
	// file, read-only, in every role's namespace of such a pod, over the empty file the worker
	// image makes there; the launcher names it to every role as launcher.TestPGLogVariable. No
	// container mounts anything at it, and legionMountPaths fences it all the same, since an
	// operator's mount there would turn that bind into a refusal of every role's start.
	TestPGLogFile = launcher.FixedRoot + "/" + launcher.RoleTestPGLog
	// WorkloadIdentityDir is where a microVM issue pod whose deployment names the metadata
	// endpoint (runtime.kubernetes.sandbox.microvm.metadata) mounts, read-only, the projected
	// ServiceAccount token its launcher exchanges for a Google one (workloadIdentityTokenVolume),
	// at launcher.WorkloadIdentityTokenFile in it, the file the launcher reads under its roles
	// directory. It is under RolesDir, which every role's namespace covers, so no role's process
	// reads the token: a role that could would hold the pod's Google identity without the endpoint.
	// The controller's pod mounts the token at ControllerWorkloadIdentityDir instead where its
	// launcher runs the single-role form, which has no roles directory.
	WorkloadIdentityDir = RolesDir + "/" + launcher.WorkloadIdentityDirName
	// ControllerWorkloadIdentityDir is where the project controller's pod, run in a microVM whose
	// deployment names the metadata endpoint, mounts that same projected token, read-only, at
	// launcher.WorkloadIdentityTokenFile in it, where its launcher runs the single-role form: that
	// launcher's fixed path under launcher.FixedRoot, as WorkloadIdentityDir is the roles
	// launcher's under its roles directory (controllerPod.launcherContainer). That form has no
	// role namespaces, so its agent can read the token. That gives the agent no identity it lacks:
	// the endpoint its launcher serves it hands it access tokens of the same Workload Identity
	// principal.
	ControllerWorkloadIdentityDir = launcher.FixedRoot + "/" + launcher.WorkloadIdentityDirName
	// SessionWriterDir is where a pod whose session database names a writer audience
	// (ompsessions.Database.WriterAudience) mounts, read-only, the projected ServiceAccount token
	// of that audience (sessionWriterTokenVolume), at launcher.SessionWriterTokenFile in it: the
	// file the launcher reads under its roles directory and gives to its session proxy alone,
	// which exchanges it to impersonate the session database's service account. It is under
	// RolesDir, which every role's namespace covers, so no role's process reads the token: a role
	// that could would write every session of the project's session database.
	SessionWriterDir = RolesDir + "/" + launcher.SessionWriterDirName
	// HomeMountsDir is where an issue pod's roles container mounts every volume that belongs at
	// or under the image's home (homeMountsView), and where `legion launcher role-init` finds
	// each to bind it back at its own path under the role's home overlay.
	HomeMountsDir = launcher.HomeMountsDir
	// RoleProbeDir is where the image probe's pod mounts a disk volume of its own, as an issue
	// pod mounts its role homes volume, for `legion probe-image --role-namespaces` to run one role
	// generation's namespaces over (launcher.CheckRoleNamespaces).
	RoleProbeDir = launcher.FixedRoot + "/role-probe"
)

// roleDir is role's own directory of a pod's one container that runs the launcher's roles-dir
// form (rolesDirLayout), under RolesDir: its launcher token and gh projections of its role Secret,
// read-only, and its memory-backed private, state and agent-secrets key directories, the last only
// in a pod enrolled with the secrets broker, each one volume's mount at that name of launcher's
// layout.
func roleDir(role claim.Role) string { return RolesDir + "/" + string(role) }

// homeMountsView is mounts as a container that runs the launcher's roles-dir form carries them (an
// issue pod's roles container, and the controller's under a writer audience): every mount at or
// under the image's home (podHome) at the same path relative to HomeMountsDir instead
// (containerHomePath), so the home itself carries no mount, and every other mount as it is.
// `legion launcher role-init` binds each back at its own path under the role's home overlay.
func homeMountsView(mounts []corev1.VolumeMount) []corev1.VolumeMount {
	out := slices.Clone(mounts)
	for i := range out {
		out[i].MountPath = containerHomePath(out[i].MountPath)
	}
	return out
}

// containerHomePath is where an issue pod's roles container, outside every role's namespaces,
// holds what a role sees at path: a path at or under the image's home is under HomeMountsDir,
// and any other path is the same in both views.
func containerHomePath(path string) string {
	if path == podHome {
		return HomeMountsDir
	}
	if rest, ok := strings.CutPrefix(path, podHome+"/"); ok {
		return HomeMountsDir + "/" + rest
	}
	return path
}

// AgentSecretsKeyDir is the memory-backed directory a role's agent-secrets key and enrollment id
// live in, and AgentSecretsTokenDir where the pod's projected token for the broker's audience is
// mounted, as AgentSecretsTokenFile. The key directory is each role's own; the token is shared.
// AgentSecretsExchangeDir is where an enrolled pod's projected token for the exchange's audience
// (AgentSecrets.ExchangeAudience) is mounted, as AgentSecretsExchangeFile, beside the broker's
// token: the identity every role of the pod is told of as AGENT_SECRETS_MACHINE_TOKEN_FILE, shared
// as the broker's token is.
const (
	AgentSecretsKeyDir       = launcher.FixedRoot + "/" + launcher.RoleAgentSecretsDir
	AgentSecretsTokenDir     = launcher.FixedRoot + "/agent-secrets-token"
	AgentSecretsTokenFile    = "token"
	AgentSecretsExchangeDir  = launcher.FixedRoot + "/agent-secrets-exchange"
	AgentSecretsExchangeFile = "token"
)

// The image's own paths (packages/daemon/docker/worker.Dockerfile: ENV and the COPY lines).
const (
	// ompProfileDir is the image's Oh My Pi profile, <HOME>/.omp/profiles/<OMP_PROFILE>, whose
	// plugins/ holds the plugin the image installed; ompAgentDir is the profile's agent directory,
	// where Oh My Pi keeps its databases, and ompSessionsDir the sessions directory in it.
	ompProfileDir  = podHome + "/.omp/profiles/legion"
	ompAgentDir    = ompProfileDir + "/agent"
	ompSessionsDir = ompAgentDir + "/sessions"
	// podHome is the image's HOME, which the XDG base directories sit under.
	podHome = launcher.Home
	// imagePath is the image's PATH. A container's env PATH replaces the image's, so the pod's
	// PATH repeats it after its own directories.
	imagePath = "/opt/legion/bin:/opt/omp/bin:/opt/codegraph/bin:/usr/local/bin:/usr/bin:/bin"
	// defaultAgent is Oh My Pi, by the path the image installs it at (LEGION_OMP_PATH).
	defaultAgent = "/opt/omp/bin/omp"
	// claudeBun is the bun a Claude role's one MCP server runs on; claudePluginDir is the
	// claude-envoy package root the image carries, whose `legion/` directory is the generated
	// Legion plugin and whose `dist/envoy-channel.js` is that server (claudelaunch). A Claude
	// role's launch names both — the first in its MCP document, the second there and in its agent
	// command — so both are the image's own (imageOwnedPaths). claudeCodePin is the directory
	// holding the package.json and package-lock.json that pin Claude Code
	// (packages/daemon/docker/claude-code), which a Claude role's start script installs from
	// (claudeCodeBlock, plugins.go), under /opt/legion with the rest of Legion's own: the image
	// carries the pin and never Claude Code itself, whose license grants no redistribution, so the
	// `claude` a Claude role's agent command names is the one its generation installed
	// (claudeCodeBinary), not a path of the image's.
	claudeBun       = "/usr/local/bin/bun"
	claudePluginDir = "/opt/legion/claude-envoy"
	claudeCodePin   = "/opt/legion/claude-code"
	// envoyPlugin is the packed pi-envoy the image carries, the Envoy plugin every session loads,
	// whose package.json names its extension and skills; a pod passes it as an explicit extension
	// before legionPlugin, which claims its role through the interface pi-envoy publishes.
	envoyPlugin = "/opt/legion/pi-envoy"
	// legionPlugin is the packed pi-legion the image carries (launcher.PiLegionRoot).
	legionPlugin = launcher.PiLegionRoot
	// initTempDir is workspace-init's TMPDIR, an in-memory volume that keeps its one-shot
	// credential off every volume another container mounts.
	initTempDir = "/tmp"
)

// imageOwnedPaths are the paths in the worker image a pod runs or loads from, which an operator's
// mount there would hide: Legion's binaries and plugins (/opt/legion, the claude-envoy root and
// Claude Code's pin among them), Oh My Pi (/opt/omp), the bun a Claude role's MCP server runs on,
// the profile's installed plugins, and the databases Oh My Pi keeps in the profile's agent
// directory; CheckPod adds the Tools. An operator's mount may be neither at, under, nor above one.
// Claude Code itself is not here: the image does not carry it, and the copy a Claude role runs is
// on the issue's volume (claudeCodeRoot), under the /legion mount Legion already reserves.
func imageOwnedPaths() []string {
	return []string{
		"/opt/legion", "/opt/omp", claudeBun, claudePluginDir,
		ompProfileDir + "/plugins", ompAgentDir + "/agent.db", ompAgentDir + "/models.db",
	}
}

// imageLinks are the worker image's links to directories, link to target, read from the image built
// at sha-92cb9728a212 (its Debian base's: the merged /usr, /var/run to /run, /var/lock to
// /run/lock, /run/shm to /dev/shm). It is the one place that names them. A path spelled through one
// is the path the link targets, so the kubelet mounts an operator's /run/legion/roles where Legion
// mounts /var/run/legion/roles, and a mount above a link (/var holds /var/run) hides every path
// spelled through it. CheckPod compares a mount with every spelling of a path it guards
// (pathSpellings).
var imageLinks = map[string]string{
	"/bin": "/usr/bin", "/lib": "/usr/lib", "/lib64": "/usr/lib64", "/sbin": "/usr/sbin",
	"/run/shm": "/dev/shm", "/var/lock": "/run/lock", "/var/run": "/run", "/var/spool/mail": "/var/mail",
}

// resolveImageLinks is p with every link of imageLinks it is spelled through replaced by its target.
func resolveImageLinks(p string) string {
	for resolved := false; !resolved; {
		resolved = true
		for link, target := range imageLinks {
			if p == link || strings.HasPrefix(p, link+"/") {
				p, resolved = target+p[len(link):], false
			}
		}
	}
	return p
}

// pathSpellings are p and every other path the worker image's links (imageLinks) make the same
// path, in a fixed order: p, the path it resolves to, then the other spellings link by link.
// /run/lock is also /var/lock and /var/run/lock.
func pathSpellings(p string) []string {
	links := slices.Sorted(maps.Keys(imageLinks))
	spellings := []string{p}
	for pending := []string{resolveImageLinks(p)}; len(pending) > 0; {
		s := pending[0]
		pending = pending[1:]
		if !slices.Contains(spellings, s) {
			spellings = append(spellings, s)
		}
		for _, link := range links {
			target := imageLinks[link]
			if s == target || strings.HasPrefix(s, target+"/") {
				if alias := link + s[len(target):]; !slices.Contains(spellings, alias) && !slices.Contains(pending, alias) {
					pending = append(pending, alias)
				}
			}
		}
	}
	return spellings
}

// The keys of a claim's Secret that the runtime fills itself: the boot token and the provisioning
// token for every claim, the Dispatch bearer when Dispatch is configured, and, in an issue pod's
// provisioning Secret and its repository cache's Secret, the cache's bearer token.
const (
	bootTokenKey      = "LEGION_BOOT_TOKEN"
	provisionTokenKey = "LEGION_PROVISION_TOKEN"
	dispatchTokenKey  = "DISPATCH_TOKEN"
	cacheTokenKey     = "LEGION_REPOSITORY_CACHE_TOKEN"
)

// envoyTokenKey is the launch secret that carries the daemon's Envoy bearer to every launch
// (internal/daemon's launchSecrets), which a daemon that holds none (Options.ListenerBroker) names
// in no launch.
const envoyTokenKey = "ENVOY_TOKEN"

// The keys of a role's Secret that carry its GitHub credential beside the launcher token: each
// bundle directory's rendered hosts.yml and config.yml (ghconfig.Bundle), the bundle's
// configured renames and its default owner, written for every launcher role: every workflow role
// of an issue pod and the controller's. credentialFromSecret hashes the launcher token alone, so
// the refresher rewrites the gh keys without changing the launcher's binding.
const GitHubDefaultKey = "github-default"

// GitHubPairsKey is the role Secret's key holding the bundle's configured renames, the file the
// pod projects into its gh bundle's root (ghconfig.PairsFile): the pairs `legion gh` and `legion
// git-credential` route a request for a moved repository by. It is written for every launcher
// role, empty where the project configures no rename that resolves, so a pod of this daemon
// always projects it and the drift check can read its absence as a pod of an older one
// (movedGhDirs).
const GitHubPairsKey = "github-renames"

// githubHostsPrefix and githubConfigPrefix are the one spelling of the gh keys' prefixes, which
// GitHubHostsKey and GitHubConfigKey write and GitHubHostsDir reads back.
const (
	githubHostsPrefix  = "github-hosts-"
	githubConfigPrefix = "github-config-"
)

// ghKeyTail is a bundle directory's name as the tail of a Secret key. A directory names either an
// owner or one of its repositories, `<owner>/<repo>`, and a Kubernetes Secret key holds no slash,
// so the slash is written as a dot: a GitHub login holds no dot (ghconfig.IsOwner), so the first
// dot of a tail is the one this wrote, and a repository name keeps every dot of its own after it
// (GitHubHostsDir reads it back by that rule). Nothing else of the name changes, so an owner's
// key is what it has always been and a pod written by an older daemon reads the same.
func ghKeyTail(dir string) string { return strings.Replace(dir, "/", ".", 1) }

// GitHubHostsKey is the role Secret's key holding the hosts.yml of the bundle directory dir.
func GitHubHostsKey(dir string) string { return githubHostsPrefix + ghKeyTail(dir) }

// GitHubConfigKey is the role Secret's key holding the config.yml of the bundle directory dir.
func GitHubConfigKey(dir string) string { return githubConfigPrefix + ghKeyTail(dir) }

// GitHubHostsDir is the bundle directory a role Secret's key names the hosts.yml of, and whether
// key is such a key at all: GitHubHostsKey read backwards, the first dot of the tail turned back
// into the slash ghKeyTail wrote, so a pod's gh projection can be read as the directories it
// holds (movedGhDirs). One key of the pair names each directory, the config one naming the same,
// so the hosts keys alone answer the whole set.
func GitHubHostsDir(key string) (dir string, ok bool) {
	tail, ok := strings.CutPrefix(key, githubHostsPrefix)
	if !ok {
		return "", false
	}
	return strings.Replace(tail, ".", "/", 1), true
}

// The labels every object of a claim carries: the Sandbox, its pod template (the only place the
// controller copies pod labels from), the claim's Secret, and the controller Sandbox's volume
// claim template (copied to the PVC). The informers select on the project label. A kept issue
// volume's claim template carries the project and issue labels alone, with labelVolume
// (issuePod.disk).
const (
	labelProject = "legion.dev/project"
	labelTree    = "legion.dev/tree"
	labelIssue   = "legion.dev/issue"
	labelRole    = "legion.dev/role"
)

// labelSandbox marks a microVM pod, an issue's or the project controller's, with the value
// SandboxMicroVM; a gVisor pod carries none. It is the label a NetworkPolicy selects a microVM pod
// by. It is on the pod template alone (podTemplate), and so on the pod, never on the Sandbox or its
// Secrets: a Sandbox is kept across the pods it runs, which may run in either sandbox, while the
// template is rebuilt for every pod from the sandbox the launch that builds it decided.
const labelSandbox = "legion.dev/sandbox"

// labelVolume marks the claim template of an issue's kept volume with the one value volumeKept:
// the `issue` template that issuePod.disk writes for a microVM pod under keep_volume
// (keptVolume). It is what tells a stored issue Sandbox that keeps its volume (keptTemplate) from
// one of the release before the pod-owned disk, whose `issue` template carries no such label.
// Agent Sandbox copies a template's labels onto the claim it makes, so
// `kubectl -n legion get pvc -l legion.dev/volume=kept` lists every kept claim.
const (
	labelVolume = "legion.dev/volume"
	volumeKept  = "kept"
)

// volumeResetAnnotation is the reset mark on the Sandbox of an issue's kept volume. Its value names
// the init container that failed on the volume for a cause local to it (localInitFailure), its exit
// code and the uid of its pod (volumeFault). ReplacePod and the release write it in the patch that
// suspends the Sandbox, when the pod they take down shows such a failure, because the issue's next
// launch then reads no pod. A launch that resets the volume for the pod's fault writes it before
// its delete too, because a launch can stop before that delete: in the patch that suspends a
// Running Sandbox (suspendRecordingEnd), and in a patch of its own for a Sandbox already Suspended
// (relaunch). A launch that failed after its Running patch writes it from the pod that patch made
// (suspendFailedLaunch). Each of them writes it through suspendOver. The next launch resets the
// volume on the mark (volumeReset): it deletes the Sandbox, with the claim it owns, and creates a
// new one, which carries no mark.
const volumeResetAnnotation = "legion.dev/volume-reset"

// secretsReleasedAnnotation is the release's record on the Sandbox of an issue's kept volume that
// it deleted the Secrets the Sandbox owns: the provisioning Secret and each role's Secret
// (deleteIssueSecrets). Its value is the Sandbox's uid. The release writes it once every delete
// has succeeded, so it is never on a Sandbox that still owns one of them. A launch that keeps the
// Sandbox removes it before it writes the first Secret (relaunch, annotate). A Sandbox
// that a launch creates carries none. IssueSandbox reads it: a Suspended kept Sandbox that carries
// it holds nothing that a release can take.
const secretsReleasedAnnotation = "legion.dev/secrets-released"

// issueVolume is the name a pod's disk is mounted under, an issue's and the controller's alike,
// and the name of the one volume claim template that the controller's Sandbox owns. The Sandbox of
// an issue that keeps its volume owns one of this name too (issuePod.disk). Every other issue's
// Sandbox owns none: its disk is the pod's own ephemeral volume. The Agent Sandbox controller
// names the claim it makes from a template `<template>-<sandbox>` (v1.0.3,
// sandbox_controller.go:1641), which is IssueClaimName.
const issueVolume = "issue"

// A repository cache's identity and parts. labelCache marks every object of a cache — its Sandbox,
// pod template, pod and Secret — with the one value cacheMarker, for listing and passing over;
// it names no repository, which a label value cannot hold (`/`) and a DNS-safe form of it cannot
// be read back from. The repository is the annotation annotationCacheRepo alone, exactly as GitHub
// names it, on the Sandbox, its pod template and its Secret (cacheRepository). The sweep marks a
// cache whose repository left the cache set (Options.CacheRepositories) with
// annotationCacheUnusedAt. cacheVolume is a cache Sandbox's one claim template and cacheContainer
// its pod's one container.
//
// annotationCacheOldUnusedAt is the annotation the sweep of a release before INFRA-4401 marked such
// a cache with. The sweep reads it because INFRA-4401's A4 requires its first pass to take it off
// every cache the sweep judges (sweepOldMarkedCache): a cache in the set loses it with the new one,
// and one outside the set keeps the time of its first mark, the earlier of its marks that parse as
// a time, retired at that pass when that mark is one retention old or more and otherwise marked
// with that time under annotationCacheUnusedAt in the patch that removes it, so it retires one
// retention after its first mark (one none of whose marks parses is marked with the time of that
// pass instead). A cache the sweep cannot judge keeps it, and the next boot's census refuses that
// cache by name, so once that first pass has run no cache a daemon boots beside carries it. The
// literal goes in dispatch://INFRA-3532's pull request, once A4's first pass has run on every
// daemon, with sweepOldMarkedCache, the one `if` of sweepCache that calls it, and its key in
// markUnused's patch: that pass, which reads it, is why A8 keeps it until then.
const (
	labelCache                 = "legion.dev/cache"
	cacheMarker                = "true"
	annotationCacheRepo        = "legion.dev/cache-repo"
	annotationCacheUnusedAt    = "legion.dev/cache-unused-at"
	annotationCacheOldUnusedAt = "legion.dev/cache-unmapped-at"
	cacheVolume                = "cache"
	cacheContainer             = "cache"
)

// maxNameLength is a DNS-1123 label's length: a Sandbox name is also its pod's and, were one
// asked for, its Service's.
const maxNameLength = 63

// SandboxName is the Sandbox and pod name for an issue, or for the project controller. Every claim
// of an issue shares it, and its one container; their generations live in each process locator
// instead. Every claim token of an issue starts with the issue's part, and cutting it
// (claim.Token.Cut) gives that part whole, whatever the agent's name, a name with a "-" included,
// and even where an issue name has hyphens. A token Cut does not split names its Sandbox whole:
// the controller's (claim.ControllerToken), which names no issue, names
// `legion-<project>-controller`, which no issue's can be: an issue's part always ends in
// `-<digits>`, and one past dnsName's length in a dash and eight hex digits.
func SandboxName(t claim.Token) string {
	pod := string(t)
	if issue, _, ok := t.Cut(); ok {
		pod = issue
	}
	return dnsName(pod, maxNameLength)
}

// launcherRoles is every role a launcher of the runtime can run: every role of its issue pods
// (issueRoles: Legion's six, then each role the deployment defines), then the controller of the
// project controller's pod. Each has a role Secret of its own in its pod. They are also the roles
// Options.RoleConfigFiles may name, in the order the image probe is told them (probeManifest) and
// a pod's drift check reads their overlays (movedRoleOverlays).
func (r *Runtime) launcherRoles() []claim.Role {
	return append(slices.Clone(r.issueRoles), claim.RoleController)
}

// issueSandboxName is SandboxName of issue's role claims, from the issue key. project need not
// already be a claim.ProjectToken (the caller's own Options.Project, the legion.dev/project
// label's value, may carry characters one drops); it goes through ProjectToken here before
// naming a claim.
func issueSandboxName(project, issue string) (string, error) {
	normalized, err := claim.ProjectToken(project)
	if err != nil {
		return "", err
	}
	token, err := claim.NewToken(normalized, issue, claim.RoleArchitect)
	if err != nil {
		return "", err
	}
	return SandboxName(token), nil
}

// CacheSandboxName is the Sandbox and pod name of repo's cache in project: a DNS label derived from
// the project and the repository, always ending in a dash and the first eight hex digits of the
// sha256 of the repository's lowercased name, so two repositories whose slugs coincide
// (acme/widgets-x and acme-widgets/x) still get two names; at most 63 characters. It is never
// parsed back: the repository is the annotation's (cacheRepository).
func CacheSandboxName(project string, repo ghrepo.Repository) string {
	sum := sha256.Sum256([]byte(strings.ToLower(repo.String())))
	return dnsName("legion-"+project+"-cache-"+repo.Owner()+"-"+repo.Name(), maxNameLength-1-hashLength) + "-" + hex.EncodeToString(sum[:])[:hashLength]
}

// cacheSecretName is a cache's Secret, which its Sandbox owns: the implement App's token for the
// repository's owner, and the cache's bearer token its clients present.
func cacheSecretName(sandbox string) string { return sandbox + "-token" }

// cacheClaimName is a cache's volume claim, as the controller names the claim it makes from the
// Sandbox's cacheVolume template.
func cacheClaimName(sandbox string) string { return cacheVolume + "-" + sandbox }

// issueClaimName is the volume claim the controller makes from the `issue` template of the
// Sandbox named sandbox (IssueClaimName).
func issueClaimName(sandbox string) string { return issueVolume + "-" + sandbox }

// IssueClaimName is the volume claim that the Agent Sandbox controller makes from a Sandbox's
// `issue` template, by the name it gives that claim: the project controller's claim, and the kept
// volume of an issue whose microVM pod keeps its volume (issuePod.disk). Every other issue's
// Sandbox owns no template and so no claim of this name: its pod's disk is an ephemeral volume
// that the pod owns. The token is cut to the Sandbox's name as SandboxName cuts it.
func IssueClaimName(t claim.Token) string { return issueClaimName(SandboxName(t)) }

// secretName is the claim's Secret, which its Sandbox owns.
func secretName(sandbox string) string { return sandbox + "-boot" }

// roleSecretName is one role's private Secret in its Sandbox: its launcher token and gh files,
// which only its launcher, and only its role's namespace, read.
func roleSecretName(sandbox string, role claim.Role) string {
	return sandbox + "-" + string(role) + "-boot"
}

func roleVolume(prefix string, role claim.Role) string { return prefix + "-" + string(role) }

// ProvidersSecretName is the Secret the operator keeps the provider keys in, the TypeScript
// runtime's legion-<project>-providers (k8s-manifests.ts, providersSecretName), project being the
// project token (claim.ProjectToken: lowercase letters and digits). Every pod mounts from it exactly
// the keys provider_keys names.
func ProvidersSecretName(project string) string { return "legion-" + project + "-providers" }

var (
	notDNS     = regexp.MustCompile(`[^a-z0-9-]`)
	dashes     = regexp.MustCompile(`-+`)
	hashLength = 8
)

// dnsName lowercases value, turns every character outside [a-z0-9-] into a dash, collapses dash
// runs, and trims dashes at either end; past max it keeps a prefix and appends a dash and 8 hex of
// sha256(value), so two long values that share the prefix still differ.
func dnsName(value string, max int) string {
	slug := strings.Trim(dashes.ReplaceAllString(notDNS.ReplaceAllString(strings.ToLower(value), "-"), "-"), "-")
	if len(slug) <= max {
		return slug
	}
	sum := sha256.Sum256([]byte(value))
	return slug[:max-1-hashLength] + "-" + hex.EncodeToString(sum[:])[:hashLength]
}

// labelValue is an issue key as a label value: itself up to a label value's 63 characters, and
// dnsName past them (k8s-manifests.ts:75-79).
func labelValue(key string) string {
	if len(key) <= maxNameLength {
		return key
	}
	return dnsName(key, maxNameLength)
}

// generationDir is where a role's launcher writes one generation's credentials: a fresh
// owner-only directory under its private directory, gone when the generation ends
// (internal/launcher, shimwire.GenerationDir).
func generationDir(generation uint64) string {
	return LauncherPrivateDir + "/" + shimwire.GenerationDir(generation)
}

// claudeMCPFile is the one file a Claude launch adds to its generation's credentials beyond every
// launch's (launcherCommand's Files): the MCP document its agent command reads as `--mcp-config`
// (claudelaunch.MCPConfig), written 0600 into generationDir beside the boot token and removed
// with it when the generation ends.
const claudeMCPFile = "claude-mcp.json"

// systemPromptPath is where a generation's agent reads the launch's system prompt:
// runtime.SystemPromptFile in generationDir, which the launcher writes 0600, with every entry of
// the start command's Files (launcherCommand), into the 0700 directory it makes for the generation,
// before the child starts, and removes with the rest of that directory when the generation ends
// (internal/launcher's writeFiles). The agent's argv names this path as the value of Oh My Pi's
// `--append-system-prompt` or Claude Code's `--append-system-prompt-file` (agentArgv, claudeArgv;
// runtime.SystemPromptFile says why it is a file). The directory is on the role's own
// memory-backed private volume, which in an issue pod only that role's namespace binds back at
// LauncherPrivateDir (RolesDir, role-init), so no other role's process can read or change the file.
func systemPromptPath(generation uint64) string {
	return generationDir(generation) + "/" + runtime.SystemPromptFile
}
