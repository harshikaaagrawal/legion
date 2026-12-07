package api

// 20261207143754 reviewer-no-auto-maintenance: a reviewer's git environment gains two GIT_CONFIG
// pairs, `gc.auto=0` and `maintenance.auto=false`, after `core.fsmonitor=false` and
// `core.hooksPath=/dev/null` (workspace.ReviewGitConfig), which git reads after every configuration
// file. A pod's reviewer (internal/runtime/sandbox's `gitConfigEnvFor`, which `mainEnvironment`
// tells the reviewer's worker container) is told `GIT_CONFIG_COUNT=13` where it was told 11, with
// `GIT_CONFIG_KEY_11`, `GIT_CONFIG_VALUE_11`, `GIT_CONFIG_KEY_12` and `GIT_CONFIG_VALUE_12` new; a
// tmux reviewer's pane (workspace.ReviewGit.Env, which internal/daemon's `reviewerGit` merges into
// the reviewer's launch) gains the same two pairs in the same place, after the nine of
// sandbox.GitConfigPairs and the reviewer's first two, and is told 13 where it was told 11 too.
// The review clone is a repository of its own, which neither the shared clone's configuration nor
// provisioning's pins (pinnedGitConfig) reach, so a reviewer's lazy fetches of blobs started `git
// maintenance run --auto` and then `git gc --auto` there: in a pod, its repack of the clone's
// 2.16 GB pack had reached 2.3 GB when it was stopped, and a detached `git gc --auto` takes the
// clone's ref locks while jj exports refs in the same clone.
//
// The image's `legion gh` (cmd/legion's `ghChildGitConfig`), which hands the git gh runs only a
// caller's GIT_CONFIG pairs that are the runtime's own (sandbox.GitConfigPairs), now hands on a
// pair that is one of workspace.ReviewGitConfig's too, key and value alike, so a reviewer's `gh pr
// checkout` fetches in its clone under the same four.
//
// The four new names are the runtime's own: runtimeOwned takes every name
// `gitConfigEnvFor(claim.RoleReviewer)` emits. So CheckPod refuses each in
// `runtime.kubernetes.pod.env` (`runtime.kubernetes.pod.env sets GIT_CONFIG_KEY_11, which Legion's
// runtime sets in every pod`): when the configuration loads, in the reads the daemon's boot and
// `legion config check` make before anything opens (internal/daemon's checkOperatorConfig), and
// again when the Sandbox runtime is built at boot (configure). ValidateSpawnSpec refuses each in a
// Kubernetes spawn spec's `Env` at that launch. A daemon below this entry took the four in a pod
// env, so a deployment that sets one takes it out before it boots a daemon of this entry.
//
// The skew moves no HTTP request or answer, and no plugin reads a GIT_CONFIG variable, so the
// fixture holds no change and nothing is served down. An issue pod keeps the image it was made
// with for its whole life, so a pod made on an image whose `legion gh` is older than this entry
// runs one that drops `gc.auto=0` and `maintenance.auto=false` from the git gh runs, as it drops
// every pair that is not the runtime's own, and that git runs under the clone's own configuration
// for them, as it did below this entry; the reviewer's own git still reads all thirteen pairs,
// which git reads itself. A daemon below this entry tells a reviewer neither pair, and a `legion
// gh` of this entry keeps nothing its caller was not given, so that git runs as it did. No pod made
// below this entry breaks, so the floor does not move: DaemonAPIFloor stays the
// reviewer-own-clone entry (reviewerOwnCloneContract).
//
// A reviewer already running when the release lands keeps its eleven pairs until it is launched
// again: a pod's pairs travel in its generation's start command, and a tmux pane's in its launch.
// This entry moves the daemon's contract, so the stale-plugin lane (internal/daemon's
// refreshStalePlugins, at boot and at every orphan sweep, paced by the refresh gate) relaunches
// each live claim whose recorded plugin contract is not this daemon's, and that launch tells a
// reviewer thirteen. The lane posts nothing to a claim whose launch installs no plugin
// (noPluginInstall: a Claude Code role under Kubernetes), and nothing at all from a daemon that
// cannot relaunch onto a plugin (pluginRelaunchable false), so such a reviewer keeps its eleven
// until it is launched again for another reason.
const reviewerNoAutoMaintenanceContract = 20261207143754

func init() {
	registerEntry(contractEntry{id: reviewerNoAutoMaintenanceContract, slug: "reviewer-no-auto-maintenance"})
}
