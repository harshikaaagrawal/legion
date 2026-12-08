# shared-clone-kind.sh

- `shared-clone-kind.sh`

  on a throwaway kind cluster with Agent Sandbox v1.0.3 and gVisor, run as a GitHub-hosted proof
  at a branch's head alone, two issue pods Legion's own loader, `sandboxOptions` and Sandbox runtime
  build hold one clone of `tmux/tmux`, with no legacy repository directory or mount, narrow refs,
  no tags and a default-branch-only repository cache

```sh
bash scripts/e2e/shared-clone-kind.sh     # → "shared clone kind e2e: PASS in <n>s", exit 0
gh workflow run e2e.yaml --ref <branch> -f script=shared-clone-kind     # the same, on a GitHub-hosted runner, at the branch's head
```

Runs on an amd64 (x86_64) Linux host only, with `docker`, `go`, `kubectl`, `curl`, `jq`, `zstd` and a tar that supports `--zstd`;
it installs kind v0.33.0 by sha256 and makes the cluster on that release's node image as `.github/ci-images.yaml` copies it by digest ([`lib/kind-sandbox.sh`](./lib/kind-sandbox.md#libkind-sandboxsh)'s `kind_sandbox_install_kind`), unless `LEGION_E2E_KIND` names a kind, whose own default node image it then takes.
Its cluster is the lib's, `legion-shared-clone-<pid>`, deleted on any exit.
A GKE Autopilot cluster cannot run it in a Job, since its policy refuses a privileged container (`autogke-disallow-privilege`), so `.github/e2e-scripts.json` lists it as a hosted proof, `dispatch_only`:
e2e.yaml runs it on a `workflow_dispatch` at a branch, whose checkout is the branch's head, and never on the `e2e` label's merge commit or the nightly's main.
The pods run the worker image of the checkout's own commit, since the image's `legion` runs each
pod's `workspace-init`:
`LEGION_E2E_IMAGE`, by digest, or, where it is unset, the digest the registry gives
`ghcr.io/cybermonklabs/legion-worker:sha-<the first 12 hex of HEAD>`, which a dispatch of `worker-image.yaml`
on the branch publishes, and which e2e.yaml's `head-worker-image` job builds before the proof starts; the run fails naming the tag when the registry has none.
The driver's `legion.yaml` reserves little for the pods (`sharedCloneLiveResources`,
`internal/daemon/shared_clone_kind_test.go`), so two issue pods and the repository cache fit on one
node of a hosted runner.

|check|what it holds|
|:---|:---|
|`binaries`|a static test binary of `TestAnIssuePodGetsOneRepositoryLive` (`internal/daemon/shared_clone_live_test.go`, `-tags e2e`)|
|`cluster`, `agent-sandbox`, `gvisor`|as `burstable-kind.sh`'s, through the lib|
|`images`|the worker image, pulled into the node's containerd|
|`launch`|the driver writes the `legion.yaml` and launches two issue roots on `tmux/tmux` through the runtime's `Spawn` under `runtimeClassName: gvisor`; the first creates the repository cache and the second starts once it is Ready|
|`provision`|each pod has one `workspace-init=0` init-container status|
|`no-feed`|each pod lacks `/legion/feed`, and no container mounts that path|
|`refs`|outside `refs/jj/`, each pod's clone has its issue's `refs/heads/legion/CLONE-<n>`, `refs/heads/master`, `refs/remotes/origin/HEAD` and `refs/remotes/origin/master` alone, so no tag|
|`clone-config`|the clone has narrow default-and-issue refspecs, `--no-tags`, `gc.auto=0`, `maintenance.auto=false` and jj's `remotes.origin.fetch-tags=~*`|
|`gvisor-kernel`|the `roles` container's kernel is gVisor's|
|`fsck`|`git fsck --connectivity-only --no-dangling` of the clone passes|
|`keep-refs-packed`|in the first pod, no ref under the clone's `refs/jj` is loose after the launcher's first pass, whose `launcher: packed the refs under refs/jj` line the log holds; 500 refs written loose under `refs/jj/check-e2e/` (as uid 1000, the launcher's and the roles' uid) are fewer than 64 loose within 150 s, with a new such line, and `for-each-ref` lists them at their commit; three timed `git for-each-ref --format='%(refname)'` runs and the `/legion` mount are noted, then the refs are deleted|
|`logs`|`git log -1 refs/remotes/origin/master` and `jj log -r master@origin`, run as the launched architect's agent, name the same commit|
|`plain-fetch`|plain `git fetch` and `jj git fetch`, run as the launched architect, exit 0 and retain the narrow refs|
|`named-fetch`|`jj git fetch --branch <another tmux/tmux branch>` adds that branch's `@origin` row|
|`cache-second-pod`|the second pod's `workspace-init` logs a cache tar and a GitHub delta under 1 MiB|
|`cache-default-only`|the cache's `/healthz` says `defaultBranchOnly: true`, its refs hold `master` alone, and every pack-index object is reachable from `master`|

What the proof stands in for lies outside the clone, as `burstable-kind.sh`'s does:
the agent is a sleep stub, the store answers for an issue's first launch, the repository is public, and the roles' gh files hold a placeholder token.
The loader, the runtime, Agent Sandbox's pod, the repository cache, the init containers, git, jj and gVisor are the real ones.
`SHARED_CLONE_EVIDENCE_DIR` (default a fresh `/tmp` directory, kept and printed) keeps the transcript, the `legion.yaml` and both issue pods' manifests.
