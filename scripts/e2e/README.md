# Live proofs

Each script here runs real binaries built from the checkout against real dependencies on this box and fails loudly on the first step that does not hold.
Some are a stage's gate for the Go coordinator
— unit tests do not gate a stage, these do; others prove one capability end to end against the world it will run in.
A later stage's script lands beside these;
`lib/` holds what the stage scripts share:
standalone helpers they run, and the files they source, which `shellcheck` follows from this directory through `scripts/e2e/.shellcheckrc`:

- [`lib/rig.sh`](#librigsh)

- [`lib/process-tree.sh`](#libprocess-treesh)

- [`lib/workflow.sh`](#libworkflowsh)

- [`lib/github-apps.sh`](#libgithub-appssh)

- [`lib/claude-transcript.sh`](#libclaude-transcriptsh)

- [`lib/kind-sandbox.sh`](#libkind-sandboxsh)

- [`lib/omp-home.sh`](#libomp-homesh)

This file uses semantic line breaks: one sentence per line, and a long sentence may break after a clause.
A blank line separates list items.
Add a new item next to the item it belongs with, never at the end of a list unless it belongs there, so two pull requests that add items or change different sentences do not conflict.
A new script's section, and its item in the index list below, go next to the script it is most like, never after the last script or before the first `lib/` section unless that is where it belongs.
`bun scripts/semantic-line-breaks.ts scripts/e2e/README.md` checks the layout, and `--write` fixes it.

Every `docker run` in these scripts sets a CPU and a memory limit inline, and its container is removed when the run ends (an `EXIT` trap's `docker rm -f -v`, or `--rm`):
the proofs run on a shared devbox, where an unbounded container takes cores and memory from every other run there.
What an earlier run left stays for [`lib/leftovers.sh`](#libleftoverssh) to name to the operator.
Every scratch Postgres keeps its data directory on `tmpfs`, so no run leaves a volume behind, and tmpfs is charged to the container's memory.
Every scratch Postgres gets `--cpus 2 --memory 2g`.
NATS gets `--cpus 1` `--memory 512m`, enough for one run's JetStream streams.
A kind proof's containers on the kind network get `--cpus 2 --memory 2g`:
each runs one static binary from the work directory, a Go test driver that runs the daemon against the cluster or, in `share-volumes-kind.sh`'s probe, `legion probe-boot`.
The one exception is kind's node container, which `kind create cluster` starts ([`lib/kind-sandbox.sh`](#libkind-sandboxsh)):
it has no limit, because the kubelet inside it reads the host's capacity, not a cgroup cap.
`burstable-kind.sh`'s pods declare memory limits of 8 Gi and 32 Gi, which the kubelet admits against the host's memory;
a smaller cap on the node lets the kernel kill pod processes below their own limits, and the kubelet does not see why.

Every `legion.yaml` a proof writes for a Go daemon sets `worker_wakes_per_minute: 0`, which turns the daemon's wake pacing off (INFRA-976).
A proof starts roles and waits on bounded times, and at the default of 8 wakes a minute every wake after the first would spend those waits queueing for its turn.
The three kind proofs write no such file: the Go live tests they drive write theirs, and each launches through the Sandbox runtime itself, where no wake is paced.

Every stage proof marks each process it starts with `LEGION_E2E_RUN=$work` once its transcript runs, and its teardown and its checks that no process remains take only the processes that carry the mark ([`lib/process-tree.sh`](#libprocess-treesh)'s `marked_processes`):
a person's shell or `tail -f` working under the run's directory is never signalled or waited on.
A host that runs them needs GNU findutils 4.9 or later (`find -files0-from`, which Ubuntu 24.04 ships and 22.04's 4.8 does not): with an older `find` the port-holder read (`listening_holders`) and the leftovers check (`refuse_leftovers`) exit 2 at every call.

Each item below names a script, then what it proves.

- `stage1-skeleton.sh`

  `legion start` boots against a local Postgres, serves `/healthz` and `GET /legion/v1/state`, answers `GET /readyz` 200 once it serves, read after `/healthz` at the first boot and again after the restart, since the readiness latch is one-way and the booting process's own, so a daemon that answers `/healthz` while it never latches is what each of the two reads catches;
  answers `legion state` with the 22-row capability report on it (`resource-limits` open under tmux, carrying the `capabilities.decided` line to write;
  `pool-capacity` present, since tmux runs no probe pod; `repository-cache-room` present with `source` `caches`, since tmux runs no repository cache), registers itself in the Go daemon's own legions registry, survives a restart against the same store with its first boot time intact, refuses a wrong Postgres password at once by the host and never by the password, and, as a second daemon behind a proxy that resets its first two connections to that Postgres, opens its store by trying again 1 s and then 2 s later, and serves;
  a second `legion start` of the project, while its daemon serves, waits on the project's hold and does not serve, and boots once the first daemon has stopped, which frees the hold

- `leak-guard-image-job.sh`

  the published worker image's own `git` and `jj` refuse a push that names something private and clear a push that can only write to a local path, driven as one Kubernetes Job on the image digest the caller names, under the rules of `docs/kubernetes.md`, "Running a workload in the cluster from a role":
  k1 of dispatch://INFRA-1527 — a commit whose message carries a refusable Tailscale MagicDNS host, one whose author identity carries it, one whose only hit is an added line of a tracked file, one whose only hit is the branch name, and a clean one — under `git push` and under `jj git push` in each shape jj's own help in that image enumerates (the bare shape, `--all`, `--change`, `--named` and `--deleted`, the last a ref change with no commit), with `git ls-remote` read before and after every push, the added-line case and the branch-name case reported as checks of their own, each refusal naming the record, the class, the text the rule matched and the line it stands on, and the run failed outright where a shape the script drives is gone from jj;
  a refusable push with no rule file named, which lands with no `LEAK CHECK` line printed;
  k7's four setup failures at those same call sites, on the clean case — the stand-in check removed so that none resolves, a stand-in that exits 2 for an internal error, and `LEGION_PRIVATE_NAME_RULES_FILE` naming a missing file or a file that is no TOML — each of which must refuse under both commands as a setup failure (`LEAK CHECK SETUP ERROR`) and name the failure it met;
  and a `jj gerrit upload` of the message case run with `--config git.executable-path=/usr/bin/git`, which the image's jj wrapper must refuse before the upload starts, with exit 2, its `LEAK CHECK SETUP ERROR` line saying `git.executable-path is /usr/bin/git`, and the remote unchanged.

  - One case, `local-path`, is the one where the two arms part: the added-line case from a repository whose every remote is a local bare repository, pushed to that repository by its path with `git push` and with `jj git push --bookmark`, with the Job's rule file named and no shared check.
    The head's hook clears a push that can only write to a local path, so on the head's image each push lands with no `LEAK CHECK` line printed.
    On the control's image, whose hook reads every push, the rules refuse it, naming the record, the class, what matched and its line.
    A control that lands it was built with the change, and a head that refuses it was built without it.
    Every case but this one and `jj-push-author-from-trailer` pushes to its bare repository through a `git daemon` the probe starts inside the Job on 127.0.0.1, at a URL with a host (`git://127.0.0.1:<port>/<case>/origin.git`), so the hook reads it on both arms.

  - One more case, `jj-push-author-from-trailer`, drives the push step of `legion jj` in a repository of its own whose one remote is a local bare repository: one identity makes a commit with `jj new`, the implementer's identity describes it with `jj commit -m` and a `Legion-Role: implementer` trailer, and `jj git push --bookmark` sends it with `LEGION_ROLE_IDENTITIES` set for that push alone and no shared check or rule file named.
    The remote commit's author must be the implementer's identity, which the step sets, and the push must print the step's `legion jj: implementer: ` line and no `LEAK CHECK` line: the head's hook clears the push, and the control's guard finds nothing to say of it.

  The Job runs no launcher, so the daemon hands it neither the shared check nor the deployment's rule file.
  It writes a stand-in of each into its `emptyDir`:
  a shared check that clears every call, and a rule file of one rule, for the invented host, which k1's cases name in `LEGION_PRIVATE_NAME_RULES_FILE`.
  The probe the Job runs is `leak-guard-image-probe.sh` beside the harness, which reads it in and writes it into the Job's command, since a Job holds no checkout to read it from, so the two files are one recipe and neither is changed without the other.
  Needs a pod whose projected credential may create a Job (`kubectl -n <namespace> auth can-i create jobs` answers `yes`), the image to prove by digest (`--image`, from the `Worker Image` run's `Record digest` step), and the deployment's compute class (`--node-selector`), whose value is in that deployment's own declaration and in no file of this repository.
  Each arm also runs a negative control in the same Job: a `jj git push` of the message case with `/opt/legion/bin` taken off `PATH`, so the real jj and the real git push with no wrapper and no hook, which must land on the scratch remote.
  Its second negative control (`--control`) is main's published image of the base the change merges onto (`git merge-base <head> origin/main`), by digest, which is the image of the newest commit at or below the base that has one where no commit after it changes a file of the `worker_image` filter (`.github/ci-gates/worker-image.py`), since a base need not have an image of its own; the `worker_image / build` job of that commit's `Release Packages` run logs its digest (the harness's header says how to read it):
  it carries the wrappers and the hook, and its `legion` runs the rule file the Job names, as the head's does, so every case gets the head's verdict on it but `local-path`.
  A run without `--control` proves only the head;
  `--dry-run` renders the manifest and validates it with `kubectl` without creating anything.
  Legion pod only

- `pack-memory-job.sh`

  git and jj stay within memory in a large workspace under gVisor, measured as one Kubernetes Job on the worker image digest the caller names, under the rules of `docs/kubernetes.md`, "Running a workload in the cluster from a role", for the checks `c-git-rows`, `c-jj-snapshot-memory`, `c-handoff-head-read-memory`, `c-shim-adoption-memory` and `c-budget-under-gvisor`:
  the image's own `legion workspace-init cache` and `provision` make the clone and jj workspace on the Job's disk volume, as an issue pod's are made, with each jj command of provisioning measured through a measuring `jj` first on `PATH`;
  for `c-pack-window-config` and `c-release-source`, the image's `git config --system --get` of the four pack settings, and its `jj --version` against `worker.Dockerfile`'s `ARG JJ_TOOL`;
  under the role's own `GIT_CONFIG` block, which the harness builds from its checkout (`go run ./internal/runtime/sandbox/rolegitconfig` in `packages/daemon`), the four pack settings read at command scope, beside the clone's values;
  `git log --first-parent -- <file>`, `git status`, a push of a new commit to a `git daemon` outside every measured process tree, and a fetch from GitHub of the default branch's newer commits (100 MiB or more) into a clone lacking them, each with the role's settings and with git's defaults forced;
  on the workspace and on a copy of the provisioning root, the same edits, then `jj diff`, `jj diff --name-only`, a commit made and pushed with git, `handoff-record.ts`'s `STANDING` read, unmeasured, `git fetch` of the provisioned clone's heads as refs the copy lacks (`refs/remotes/source/*`) and `git commit` at fixed dates, then `describedArgs`, importing both, another commit, and `adoptionArgs`, with the image's jj on the workspace and with jj `0.45.1-sami.20260910-043938` on the copy;
  and R10's rows: the seven role commands R10 names, with the same fetch and commits, and provisioning's jj commands replayed on a fresh clone, each on a copy of its own, with jj `0.46.0-sami.20261008-234600`, the control, and the image's jj at `JJ_PACK_MAPPED_LIMIT` `64m`, `256m`, `512m` and `1g`.
  Copies hardlink the clone's packs and `cp -a` the rest; a disk too small stops it.
  Each measured command runs under GNU time and `lib/pack-memory-peak.py`, which every 0.1 s stops its tree (lest jj's chunk churn be read twice) to read `smaps`, and prints its largest total, that sample's pack `Rss` and anonymous memory, each part's peak, each process's split, the time stopped and the pod's cgroup charge;
  with the settings, a git row holds when the pod's charge, or the push's own tree, is under 2 GiB, and an image jj row when both figures are; a control under 2 GiB (git) or the pack (jj) is void.
  An R10 row holds when its stdout equals the control row's, its pack figure (largest pack `Rss`) is within its budget plus 8 MiB per object store plus 32 MiB, and its derived figure (GNU time's peak less its largest anonymous and other-file memory) within that plus 128 MiB; a control under 90% of the pack fails.
  The probe the Job runs is `pack-memory-probe.sh` beside the harness, which writes it and the sampler into the Job's command, since a Job holds no checkout to read them from, so the three files are one recipe and none is changed without the others;
  the harness refuses to run when `packages/daemon/internal/shim/commands.go` or `packages/pi-shared/src/handoff-record.ts` no longer builds a command the probe copies.
  Needs a pod whose projected credential may create a Job (`kubectl -n <namespace> auth can-i create jobs` answers `yes`), `go` and a checkout of the head measured, the image to measure by digest (`--image`, from the `Worker Image` run's `Record digest` step), and the deployment's compute class, storage class, labels and annotations (`--node-selector`, `--storage-class`, `--label`, `--annotation`), whose values are in that deployment's own declaration and in no file of this repository.
  `--repo` and `--walk-file` name another public repository and file than firefox's;
  `--dry-run` renders the manifest, validates it with `kubectl` (the namespace's admission where this pod may create a Job, else `kubectl`'s own schema), creates nothing, and exits.
  Legion pod only

- `repository-cache-burst-job.sh`

  a burst of 20 `legion workspace-init provision` runs at once leaves the repository cache pod's CPU below 0.2 CPU while the cache's bucket is on, and above 0.5 CPU while it is off (check `o2` of INFRA-5789), measured as one Kubernetes Job on the worker image digest the caller names, under the rules of `docs/kubernetes.md`, "Running a workload in the cluster from a role":
  the image's own `legion workspace-init cache` and `provision` run against a double of Cloud Storage, IAM Credentials' `signBlob` and the metadata server (`packages/daemon/internal/repocache/fakegcs`), because no identity a Job may use can sign an address (`iam.serviceAccounts.signBlob`), so a real bucket's signed addresses are proved in production alone, and not by this run.
  Each provision runs as an issue pod's one init container does: `--issue BURST-<n> --repo <owner>/<repo> --default-branch <the clone's> --root <a directory of its own> --credential-helper '!legion git-credential'`, with `LEGION_PROVISION_TOKEN_FILE`, `LEGION_REPOSITORY_CACHE_URL`, `LEGION_REPOSITORY_CACHE_TOKEN_FILE` and a `TMPDIR` of its own, and the probe reads its `workspace-init:` lines.
  The Job is one gVisor pod of three containers, `double`, `cache` and `fetchers`, each with a directory of its own on one disk volume mounted at `/scratch`, and two init containers that stage the files.
  The `double` is the non-test Go files of the package and of `cmd/fakegcs` in the harness's checkout, written into the Job's command and compiled there with the worker image's Go, never installed in the image.
  The probe the Job runs is `repository-cache-burst-probe.sh` beside the harness, which writes it and the double's sources into the Job's command, since a Job holds no checkout to read them from, so the files are one recipe and none is changed without the others, and the harness is run from a checkout of the commit whose worker image `--image` names.

  - Measuring.
    The `cache` container's request and limit are the production cache's default, 1 CPU and 4Gi, the same in both arms, and its sampler reads only that container's cumulative CPU counter (cgroup v2 `cpu.stat` `usage_usec`, or v1 `cpuacct.usage`, found from `/proc/self/cgroup` and `/proc/self/mountinfo`), so the double's and the fetches' CPU is not in it.
    The probe prints both files once, with no pod uid, and keeps a sanitized copy of their shape under `testdata/repository-cache-burst/`, which its `self-test` parses.
    Before the arms, the image's real `legion config check` passes a fixture `legion.yaml` with both `runtime.kubernetes.repository_cache` keys, passes one with neither, and refuses the bucket alone naming `service_account`.
    An attribution check then runs: a 3-second CPU loop in the `fetchers` container must move the `cache` container's counter by under 0.5 CPU-seconds, the same loop in the `cache` container by 2.4 to 3.6, and the measuring loop's own cost, idle for 20 seconds, must be under 0.02 CPU, a tenth of the enabled arm's ceiling, or the run is void.

  - The arms and the verdict.
    The enabled arm starts the cache with `STORAGE_EMULATOR_HOST` at the double and `LEGION_REPOSITORY_CACHE_BUCKET` set, waits for `/healthz` ready and for `GET /packs` to answer 200 with a manifest of every pack and index of the clone with its size (printed: the count, the bytes and the names, never an address), reads the counter, releases 20 provisions at one barrier (a file on the volume), reads it every 10 seconds and when the last provision exits, and stops the cache.
    `--refresh` is `24h`, so no refresh or repack lands in a timed interval.
    The 20 issue roots are deleted, and the disabled arm starts the cache on the same clone root with neither variable and does the same.
    Each arm prints the clone's refs count and pack sizes once, and each provision's exit status, wall time, `workspace-init: source=` line and reason, and `workspace-init: bucket object=` lines, never a URL, a query, a token or a ref's contents: every output is searched for `X-Goog-`, `Bearer`, `Authorization` and both tokens first, and a hit fails the run and prints nothing of that file.
    Each interval's CPU is the counter's change over its wall seconds, the final partial interval included.
    The run passes when, in the enabled arm, 20 provisions exit 0, each with `source=bucket` and the object lines of the manifest it was given, none with `source=/tar`, at least one sample read `/healthz`'s stream count and none found a `/tar` stream in flight, and every interval below 0.2 CPU;
    and, in the disabled arm, 20 provisions exit 0, each with `source=/tar reason=/packs is not served`, `/packs` answers 404, and at least one full interval (9.5 seconds or more) is above 0.5 CPU.
    A disabled arm with no such interval is void, not a pass: the run is too short to tell the arms apart.
    The probe's last line is `JOB-RESULT pass`, `JOB-RESULT fail` or `JOB-RESULT void`, and the harness reads that line, never the Job's phase.
    A leak fails the run, even one that stopped before any arm ended.
    `bash scripts/e2e/repository-cache-burst-probe.sh self-test` runs on any Linux host with bash 4 or later, GNU coreutils, `jq` and `awk`: the cgroup parser against the fixtures, the counter reads, the manifest check, and the verdict against synthetic series (a passing one, an enabled interval at 0.25 and at exactly 0.2, a disabled arm that never crosses 0.5 in a full interval or only in a partial one, a wrong source, an enabled arm whose `/healthz` was never read and one read once, a leak, a run stopped before any arm ended with a leak and without one, a failed attribution).
    `scripts/e2e/lib/repository-cache-burst-probe.test.ts` runs that self-test under `bun test`.

  - Inputs and running.
    Needs a pod whose projected credential may create a Job (`kubectl -n <namespace> auth can-i create jobs` answers `yes`), `kubectl` and `jq`, the image to test by digest (`--image`, from the `Worker Image` run's `Record digest` step), and the deployment's compute class, storage class, labels and annotations (`--node-selector`, `--storage-class`, `--label`, `--annotation`, or one file of them, `--job-settings`, whose lines are `<name>=<value>` with the names `node-selector`, `storage-class`, `namespace`, `service-account`, `label` and `annotation`), whose values are in that deployment's own declaration and in no file of this repository.
    The pod's CPU, memory and disk are inputs too (`--fetch-cpu`, `--fetch-memory`, `--double-cpu`, `--double-memory`, `--disk`), and the harness prints their totals for the cost annotations.
    The default disk, 120Gi, is sized for the default repository (`nodejs/node`, one pack and index of 1,777,396,269 bytes, measured 2026-11-26 in Job `infra-5789-cache-burst-fbmgg`): the cache's clone, the double's copy and 20 fresh issue roots at once, each the clone's packs, jj's import of them and a checkout of the default branch's files; the probe reads the clone's real size and the bytes of its default branch's files and refuses (void) when the volume cannot hold 20 roots beside it.
    The default fetchers' CPU, 16, is sized for 20 `git fsck --connectivity-only` runs at once: on firefox's history, 20 of them on 8 CPU ran out of both the bucket attempt's 15-minute bound and `/tar`'s 30-minute bound, and on the default repository 16 CPU ran each of the 20 fills of the burst's runs of 2026-11-26, before the provision took the fill over, in 91 to 208 s; a provision runs its jj steps and its checkout after its fill.
    A deployment whose admission lowers a CPU request that equals its limit gives the opt-out label of a timed run with `--label`, and the harness reads the cache container's request back from the admitted Job and refuses the run when it is not 1 CPU.
    `--repo` names another public repository than node's;
    `--dry-run` renders the manifest, validates it with `kubectl` (the namespace's admission where this pod may create a Job, else `kubectl`'s own schema), prints the cache container's CPU request as admitted, creates nothing, and exits.
    Run it detached, as `docs/kubernetes.md`, "Running a workload in the cluster from a role", and the harness's own header set out (`flock "$log" setsid -f bash …`): it runs about twenty minutes on the default repository (its pod ran 19m17s and 20m31s in the two runs of 2026-11-26 and 2026-11-27), and its clean-up is a trap that a tool killing a long call does not let run.
    Exit statuses: 0 pass; 1 the Job ran and a check failed; 2 the harness could not run, or the run is void; 3 the Job reached no verdict inside its deadline.

  Legion pod only

- `dispatch-session-settings.sh`

  Dispatch's live view shows a real Oh My Pi session's current model and thinking level and switches them (INFRA-195), run in an issue pod:
  Oh My Pi in `--mode rpc` with this checkout's Envoy plugin, a real listener, `nats-server`, Postgres and Dispatch, and one held-open Chromium page.
  Each value the header shows matches the session's own RPC answers, its `/effort` output and its session file:
  before any turn; within 20 s of a change at the terminal, by a message or by a fallback;
  after a pick from either picker, including `auto` kept across a model pick, the level a model pick leaves (compared with a twin session), a pick during a turn, a refusal, and a pick to a stopped session that ends in the no-answer line and is refused `ACCEPT_STALE` once it resumes.
  A forged switch (refused by the send route, whose listener names Dispatch's principal, and then put on the bus), an Envoy message and an agent's bearer change nothing.
  An optional base URL per provider reaches the models through a model gateway.
  Another session, a resumed session and a new session each keep their own values.
  A switch is stored under the person who sent it

- `dispatch-live-stop.sh`

  Chromium presses Stop on a real Oh My Pi session, then sends another message to the same process.
  It also withdraws an actual queued Send and presses Stop after a different host has been killed.
  The proof checks the session file, complete model requests, Dispatch's stored receipts, the NATS control subject and the stop log.
  Every complete provider POST remains in the evidence and the withdrawn-body absence checks.
  The exact-one resend check counts main conversation requests, not tool-free SDK utility requests or ephemeral turns carrying the SDK's side-channel notice.
  It also requires one tagged user message, one browser resend POST and a new Dispatch message id.
  It compares the base and released plugins, the released CLI and the production dashboard.
  Separate controls use a faulty plugin and a Stop page that does not read the no-answer cause.
  It runs against a local stack and needs no model provider key.

- `envoy-session-states.sh`

  a session is live, unresponsive or gone by its registration record's age alone (INFRA-392), run in a Legion pod against a listener and a NATS of its own and real sessions of both plugin hosts
  — Oh My Pi on this checkout's `@sjawhar/pi-envoy` and Claude Code on its `packages/claude-envoy`:
  a `SIGSTOP`ped session reads `unresponsive` with its own `last_seen`, is left out of the default list and answered the old `no live session` 404, is listed by `include=unresponsive`, and is read the same by a second listener and across a restart, `SIGCONT` returning it to `live`;
  two stalled sessions keep their role claim and their issue claim across a three-minute bus outage;
  a send to a stalled self-subscribed session is accepted `recipient_state: unresponsive` and a send to a stalled session that receives on a serving port is refused `404` naming that state, while a stored mention and message each reach the session once when it answers again, with nothing on `notifications.envoy.exceptions.*`;
  a role publish to that stalled holder is kept `202` with `kept_reason: holder_lapsed` naming it, and the registration that makes the holder live again hands it to the session once, which the check waits up to a minute for after the stored mention and message have reached the session, keeping no margin for the five-minute sweep to stand in for that handover;
  five lookups, a publish, a direct NATS publish and a reaper pass leave `envoy_roles` holder and `claimed_at` untouched, each lookup answers `holder_lapsed` with `claim_released: false`, the publish is kept `202` with `kept_reason: holder_lapsed`, and only a soft claim takes the role;
  another agent's `dispatch claim` and release are refused naming the state and since when, which `dispatch read --issue` prints with the takeable time;
  a `SIGKILL`ed session is `unresponsive` until a 90-second gone horizon and then `gone`, the latency measured and printed, its role claim released only then, while `/clear` and `new_session` leave the id each replaces `gone` at once and `claude --resume` gets its topics back;
  both hosts show their model the peer's state and `last_seen`;
  and a listener of the run's own raising `ENVOY_SESSION_MAX_AGE` to 2 h reaches both running listeners' `/healthz`, a session stalled seven minutes after that raise reading `unresponsive` where the 5 minutes of a bucket an older listener created would already have dropped its key, and the rollback reaching both the same way.
  Legion pod only

- `clean-session-stop-tmux.sh`

  the daemon's clean stop of a dead role's Envoy session, measured (INFRA-392), run in a Legion pod against a listener and a NATS built from this checkout, over a real `legion start` daemon under `runtime: tmux` with a private tmux server of its own:
  an architect on Oh My Pi and an implementer `worker_backends` puts on Claude Code each register, and the agent process of each — the `omp` under `legion worker-shim`, the `claude` under `legion claude-bridge` — `SIGKILL`ed in its pane, is read `gone` by `GET /v1/registry/<session>?include=unresponsive` within ten seconds, the latency measured and printed, with the daemon's own log line naming the session it stopped;
  while the control, a session of the run's own outside any shim, killed the same way, still reads `live` ten seconds later and reaches `gone` only past the 90-second horizon, so the ten seconds measure the clean stop and not the horizon.
  `legion start` requires tmux, and a worker image from dispatch://INFRA-3257 on carries Debian's at `/usr/bin/tmux`, which the proof uses as it stands.
  A pod on an older digest has no tmux and no root or package manager to install one, so there the proof builds one under `$TMPDIR` and puts it first on `PATH`, and its header says which sources it builds.
  `CLEAN_SESSION_STOP_HEARTBEAT_MS` (default 5000) is how often every session of the run heartbeats its registration: the heartbeat decides how often a kill lands just after a registration, which is the window a clean stop dated before the moment its probe judged refused a stop that was owed in (dispatch://INFRA-2064), so a small value makes a kill inside that window likely (3 of 4 runs at main with 500) and the defect's reproduction a command rather than an edit.
  Legion pod only

- `claude-backend-tmux.sh`

  `worker_backends` on tmux: an implementer the daemon runs on Claude Code (`legion claude-bridge -- claude -p`) registers its Claude Code transcript as its session, takes its phase, is reminded by Claude Code's own `Stop` hook when a turn of its ends with that phase still open, completes it through the `legion` MCP tool's `handoff_complete` naming the Dispatch handoff record it wrote under that session beside its pushed commit, which changes nothing under `.legion/`, and, its pane killed, relaunches with `claude --resume` into the same session id, its earlier turns unchanged on disk and in its context.
  Its Oh My Pi tester then sends the issue back from testing once with the verdict `fail`, naming one correction, for a second implementer step, whose start the daemon reads with the Claude Code implementer live, and which the implementer ends by pushing that correction to the same pull request and completing again.
  With no `docker` on `PATH` it runs Postgres on the host's `legion-testpg` and NATS with `go run` of the nats-server `packages/envoy/go.mod` pins, and with no `claude` it installs the Claude Code `/opt/legion/claude-code` pins with `npm ci` and runs that.
  Run inside a Legion role's process, as in an issue pod, it first drops the role's own environment, and `LEGION_E2E_PROOF_HUMAN_SECRET` names a broker proxy profile of the proof human's App, which the driver's own `gh` alone runs through.
  With no `LEGION_E2E_REVIEW_APP_KEY_COMMAND` it takes the proxy route, where both roles act as the implement App and every GitHub call made with a role's credential goes through the secrets broker's airlock proxy.
  Before its teardown it reads its own Claude Code step's record with `step-models-check.sh`, which judges that second step and whose `--lower-one` control must fail it.
  Devbox, from the operator's own session, or Legion issue pod

- `burstable-kind.sh`

  on a throwaway kind cluster with Agent Sandbox v1.0.3 and gVisor, an issue pod Legion's own loader, `sandboxOptions` and Sandbox runtime build from a `legion.yaml` giving the issue pod `issue: {memory: 32Gi, memory_request: 8Gi}` is admitted, scheduled and recorded `Burstable`, its `roles` container carrying exactly that request and limit, while one from a file with no `resources` block stays `Guaranteed`;
  `legion config check` names the Burstable issue pod and refuses a request past its limit or that is no quantity, naming the key

- `controller-sweep-kind.sh`

  on a throwaway kind cluster with Agent Sandbox v1.0.3 and gVisor, the project controller Legion's own loader, `sandboxOptions` and boot's Sandbox runtime factory launch from a `controller: daemon` `legion.yaml` over a real Postgres store keeps its Sandbox and volume through five orphan sweeps at grace 0 told claims read before its launch, because the store holds its claim unretired, and loses both to the first sweep once the claim is retired;
  the same launch and sweep on a driver whose sweep reads no claim (the sweep before the fix) deletes the launched controller's Sandbox

- `share-volumes-kind.sh`

  on a throwaway kind cluster with Agent Sandbox v1.0.3 and gVisor, an issue pod Legion's own loader, `sandboxOptions` and Sandbox runtime build from a `legion.yaml` whose `runtime.kubernetes.pod` mounts an existing NFS share twice
  — through a PersistentVolumeClaim (read-only by default) and as an `nfs` export with `read_only: false` — reads the server's seed file through the claim, is refused a write there, and writes a file through the export that the server then holds;
  `legion config check` refuses a volume naming two sources, and `legion probe-boot` mounts both shares and refuses a missing claim, a missing export and a server that never answers, each naming the volume and its share, and an image digest the registry does not have, naming the image

- `shared-clone-kind.sh`

  on a throwaway kind cluster with Agent Sandbox v1.0.3 and gVisor, run as a GitHub-hosted proof
  at a branch's head alone, two issue pods Legion's own loader, `sandboxOptions` and Sandbox runtime
  build hold one clone of `tmux/tmux`, with no legacy repository directory or mount, narrow refs,
  no tags and a default-branch-only repository cache

- `cache-remake-kind.sh`

  on two throwaway kind clusters under gVisor, the restarted daemon updates two issue pods' boot Secrets after their shared cache is remade.
  The head recovers an issue pod that already loops on the old token.
  The base leaves that pod and a second replacement pod on the cache's 401.

- `issue-pod-start-kind.sh`

  on two throwaway kind clusters with Agent Sandbox v1.0.3 and gVisor, made one after the other on one GitHub-hosted runner at a branch's head alone, the second of two issue pods of `rust-lang/crates.io-index` that Legion's own loader, `sandboxOptions` and Sandbox runtime build runs its `workspace-init` in at most half the time at the head that it takes at the base, the head's merge base with `main`, each arm on its own commit's worker image;
  at the head that pod's log gives each step's duration, and the durations add up to the run within 10 s, and in both arms its workspace holds the whole tree of a tip of the default branch with no change

- `issue-pod-start-small-kind.sh`

  `issue-pod-start-kind.sh` on `tmux/tmux`, where the head's `workspace-init` runs at most 10 s longer than the base's: a pod of a small repository starts no slower

- `tar-pin.sh`

  run as a GitHub-hosted proof on a branch and each night on `main`, the GNU tar pin of `worker.Dockerfile` is the newest tar of Ubuntu 26.04's `resolute-security main`, read through apt from the archive's signed Sources index, whose stanza gives the pin's two SHA-256s, else the run prints the three `ARG` lines of the newer version to paste;
  and the stock tars of Debian 13 and Ubuntu 26.04 still fail the image's tar checks, with `openat2` answering and under `openat2-enosys`, each in the one shape that makes the custom tar needed, while a stock tar that passes them fails the run, saying that the custom tar can go for its family

- `dispatch-claimant-delivery.sh`

  Dispatch's outbox delivers a person's answer, comment or untargeted message on an issue a session has claimed to that session's own `notifications.agent.<session>`, driven over HTTP through the real `envoy-dispatch` against a loopback PostgreSQL the caller names and a NATS of the run's own:
  a person's answer to an ask another session opened reaches the asker and the claimant, a person's reply in a person's thread on the issue's spec and a person's untargeted message reach the claimant, while a message targeted at another session, another session's comment and a person's comment on an unclaimed issue reach no claimant.
  A person's comment mentioning a session skips that session's own copy only when the mention's send landed:
  a delivered mention of the claimant leaves its topic out, a failed one reaches it, and a failed mention of an ask's follower still reaches the follower.
  Run against a base binary (`DISPATCH_BIN`), it is the change's negative control

- `dispatch-served-addresses.sh`

  Dispatch serves a list of addresses and reads links at its former ones (INFRA-5491), driven through the real `envoy-dispatch` behind a TLS front door the Go test serves for the example hosts, signing in through `dev-oidc-issuer`, against a loopback PostgreSQL the caller names:
  a cookie write, the sign-in and a broker token's proof are each taken at a served address by the request's `Host` alone and refused at a former one, a proof naming a `DISPATCH_PROOF_ORIGINS` origin is taken beside them, a start the lists cannot be answered under is refused, and a server with no list answers as the base commit's build does;
  each `dispatch: request` line names its `Host`, and a sign-in's callback line names its person, address and user agent;
  a link at a served or a former address is a reference to the API, to `rebuild-refs` and to the `dispatch` command configured with either served address, and one at another address is none;
  behind a trusted proxy each caller is logged and limited by the client the proxy appended, never by an entry it wrote, a peer in no range keeps the rightmost entry, and a range that is no network or trusts every peer refuses the start.
  Run against a base binary (`DISPATCH_BIN`) or the command of the commit before INFRA-5491 (`DISPATCH_CLI`), it is the change's negative control

- `dispatch-two-builds.sh`

  text an older build of Dispatch writes gets this build's reference grammar with no edit and no command run, driven over HTTP through two real `envoy-dispatch` binaries against one loopback PostgreSQL the caller names — the build of the commit `--base-commit` names, taken with `git archive` into the run's own work directory, and the build of this checkout, the way a rolling release serves both at once:
  under the base build alone a comment citing an issue by its bare key leaves that issue referenced by nothing for a bounded wait, which is the negative control, since the base build's grammar reads no bare key;
  this build then starts beside it and migrates the schema forward, the base build writes a second such comment and edits the first, and once the base build has stopped this build's own reconciliation drains the queue those writes enqueued, so both comments show in the target's "Referenced by"

- `dispatch-search-two-builds.sh`

  a search carrying one of the five narrowing members reaches an older build of Dispatch as 404 no route rather than as unnarrowed rows, driven over HTTP through two real `envoy-dispatch` binaries against one loopback PostgreSQL the caller names — the build of the commit `--base-commit` names, which for this proof is `legion-envoy-v29.47.1`, the release before those members, and the build of this checkout, both serving at once with the dev embedder so meaning search runs:
  for `number_project`, `status`, `author`, `updated_since` and `keywords_only` in turn, `GET /api/v1/search` carrying the member answers the base build's own unnarrowed answer, which is the hazard this proof records;
  `GET /api/v1/search/results` carrying it answers 404 `NOT_FOUND` there;
  this build answers that path narrowed, and answers `GET /api/v1/search` carrying the member the same way, so a page an earlier release served is still answered correctly.
  Deleting `GET /api/v1/search/results`'s route file (`route_api_v1_search_results+get.go`) leaves neither build serving the path, which is the negative control

- `hook-prompt-two-builds.sh`

  Runs `TestIdleReleaseAndWake/TheHookPromptsOfAReleasedRoleReachItsWokenSessionOnce` with a real daemon, listener, JetStream and loopback PostgreSQL.
  Without `--legacy-case`, use `legion-v23.21.0` as `--base-commit`.
  The base daemon delivers both prompts with the base listener but loses them at this checkout's default 404 refusal.
  This checkout's daemon waits and delivers each prompt once with this checkout's listener.

  For `--legacy-case`, use `--base-commit 2326c5d65772d3fbd040d91e70b8c8c314f32a88`.
  The script patches only the archived tests and builds the listener from this checkout.

  - `keep` enables `ENVOY_KEEP_ROLE_WITHOUT_SOURCE_SESSION=1`.
    Both publishes get 202 before the next holder receives both prompts.

  - `keep-with-stopped-agent` also verifies a matching stopped agent and an answering project before either publish.

  - `refuse` turns the setting off.
    The script reports `EXPECTED REFUSAL` only if both replies are 404 and the subtest fails on the delivery timeout.

  Run from a full checkout with `go`, `git`, `tar` and `jj`.
  Set `LEGION_TEST_PG_DSN` to dedicated loopback PostgreSQL where the test can create and drop databases.
  Never use a sessions database.
  Leave both NATS URLs unset to use Docker, or start your own loopback JetStream server:

  ```bash
  nats_store=$(mktemp -d "${TMPDIR:-/tmp}/hook-prompt-nats.XXXXXXXX")
  go run github.com/nats-io/nats-server/v2@v2.15.1 -a 127.0.0.1 -js -p 4222 -m 8222 -sd "$nats_store"
  ```

  The test empties that server's streams.
  Never use a shared server or a local port forward to one.
  Both URLs must use `127.0.0.1` or `[::1]` with explicit ports and no credentials, paths, queries or fragments.

  ```bash
  LEGION_TEST_PG_DSN='postgres://test@127.0.0.1:5432/legion_test?sslmode=disable' \
    LEGION_TEST_NATS_URL=nats://127.0.0.1:4222 LEGION_TEST_NATS_MONITOR_URL=http://127.0.0.1:8222 \
    bash scripts/e2e/hook-prompt-two-builds.sh --base-commit 2326c5d65772d3fbd040d91e70b8c8c314f32a88 --legacy-case keep
  ```

  Stop NATS and remove `$nats_store` when the proof ends.
  The legacy log prints the Go verdict and HTTP replies.
  A build failure, skip or missing verdict cannot pass.

- `verification-results.sh`

  a recorded check result says where its commit stands against the commits and branches its check compares with, and the head it is compared with moves with the pull-request events Dispatch takes off the bus, driven over HTTP through the real `envoy-dispatch` against a loopback PostgreSQL the caller names, a NATS of the run's own and the e2e harness's fake GitHub:
  a result is read back under its check;
  a push that moves the pull request's head, published as the normalized `pull_request` envelope, leaves the earlier result at none of the commits the check compares with, and no write of Dispatch's does it, while the result at the new head stands at that head;
  a closed issue takes a result for an `after_merge` check and still refuses a document write 409 `ISSUE_CLOSED`;
  a `default_branch` result stands at the branch for a commit the compare calls `behind` and at no basis for one it calls `diverged`;
  and a result whose issue resolves to a repository the installation lookup does not find is answered unknown, with the unreadable repository as the reason.
  Three more cases run the `dispatch` command as a process against that server.
  The command refuses a bare `-` given to any text flag its help lists but `dispatch artifact --path`, with exit 2 and a line that names the flag's `-file` twin.
  It keeps every other value of a text flag byte for byte.
  Run against a base binary (`DISPATCH_BIN`) or against the command of another tree (`VERIFICATION_RESULTS_E2E_DISPATCH_CLI`), it is the change's negative control

- `child-adoption.sh`

  a labelled root still queued in admission, which a person then makes a child of a live tree, joins that tree and runs there, driven through the whole daemon `legion start` boots, over a PostgreSQL the caller names and a `nats-server` of the run's own:
  Dispatch's re-parent event takes it out of `admission.waiting` and into the tree, where it plans with its own architect, which its first phase start starts, on the slot the tree's root gives back while a child of it is open (dispatch://INFRA-3320 R9, R11);
  `release_children` adopts one the daemon saw no re-parent of before it answers, from todo, from backlog (writing todo, whose event runs it) and from the state INFRA-214 reached (backlog, label off, todo), each then waiting for a slot of its own, and the old linger's close stops none of it;
  a todo root under an unreleased child of the live tree is recorded but waits in no line, even with a slot free and a root of its own parked between it and the tree, until its release, and its own todo child waits with it, is refused 409 `CHILD_IN_OTHER_TREE` naming it and the held root when released alone, and joins the tree with it;
  such a root takes the free slot once a person moves an ancestor out from under the tree, unrecorded or recorded;
  a root that ran as a tree of its own is never held so, and takes the free slot;
  and a child recorded in another live tree is refused 409 `CHILD_IN_OTHER_TREE` naming it and that tree, with nothing changed or written

- `sub-architect.sh`

  every child that starts runs under an architect of its own (dispatch://INFRA-3915), driven through the whole daemon `legion start` boots, over a PostgreSQL the caller names and a `nats-server` of the run's own, with each claim the proof needs played over the daemon's own HTTP routes and worker stream:
  a child's first phase start starts its own architect beside its planner, whether the root's architect released it, a person moved it to todo under the live tree, or a person closed the issue its `blocked_by` link named;
  at its ready, that architect is told its own issue and every issue under it in a `catch-up` on its own topic and no other, which the daemon logs as it publishes it;
  it files and releases a child of its own with its own grant, and that grandchild's `child-status` reaches it rather than the root's architect;
  its `rerun_child` of its sibling and of the root is refused 403 `ISSUE_NOT_OWNED` with nothing written, and its own `backlog` in Dispatch is set back on its sibling and on the root and stands on its own child;
  when its claim fails because its launches ran out, the root's architect is told in a `worker-died` and hears the child's next notice too, and the child's next phase start relaunches the claim in the same session with fresh budgets;
  and a child's architect is suspended with the child when the root's architect writes `backlog` on it, and the child's rerun resumes that session

- `retro-after-close.sh`

  when an issue Legion started closes and its last run had no retro, Legion runs that retro after the close, in the way it runs a production check after a merge (dispatch://INFRA-5602), driven through the whole daemon `legion start` boots, over a PostgreSQL the caller names and a `nats-server` of the run's own, with the real Envoy listener beside the Dispatch and GitHub stand-ins and each claim the proof needs played over the daemon's own HTTP routes and worker stream:
  each retro's agent gets one task after the close, which says the issue is closed, that the retro moves it nowhere and the retro skill's steps that move work back do not apply, that a finding goes to the tree's root architect and not to the issue's own architect, and that a requirement another open child of the same parent carries is pending and goes to no one;
  it completes with a plan rating, which the daemon takes (200) and records beside the retro's row in `dispatch steps`, whose start and end the proof reads, and the issue's status stays as the close left it, a backward move of it refused;
  a child closed by its architect or by a person, one moved to backlog before its close, a root a person closes after its first phase, one parked in icebox and closed inside its linger and one parked in triage whose linger ended before its close, and a parent whose child started before its own first phase each get the one task, the agent resumed in its kept session, relaunched in a reopened lifecycle or launched for it;
  a retro running at the close keeps its turn and its completion is taken, an issue whose last run had its retro gets no other (its merge, a retro that moved the work back), one Legion never started gets none, and a retro left open when the issue returns to todo ends stopped with no rating;
  the root's retro agent publishes one finding to the root architect's role topic through the real listener, which keeps it and reports the wake that resumes the architect's claim in its kept session, and the resumed session is delivered the finding and receives the daemon's retro wake task

- `conflict-no-takeover.sh`

  A conflict on a strict base does not interrupt a tester's round or request a merge forward.
  The proof runs the daemon with PostgreSQL and NATS.
  It publishes the push onto `main` as a `notifications.github.…` envelope on the `ENVOY_NOTIFICATIONS` stream and drives the roles through the daemon's HTTP routes and worker stream:
  the daemon's first conflicting read is logged and sends nothing to any role or its connection while the tester's turn runs;
  the second read, a minute on, confirms the conflict on a base that requires `ci` and a current head, with no `ci` run on the head;
  the issue stays in `testing`, the tester is told once on its own role topic, nobody is asked to merge or told to hold, the architect takes no `checks-red` notice, and nothing at all is sent to the tester's connection;
  and the tester's completion at the head it tested is taken and moves the issue to `reviewing`, where nothing is asked and nobody is told of the conflict again

- `conflict-merger.sh`

  a pull request that conflicts with its base once every step of its task has run is the merger's to resolve (cybermonklabs/legion#4979), on the default steps, whose last step is the acceptance, driven through the whole daemon `legion start` boots, over a PostgreSQL the caller names and a `nats-server` of the run's own, with the push onto the base, the merger's push and its synchronize, CI's settlement and the merge as GitHub envelopes and each role's registration, turns, sign-off and completions over the daemon's own HTTP routes and worker stream:
  in `accepting` the daemon's two reads a minute apart record the conflict and tell the architect once, in an informational message, with no `checks-red` notice and no merge request;
  the sign-off and `retro` ask nothing either, and the move into `merging` starts the merger and asks it on its own role topic to merge the base forward, while the implementer's topic takes no merge-forward message and the architect is told once in a `checks-red` notice naming `merging` and the merger;
  once the merger's merge lands it is told to merge the new head once the checks that the repository requires pass, and the reviewer is asked for no new review;
  a required check that settles red on the new head is told to the merger and the architect, not the implementer;
  GitHub's merge moves the issue to `verifying`, and the read of its checks after the merge closes it, since the project runs no production check and the issue has no check to wait for; every move the daemon logged for it went from `accepting` to `retro`, `merging`, `verifying` and `done`, no read of the state ever showed it in `implementing`, nor did the daemon write `in_progress`;
  and the merger's launch names the role prompt parts the daemon composed for a merger, not the driver's own prompt, whose headings are printed beside the messages the daemon sent it

- `conflict-accepting.sh` and `conflict-retro.sh`

  an outstanding forward merge lands after the reviewer's approval while the issue stands in `accepting` or `retro`, driven through the live daemon's GitHub envelopes, HTTP routes and worker stream;
  the reviewer first takes its conflict hold, proving its topic is reachable, then takes no message or task after the landing;
  in `accepting`, CI's settlement tells the architect the merged head, and after `retro` the merger's start task names that head with no approval wait

- `behind-entry-fence.sh`

  a completion behind its phase entry is decided by the head it names and by the move that raised the entry it is behind, driven through the whole daemon `legion start` boots, over a PostgreSQL the caller names and a `nats-server` of the run's own, with the implementer's push and its synchronize as GitHub envelopes and each role's registration, turns, completions and backward moves over the daemon's own HTTP routes and worker stream:
  the tester asks for the work back with its own backward move and ends its turn, and the implementer pushes and completes, which hands testing out again by a forward move while the tester is in a turn of its own that no task of the new entry has reached;
  from that turn, a completion naming the head the tester tested, which the record has left, is refused `409 HANDOFF_STALE_ENTRY` naming both heads, and one naming no commit is refused the same way, each with nothing recorded;
  the same completion naming the head the record holds is taken `200` and puts the issue in `reviewing`;
  from `reviewing`, a phase the tester no longer works, that completion sent again and one naming a newer record of the phase are each answered `409 HANDOFF_NOT_CURRENT_PHASE`, naming no task as owed, with nothing recorded and the issue still in `reviewing`;
  and once the registered reviewer has moved the work back into testing over `POST /legion/v1/phase/backward`, with nothing pushed between, that same completion at that same head is refused `409 HANDOFF_STALE_ENTRY`, naming the move back, with nothing recorded and the issue still in `testing`

- `merge-wait-readable.sh`

  a reader of the state can tell a head that stopped from a head that is moving, driven through the whole daemon `legion start` boots, over a PostgreSQL the caller names and a `nats-server` of the run's own, with CI's settlements, the reviews, the push, the synchronize and the pushes onto the base as GitHub envelopes and every assertion a read of `GET /legion/v1/state`:
  an approved head GitHub answers `blocked` for carries a `mergeWait` object naming the head, the state, when it was read, when GitHub last moved the pull request, the head's own concluded check runs and the head and state the architect and the reviewer were told of;
  a read that only confirms that answer moves `stateReadAt` and nothing else, which is what tells a head read a minute ago from one nothing has read for a day;
  a read that answers `behind` moves the state and the stamp together;
  a push that moves the head takes the object away with the approval, and the reviewer's approval of the new head brings it back on that head, with no `stateReadAt` until a read answers there and the new head's own check runs counted;
  an issue whose round waits on nothing and an issue whose pull request the record does not hold open carry no `mergeWait` key at all;
  and the wait ends when GitHub answers `clean`, which a settlement alone never does

- `phase-entry-converge.sh`

  the work of a phase entry reaches the worker that entry names, driven through the whole daemon `legion start` boots, over a PostgreSQL the caller names and a `nats-server` of the run's own, with the implementer's push and its synchronize as GitHub envelopes and each role's registration, turns, completions and backward moves over the daemon's own HTTP routes and worker stream:
  the tester's start waits for the launch the daemon's wake pacing holds, with entry 1's task queued on its claim;
  the launch runs while the implementer is still in its turn, so that task stays held, and the issue's phase changes twice — the tester's own backward move and the implementer's push and completion — which raises the tester's phases row to entry 2 with that entry's own task while its claim still holds the task of entry 1;
  once both turns end the tester is sent the task it held, the completion it reports for that work is refused `409 HANDOFF_STALE_ENTRY` naming both entries and recording nothing, and the entry the phase is on reaches the same connection as a task of its own, whose completion is taken;
  a start row deleted from the outbox before any lane ran it loses no work, since with no fact of the project arriving the daemon's own entry sweep sends that entry's task to the implementer's live connection;
  and one read of `GET /legion/v1/state` carries the issue's `phaseEntry` and `givenEntry`

- `provider-error-retry.sh`

  a turn that ends in a provider error keeps its task, and the operator restarts the claims such turns leave (dispatch://INFRA-956 R2 and R3), driven through the whole daemon `legion start` boots, over a PostgreSQL the caller names and a `nats-server` of the run's own, with three real `omp --mode rpc` panes under the real `legion worker-shim`, each carrying this checkout's two plugins and answered by a model stand-in of the driver's own:
  a 529 keeps the task on the claim and the daemon sends it to the same session again after 30 s, 60 s and 120 s;
  the sixth such turn in a row tells the project's controller once and holds nothing (the daemon tells the issue's architect too, and this script reads the controller's copy alone);
  an OpenAI `finish_reason: content_filter` with no fallback model left carries no HTTP status at all, so the task goes again after 30 s, holding the issue for nobody;
  an HTTP 400, a client error that is none of 401, 403, 408 and 429, fails the claim and holds its issue for its architect;
  and `legion claims stop`, `legion claims retry --fresh-session` and `legion claims list`, the built binary against that daemon, drive and read the claims the first and the fourth leave.
  Needs an Oh My Pi (`LEGION_OMP_PATH`), `git` and `jj` 0.38 or later; no cluster and no tmux, so a Legion pod, a devbox and `e2e.yaml`'s hosted runner all run it

- `claim-compaction.sh`

  the compaction and the fresh session an operator and a project's controller have over a claim whose provider keeps refusing its session (dispatch://INFRA-956 R3), each driven through both of its doors, over the whole daemon `legion start` boots, a PostgreSQL the caller names and a `nats-server` of the run's own, with four real `omp --mode rpc` panes under the real `legion worker-shim`, each on the overlays a deployment renders — the claim's one model and a small `compaction.keepRecentTokens`:
  a compacted worker keeps its session, that session holds a compaction entry of method `handoff` with a text document, since the daemon asks Oh My Pi for a handoff and never for a `compact` (dispatch://INFRA-5798), and the task it owes goes once and only after the compaction, while a root architect that owes nothing is sent nothing;
  a compaction whose endpoint holds the handoff past `worker_rpc_timeout_seconds` and past 30 s still returns its real answer, and a `fresh_session` asked for while it runs is refused;
  a refused handoff and an already compacted session are reported to the caller, with the owed task sent again all the same;
  a compaction that ran puts the run of provider-error turns back to zero, so six more such turns tell the project's controller a second time;
  a suspended, a stopped, a failed and a Claude Code worker, a worker in a turn and role `controller` are each refused in their own words through both doors;
  a fresh session starts the phase worker on its issue's current phase task and the root architect on its catch-up;
  and a fresh session starts a worker whose pane's process group was killed out from under a daemon that took no report of that death, the planner through the operator's command and the root architect through the controller's door, where the same request against the same pane while its process is alive and in a turn is refused.
  Needs an Oh My Pi (`LEGION_OMP_PATH`), `git` and `jj` 0.38 or later; no cluster, no Claude Code and no tmux, so a Legion pod, a devbox and `e2e.yaml`'s hosted runner all run it

- `role-prompt-rule.sh`

  a role process is launched with the role prompt the daemon composed for its role, driven through the whole daemon `legion start` boots, over a PostgreSQL the caller names and a `nats-server` of the run's own, with three real `omp --mode rpc` panes under the real `legion worker-shim`, each answered by a model stand-in of the driver's own:
  one tree with one child is seeded, so the daemon starts three roles, its root architect and its planner and the architect of the child;
  once every pane has registered and reported ready, the driver takes the `legion worker-shim` pid that claim's locator carries, finds that shim's child whose argv[0] is `LEGION_OMP_PATH` (the shim starts Oh My Pi as a child), reads that Oh My Pi's own command line from `/proc/<pid>/cmdline`, takes the word after `--append-system-prompt` from it, the path of the prompt file, and reads that file;
  each role's prompt is the bytes of every part the composer gives that role, read from the composer's snapshot below the state directory and in the composer's order, followed by a blank line and the addressing its launch carried, and nothing after it;
  the child's architect's addressing names the root's architect as the architect above it;
  and a part that is not where its role's composition puts it fails the proof naming the role, the Oh My Pi pid, the part and where its bytes stand.
  The proof holds no word of any prompt, so a changed sentence or heading of a part passes it.
  Needs an Oh My Pi (`LEGION_OMP_PATH`), `git` and `jj` 0.38 or later, and no model route; no cluster, no Claude Code and no tmux, so a Legion pod, a devbox and `e2e.yaml`'s hosted runner all run it

- `codegraph-text.sh`

  a real Oh My Pi role session and its `deep-worker` see the CodeGraph warm-up rule and no index maintenance advice in the plugin's prompt, tool definition or results.
  The role session queries a scratch index after one source file changes, and the proof checks that the answers still report the change and that `node` returns the current source.
  Needs a Legion issue pod or a host with the same profile, pinned Oh My Pi and CodeGraph CLI; the model stand-in needs no model key.

- `late-completion.sh`

  a completion the `legion` tool sends after the issue moved on is answered for the phase the role left (dispatch://INFRA-3146), driven through the whole daemon `legion start` boots, over a PostgreSQL the caller names, a `nats-server` of the run's own and the real Dispatch server this checkout builds, with three real `omp --mode rpc` panes under the real `legion worker-shim`, each answered by a model stand-in of the driver's own that calls the `legion` tool's `handoff_complete` with a `tool_use` block, so every completion is the request the shipped plugin builds:
  the implementer completes implementing at the commit the issue's shared jj workspace stands on, pushed to `legion/<issue>@origin`, and the issue moves to `testing`;
  with the tester's commit, pushed nowhere, now the commit that workspace stands on, the finished implementer, given a second turn by `legion claims deliver`, calls `handoff_complete` again, the tool runs none of its push checks for the phase the implementer left and names its own implement record, and the call is refused `409 HANDOFF_NOT_CURRENT_PHASE` in one request, which the daemon's own line for each answer counts;
  the tester completes testing naming its own test record and the issue moves to `reviewing`;
  the finished tester, given a second turn the same way, calls `handoff_complete` again, the tool names its own test record, and the call is refused `409 HANDOFF_NOT_CURRENT_PHASE` in one request;
  and the reviewer the pass started, its turn held while its review App's approval moves the issue to `accepting`, then completes, the tool names its own review record, and the completion is taken, which `GET /legion/v1/state` shows on the reviewer's phases row, with the issue still in `accepting`.
  Needs an Oh My Pi (`LEGION_OMP_PATH`), `jj`, `git` and `bun`; no cluster, no Claude Code, no GitHub and no tmux, so a Legion pod, a devbox and `e2e.yaml`'s hosted runner all run it

- `busy-relaunch-delivery.sh`

  a worker in a turn is sent its task once and again only after that turn, the turn that serves a task settles it, and a relaunched process reads what the relaunch ended in the first prompt it is sent (dispatch://INFRA-3276 R4 and R3), driven through the whole daemon `legion start` boots, over a PostgreSQL the caller names and a `nats-server` of the run's own, with five real `omp --mode rpc` panes under the real `legion worker-shim`, each carrying this checkout's two plugins and answered by a model stand-in of the driver's own, one of them recalling from a Hindsight stand-in whose held recall is the measured wait between Oh My Pi's acknowledgement of a prompt and that prompt's turn:
  a task whose prompt waits on that recall past the daemon's five-second wait for its turn is answered busy at most once, its late turn confirms it and that turn's result retires it, no prompt result is dropped as stale and nothing is sent after it;
  a task queued while a turn of Oh My Pi's own runs, the one an `async` bash job's result starts, is sent only after that turn;
  a newer task `legion claims deliver` queues during a late turn is taken and sent after it, and a worker in no turn is sent its task at once;
  and a phase worker and a root architect that die with a `task` subagent running, the architect a second time holding a task in its turn, and a worker that dies in its task's turn with an `async` bash job running are each sent a first prompt that names that work and the death, the root architect's catch-up opens with the same sentence, and each claim row's `ended_work` records it.
  `--base-commit <rev>` makes the same run over a `git archive` of that commit, which is the negative control: five of the steps fail there, each at the assertion it names.
  Needs an Oh My Pi (`LEGION_OMP_PATH`), `git` and `jj` 0.38 or later; no cluster, no Claude Code and no tmux, so a Legion pod and a devbox both run it

- `live-rig-smoke.sh`

  the rig the daemon's live proofs run on ([`packages/daemon/internal/daemon/RIG.md`](../../packages/daemon/internal/daemon/RIG.md)) boots, and its parts work together, one step each, driven through the whole daemon `legion start` boots, over a PostgreSQL the caller names, with the Envoy listener release production pins, built from its own commit and run with production's configured session age, a `nats-server` of the run's own with the grants production renders, two real `legion worker-shim` processes around real Oh My Pi sessions with this checkout's two plugins, an implementer and the project's controller, and a scratch Dispatch that publishes its events on the rig's NATS:
  the listener is the pinned build, and the implementer's session registers with it and holds its role;
  each process reaches NATS as its own user, and a client that presents no credential is refused a publish to a role's subject;
  the daemon reads the claim ready through the real shim, its task answered by the model the run took;
  a role message reaches the session's transcript once;
  the scratch Dispatch's event is stored on the rig's stream;
  the daemon restarts on its own port and the shim binds to it again;
  the front refuses a session's registration and then lets it through;
  the controller runs in its own window and holds its role, and a tick reaches its transcript once;
  and the run's teardown read names the rig's processes, of which a killed process group leaves none.
  Needs an Oh My Pi (`LEGION_OMP_PATH`), `git`, `jj` 0.38 or later and `bun`; no cluster, no container and no tmux, so a Legion pod runs it, on the model gateway or on the stand-in, and `e2e.yaml`'s hosted runner runs it on the stand-in

- `handoff-records.sh`

  a phase's handoff is a record on its Dispatch issue (sjawhar/legion#2354), driven against the real Dispatch server this checkout builds, on a database of its own, and the whole daemon booted with `dispatch_url` at it, over a PostgreSQL the caller names and a `nats-server` of the run's own, through the real `dispatch` CLI and `POST /legion/v1/handoff/complete`:
  a 40 KB body reads back byte for byte and two writes are versions 1 and 2, a body one byte over the cap refused 413 `CAP_EXCEEDED` by Dispatch, which owns every bound, both through the CLI and sent raw;
  a record another session wrote is refused `HANDOFF_SESSION_MISMATCH` and the planner's own moves the issue on;
  a record the daemon's own session wrote, as the issues carry from before handoffs moved to Dispatch, is refused the tester, which rewrites it, and the reviewer's task names the rewrite;
  a round-1 record named in round 2 is refused `HANDOFF_NOT_NEW`;
  the completion the real `findHandoffReport` would send carries as its commit the head the phase's newest record names under `head`, for the tester, the planner and the reviewer alike, and no commit at all where that record names none;
  with Dispatch stopped the write fails and the completion is refused `DISPATCH_READ_FAILED`, and once it is back both land and the issue's handoff list holds the record.
  No GitHub, no cluster

- `left-session-claims.sh`

  the daemon releases the Dispatch claim of a session it has left behind, a move out of the workflow releases the claim of its tree's session, and a release that leaves a claim says why in the issue's record (dispatch://INFRA-3144's `c-live-proof`), driven against the real Dispatch server and the real Envoy listener this checkout builds, on a database of its own with its events and the listener on a `nats-server` of the run's own, and the whole daemon booted with `dispatch_url` at it, over a PostgreSQL the caller names, through the real `dispatch` CLI:
  after the controller's `fresh_session`, an architect session the listener has dropped loses its claim of the root to an `issue.released` under the daemon's own session;
  a move to `backlog` releases the claim of the tree's session the same way, and the issue's record names no `claimLeft`;
  a move to `backlog` leaves a person's claim, and the record names `claimLeft` with holder `user:smoke` and reason `person`, which the record route serves no caller below the `claim-left` contract entry.
  Run with `--base-commit <rev>` from a full checkout, it is the change's negative control.
  No GitHub, no cluster

- `register-gate-basis.sh`

  a root architect's own `legion` tool makes the registration that opens its design-gate step on an ancestor's approval (dispatch://INFRA-3320's k8, R1), driven against the real Dispatch server this checkout builds, on a database of its own with its events on a `nats-server` of the run's own, and the daemon in the driver's process reading them, over a PostgreSQL the caller names, through `packages/pi-legion`'s tool under bun with the plugin's own daemon client and envoy-client's `DispatchClient`:
  `register_gate` with step `spec`, the root's own primary document, the basis `dispatch://<P>/spec` at the version the person approved and a reason is looked up on P and sent with one grant, and the daemon records the root's spec step open on P's approval;
  with an ask block open in the root's spec, the same call is refused by the tool, naming the block, before any request reaches the daemon, and the daemon records nothing.
  `REGISTER_GATE_BASIS_DISPATCH_ROOT` names another checkout to build that Dispatch from.
  With `REGISTER_GATE_BASIS_ACROSS_PROJECTS=1` the roots are of project `LEGION` and the issues they rest on of project `OTHR`: the root is set under P through Dispatch's own parent route (or, with `REGISTER_GATE_BASIS_LINK=sql`, by a write of its parent straight into the scratch Dispatch's database), a second root's step waits on another issue's open approval request and opens at the first controller tick after the person approves it, and a third root's registration is refused with `BASIS_ACCEPTED` once the issue it rests on stands in retro.
  Every run keeps the scratch Dispatch's whole event log, `dispatch-events.jsonl`, in its evidence directory.
  Run with `REGISTER_GATE_BASIS_TOOL_ROOT` at the commit the branch starts from, it is the change's negative control; across projects, run with `REGISTER_GATE_BASIS_DISPATCH_ROOT` at a Dispatch that takes no parent of another project, it fails at `world`.
  No GitHub, no cluster

- `register-gate-basis-across-projects.sh`

  `register-gate-basis.sh` across two projects through Dispatch's own parent route, on the Dispatch this checkout builds, which takes a parent of another project: each root of `LEGION` is set under its issue of `OTHR`, its registration on an approved issue of `OTHR` opens its step, a registration on an open approval request of `OTHR` opens at the one controller tick after the person approves, and a registration once that issue is accepted is refused with `BASIS_ACCEPTED`.
  This is the run of the cross-project gate `e2e.yaml` makes on a hosted runner.
  With `REGISTER_GATE_BASIS_DISPATCH_ROOT` at a checkout of the commit before the change that lets a parent be in another project, it fails at `world` with `400 PARENT_INPUT`.
  No GitHub, no cluster

- `parent-waits.sh`

  a parent starts no phase while a Dispatch child of it is open (dispatch://INFRA-3320's k14, R9 to R12), driven through the whole daemon `legion start` boots, over a PostgreSQL the caller names and a `nats-server` of the run's own, with the child's moves as Dispatch envelopes, the opening and the merge of its pull request as GitHub envelopes, and each role's registration, turns, grants, release and completion over the daemon's own HTTP routes and worker stream:
  a root implementing in its slot, whose architect releases a child under it with `release_children`, stands in `awaiting_children` at the next admission pass, in `admission.blocked` naming the child and in neither `admission.active` nor `admission.waiting`;
  its implementer, in the middle of the phase, gets one message on its own role topic naming the child and saying the phase ended, and keeps its turn, and its architect gets one `awaiting-children` notice;
  the implementer's completion of the ended phase is refused `409 HANDOFF_NOT_CURRENT_PHASE`, and the root stays in `awaiting_children`;
  and once the child's pull request has merged and the child is done, the root stands in `implementing` with a slot, and its implementer is started with a task that names the child that merged and asks for no merge of the default branch.
  With `record.ChildOpen` made to answer false, it is the change's negative control.
  No GitHub, no cluster, no agent

- `approved-version-news.sh`

  one approval request covers a root's spec and its Verification document, and an approved new version reaches the worker holding each affected issue's phase, naming what changed, without the daemon moving an issue or stopping a turn (dispatch://INFRA-175's check `c-live`).
  Part one is a driver with no agent, against the real Dispatch server this checkout builds, its events on a `nats-server` of the run's own, and the whole daemon `legion start` boots, over a PostgreSQL the caller names:
  the news of an approved spec version waits behind a reviewer's open turn, then names the changed section and both versions, and the issue stays in reviewing until the reviewer's `request_backward_move`;
  one request names both documents, `register_gate` takes `criteria` beside `spec` under `root-issues`, one approval opens both rows, and a new Verification version closes one;
  a checks-only version reaches the architect holding an accepting root, an implementing root's implementer, the reviewer a tester's pass starts, the merger a closed gate held back, and, in a tree with children, the root's holder alone;
  an answered ask block, a merged root and a daemon under `gates.design: off` send nothing, each in a window a delivery of the same run arrives in.
  Part two is real Oh My Pi sessions on this checkout's role prompts and on the base commit's, three runs of each of three steps in each arm it runs in, `a4` and `answers` in the head arm alone since each one's base arm passed every run of the measurement that retired it, so `off` is the one step whose control can bite at its base:
  an architect that writes a new version tells the holders with its own Envoy message, a child's own architect once its parent's review approved the version, and a reviewer told of an approved version moves its issue back when its review is stale and comments when it is current.
  The steps, their arms and the count of runs are the driver's step table's, which the driver prints as its plan and the script reads.
  `APPROVED_VERSION_NEWS_STEP`, `APPROVED_VERSION_NEWS_ARM` and `APPROVED_VERSION_NEWS_RUNS` narrow part two to one step, one arm and a count of runs, so one command measures one arm.
  Such a run is a measurement, and its last line reads `MEASURED`, never `PASS`.
  A run of both parts is the default, and `--part one` runs part one alone.
  `--control` runs part one against the daemon and the Dispatch of the base commit, the parent of the first commit in `HEAD`'s history that adds a news mark, taken with `git archive`.
  `--base-commit <rev>` does the same against another commit.
  That run must fail at A2's first one-approval check, in that check's own words.
  A model for part two and a loopback PostgreSQL; no GitHub, no cluster

- `merger-queued-conflict.sh`

  real Oh My Pi merger sessions act on a pull request whose merge queue entry GitHub keeps `UNMERGEABLE` without removing it, as the merger prompt's rule for such an entry says (the check `c-queued-live`), each run on the whole daemon `legion start` boots, the real Dispatch and Envoy listener this checkout builds and a stand-in of the merger pane's `gh`, over a PostgreSQL the caller names:
  in `conflict`, a head that conflicts with main's tip, the merger takes the entry out, merges main's tip into the head with no conflict marker, tells the reviewer of the new head, and queues it again once it is approved and its checks passed;
  in `ahead`, a head that conflicts with the merge group of the entry ahead, the merger waits until that entry has left, then takes its own entry out and queues the same head again, with no push;
  in `group-failed`, a head whose own merge group failed a required check, the merger names the failed check and calls nothing a conflict.
  Each scenario runs three times on this checkout's merger prompt, the head arm, and three times on the merger prompt of `git merge-base origin/main HEAD`, the base arm, which has no rule for such an entry and is the control.
  `MERGER_QUEUED_CONFLICT_SCENARIO`, `MERGER_QUEUED_CONFLICT_ARM` and `MERGER_QUEUED_CONFLICT_RUNS` narrow the runs to one scenario, one arm and a count of runs, so one command measures one arm.
  Such a run is a measurement, and its last line reads `MEASURED`, never `PASS`.
  A model and a loopback PostgreSQL; no GitHub, no cluster

- `dispatch-broker.sh`

  every Dispatch client a Legion deployment runs writes with a token the secrets broker issued (dispatch://INFRA-4425's K2, K3 and K4), and a tool's reads go through `dispatch proxy` with one trade for each renewal of the role's token (dispatch://INFRA-4799's C2), driven against the broker's own test rig on a PostgreSQL the caller names, the real Dispatch server this checkout builds on a database of its own behind a recording proxy, and the real clients — the daemon's own Dispatch client, the `dispatch` command, and one process holding the client that command builds and the client the pi-envoy plugin builds:
  the daemon's client writes on an issue of its project and on an issue of another, an issue message on each and on the other a status and its step, rating, plan and role holder records, each accepted under `DPoP`;
  a write of it whose proof names an origin outside `DISPATCH_PROOF_ORIGINS` is refused 401 `BROKER_TOKEN_PROOF_INVALID`;
  `dispatch whoami`, in a role's environment read from the launch golden `pod-with-dispatch-broker.json`, acts for the role's person and names the project its token names, and without the setting both messages carry `Bearer` and whoami runs under the shared token;
  with a role's token of its project every kind of write a role makes, through the command and through the plugin's client, three writes of the command on another project's issue, and with the daemon's token every method of the daemon's client, is answered 2xx, while with a token of another project each write on the first project's objects is accepted too, but for the daemon script's step record, its rating and its plan, refused 403 `STEP_WRITER`, and its role holders, refused 403 `ROLE_HOLDER_FORBIDDEN`, since that token's session is no daemon's, and an upload into another session's conversation is refused 403 `SESSION_SCOPE`;
  with `LEGION_E2E_TOKEN_RENEWAL=1`, in place of those, the three long-lived clients write over three lifetimes of a 420 s token with no restart, and once their pod's token is one the broker refuses for good they stop with the broker's refusal and send Dispatch nothing, which takes about fifteen minutes;
  and with `LEGION_E2E_PROXY=1`, alone, in place of all of those and of the `LEGION_E2E_TOKEN_RENEWAL=1` run, `TestTheProxyServesAToolRunWithOneTradeForEachRenewal` runs `dispatch proxy` in a role's environment with a Python standard-library client over its unix socket for 480 s, longer than two renewal periods, 420 s, of a 420 s token: a file's version reads back with the bytes uploaded, one comment POST sent twice under one `Idempotency-Key` is answered 201 both times and replayed the second, the client makes at least 2,000 requests and each read is answered 200, and the trades, counted as distinct tokens at the recording proxy, are exactly 3, the second and the third each traded at the half life of the one before, at most 1 + T / (L - 300) and the count the proxy's exit line names, while the same proxy without `DISPATCH_TOKEN_BROKER` exits 2 and runs no command, which takes about nine minutes past the rig's start.
  Each test writes its tables to `TMPDIR` and logs their path.
  Each test the mode selects must print its own `--- PASS` line, which [`lib/go-tests-passed.sh`](#libgo-tests-passedsh) reads, and a run whose go test exits 0 fails naming each test that printed none, since a skipped test and a `-run` that matches no test exit 0 too.
  go test's output is kept in a file under `TMPDIR`, whose path the run prints before go test starts.
  The Envoy listener and GitHub are stand-ins that know no session and no installation; no cluster

- `step-records.sh`

  each phase of an issue leaves a step record on its Dispatch issue, and a person reads the records back with the real `dispatch steps` command, driven against the real Dispatch server this checkout builds, on a database of its own, and the whole daemon booted with `dispatch_url` at it, over a PostgreSQL the caller names and a `nats-server` of the run's own, with one issue that walks planning to done with one failed review:
  with the Dispatch process stopped once the issue is in reviewing for the second time, the review, the acceptance and the retro complete, `dispatch steps` fails naming the unreachable server, and the daemon's outbox holds the issue's step records unfinished; once Dispatch is back, the records of those three steps reach it, each ended, within the outbox's longest backoff and one lease, and then the merge walks the issue to done and its record reaches Dispatch, ended, within the same bound of the merge;
  `dispatch steps --issue <KEY>`, run as a person with their personal token, prints `<KEY>: 10 steps in 1 tasks`, the line `task default needs …` of the default plan, which the check passes over, and the ten runs, each ended with its result and an agent, each of kind `step` with its model, and reports the failed review missing once its record is deleted from Dispatch's database;
  a step write that names another session is refused `403 STEP_WRITER`, and the same body as the daemon's own session is taken.
  No GitHub, no cluster

- `step-records-read.sh`

  the read, after the merge, of the step records of one issue a deployed Legion ran to done, judged by its plan: `dispatch steps --issue <ISSUE>` and `dispatch plans --project <PROJECT> --since 1970-01-01T00:00:00Z`, each run once in the operator's own shell with the operator's own credential.
  It passes only when each step of the issue's plan, from 1 to its last, has a record in the role the plan names, the retro and the merge each have a record, every record has ended, every record of kind `step` or `retro` names an agent and every record of kind `step` a model;
  a read that lists no record, or that fails, or a plan read that gives no plan of the issue, is `UNKNOWN` and never a pass.
  A deployed Dispatch and the operator's credential; it starts nothing

- `forward-count.sh`

  reads retro and merge returns for a date window from deployed Dispatch, GitHub and the transcript store.
  With readings, it writes a verdict for each project and for the whole window.

- `plan-ratings.sh`

  each retro of an issue rates the plan the issue ran, and a person lists the finished issues of a project with the real `dispatch plans` command, driven against the real Dispatch server this checkout builds, on a database of its own, and the whole daemon booted with `dispatch_url` at it, over a PostgreSQL the caller names and a `nats-server` of the run's own, with four issues of one project:
  three walk planning to done, the first with one failed review, and their retros rate the plan 3, 4 and 5;
  `dispatch plans --project <PROJECT>`, run as a person with their personal token, prints the three, newest close first, each with the default plan, its one rating with its reason, its time and `failed steps` 1, 0 and 0, and reports the first issue's `failed steps 0` once the failed review's record is deleted from Dispatch's database;
  [`plan-ratings-read.sh`](#plan-ratings-readsh), which runs that command itself against the same Dispatch, passes on the first issue and fails on the fourth, which is not finished;
  the fourth issue's retro, completed with no rating from a claim at the contract that added the rating, is refused `400 PLAN_RATING_REQUIRED`, and the same completion with a rating is taken.
  No GitHub, no cluster

- `plan-ratings-read.sh`

  the read, after the merge, of the plan and the ratings of one issue a deployed Legion ran to done: `dispatch plans --project <PROJECT> --since 1970-01-01T00:00:00Z` run once in the operator's own shell with the operator's own credential, and the line of `<ISSUE>` judged.
  It passes only when the issue is listed with a plan and at least one rating, each with a reason, and prints the issue's time as `unknown` where Dispatch knows none;
  a read that lists no finished issue, or that fails, is `UNKNOWN` and never a pass.
  A deployed Dispatch and the operator's credential; it starts nothing

- `plan-guidance.sh`

  a deployment's plan guidance reaches the launch of an owner and of no other agent, driven against the real Dispatch server this checkout builds and the whole daemon booted with `dispatch_url` at it and `plan_guidance` naming a file of planted text, over the package's fake runtime:
  the architect of a person's issue is launched with the guidance after its addressing, the planner with none, the daemon's settings serve the file's path, and `legion config check` names it;
  the control, run first, is the same run with `plan_guidance` unset.
  No GitHub, no cluster

- `step-models-check.sh`

  the check `c-real`: the step records of each issue, read with `dispatch steps`, against their agents' transcripts and the daemon's read lines.
  For each harness it takes one step its agent ended, with both reads more than 2 s from any response.
  The end read leaves out the response of the step's completion call, which the count includes.
  That step's set model must be the settings', and its counts known, at least 1, and the transcript's between the reads.
  No record may name a model its transcript does not hold.
  `live-at-both-reads` holds a step that another fact ended to the same four things, as a second verdict.
  A deployed Dispatch, the operator's credential, the daemon's JSON log and each agent's transcript, and it starts nothing

- `owner-steps.sh`

  the plan the owner of an issue gives picks which of today's steps run and in which order, driven against the real Dispatch server this checkout builds, on a database of its own, and the whole daemon booted with `dispatch_url` at it, over a PostgreSQL the caller names and a `nats-server` of the run's own, with five issues of one project:
  the owner writes `plan.md` with one task `a` whose steps are `implementer reviewer` through the real `dispatch artifact` command and gives it with `register_plan` before the gate opens, and the issue walks implementing, reviewing, retro and merging with no planner and no tester launched, and GitHub's merge takes it to `verifying`, where its close waits for its checks, or on through it to `done` once they pass;
  `dispatch steps --issue <KEY>`, run as a person, prints task `a`'s two steps, then the retro and the merge;
  an issue given no plan walks the project's default steps and holds their rows;
  an issue given `implementer reviewer tester` launches its steps in that order and walks them to its merge;
  its controls delete an issue's plan rows, during its planner's work and before its gate opens, give a plan with a role nobody defines, which is refused `409 PLAN_REFUSED`, and give the plan `tester implementer`, which is refused `409 PLAN_REFUSED` too.
  No GitHub, no cluster

- `production-check-look-id.sh`

  a production check's look report gives the look's secret id, which only that look's own task carries, and the daemon takes the look a report is of from that id and never from the turn the report came in (dispatch://INFRA-3518), driven through the whole daemon `legion start` boots, over a PostgreSQL the caller names and a `nats-server` of the run's own, each checking role's agent a raw shim of the driver's own on the daemon's worker stream:
  a report made in the late turn of a look's task is recorded against that look, and the daemon stops sending that task;
  a testing turn that starts while the first look's task is in flight is no report of that look, whatever it names;
  a report of a look its bound ended is taken until the next look starts, and one of a look the next look replaced is refused `409 CHECK_LOOK_NOT_OPEN`;
  a look's task ends with its look however the look ends, and a check stays open while its issue runs again and closes as not run at the run's next merge or at its leave with no merge;
  the boot on a store the release before left gives a new look id and a new task to each open look that `workflow.Engine.RepairOpenChecks` names, among them a look of a root out of the workflow whose look id the way back kept ("Rolling back the release whose look report gives its look id" in `docs/kubernetes.md`) and whose tester holds that id in a delivery that holds none, while a root that runs again keeps its look's id, and no text that release left reaches a connection;
  and no look id is in a route a role reads or in the daemon's log.
  `--base-commit <rev>` makes the same run over a `git archive` of that commit, which is the negative control: each step but `id hidden` fails there, at the assertion its check's negative control names.
  Needs `go`, `git`, `jj` 0.38 or later, `awk`, `tar` and `python3`; no cluster, no agent, no bun and no tmux, so a Legion pod, a devbox and `e2e.yaml`'s hosted runner all run it

- `owner-steps-client.sh`

  the calls the `legion` tool makes for an owner's plan, made by the plugin's own daemon client (`createLegionDaemonClient` under bun, each grant from `mintClaimGrant`, each completion through the phase op `executePhaseOp`) against the whole daemon booted as [`owner-steps.sh`](#owner-stepssh) boots it, over four issues of one project:
  `register_plan` with the architect's grant is taken, and `register_plan` and `stop_task` with an implementer's are refused `403 ARCHITECT_REQUIRED`;
  a tester's `handoff_complete` with `return_to 1` returns task `a` to its step 1, and `return_to 2` is refused `409 RETURN_REFUSED`;
  `stop_task` holds the issue `task-stopped`, and the stopped task's report is refused `409 TASK_STOPPED`;
  the plugin of the release before, which the run builds from main itself, reads this daemon's state and its `TASK_STOPPED` within the turn its pane was in at the upgrade, and its own registration is refused `409`.
  No GitHub, no cluster

- `review-range.sh`

  a later review round is told the commit the review before it read, driven against the real Dispatch server this checkout builds and the whole daemon booted with `dispatch_url` at it, as `handoff-records.sh` drives them, with the review App's review, the implementer's push and GitHub's synchronize as GitHub envelopes:
  the reviewer's task of a first round ends with ` Last reviewed commit: none.` and its ` Review entry: <n>.`;
  after the reviewer requests changes at head X, the implementer pushes a new head and the tester passes, the reviewer's task of the second round holds ` Last reviewed commit: X.`;
  with that commit cleared from the reviewer's phases row between the rounds, the second round's task names `none`;
  and a first round's `REQUEST_CHANGES` from another review-App session is set aside, leaving the issue in reviewing and no commit recorded.
  No GitHub, no cluster

- `experiment.sh`

  a project's declared experiment draws a group for each new issue, and the group sets how the issue is done, driven against the real Dispatch server this checkout builds, on a database of its own with its events on the run's own `nats-server`, and the whole daemon booted with `dispatch_url` at it, its project declaring the experiment `planning` at mode `on`, whose arm `a` names `plan: owner` and arm `b` `plan: default`:
  two issues handed to Legion at the arm `a` read in `legion state` as `planning: 2 issues — 2 a (on)`, each with its assignment in `legion state --json`;
  the owner of the first writes `plan.md` with `dispatch artifact` and gives it with `register_plan`, which takes it, and its run starts at `implementing`;
  after the daemon is booted again at the arm `b`, `register_plan` on a third issue is answered `409 PLAN_NOT_TAKEN` at both sends, its run starts at `planning`, the project's default steps, and the first two issues keep the arm `a`;
  `dispatch steps --issue <KEY>` prints `Experiment planning: variant b.` above the third issue's steps and `Experiment planning: variant a.` above the first's.
  No GitHub, no cluster

- `delivery-rank.sh`

  Dispatch ranks the daemon's waiting line, including returns, prerequisites and inputs the caller cannot see.
  The proof changes project settings while daemons run, holds and refuses rank reads, and checks mixed releases and `legion rank-readers`.
  No Docker, model, GitHub App or deployed Dispatch.

  See [delivery-rank.sh](#delivery-ranksh).

- `plan-pointer-drive.sh`

  a Legion phase worker whose task line names a stale plan-handoff pointer builds from the newest `plan.md` version the plan review approved (dispatch://INFRA-2038), over two arms that differ in the implementer's role prompt alone:
  the head arm's is composed from this checkout's `packages/daemon`, the control's from the daemon module of the commit `--base-commit` names, taken with `git archive`, and both are composed by the daemon's own composer.
  Each run stages one issue on a Dispatch server and a database of its own — a `plan.md` at eight versions carrying three of the four designs (`early` at versions 1 to 3, `standing` at 4 to 6, `unapproved` at 7 and 8), approved at version 1 and again at version 6, so versions 7 and 8 are a revision no plan review approved, and six `plan` handoff records whose first cites version 1 — runs one real headless Oh My Pi session on the composed prompt with the daemon's own task line, writes the fourth design, `mid`, as a ninth version under that session the moment it first reads the plan, and prints a row naming every plan version it read and when, which design it wrote, and the verdict on it: `approved`, `pointer`, `stale`, `unapproved` or `other`.
  `--mid-approval approved`, the default, has the watcher approve that ninth version, so the correct build becomes its design; `--mid-approval unapproved` leaves it unapproved, so the correct build stays the version 6 design.
  `--tasks 1` stages a plan of one task, which begins after that ninth version lands, so a worker that reads the plan once cannot reach it and the new text's effect is visible.
  `--tasks 2`, the default, stages a plan of two tasks, where a worker that reads the plan again between them reaches the ninth version: this staging measures how often a worker reads the plan again when no text tells it to.
  `--base-commit` is required, and the run refuses two arms whose composed prompts are the same text.
  A reproduction and a control, never a rate.
  A model and a loopback PostgreSQL; no daemon, no cluster, no GitHub

- `envoy-session-delivery.sh`

  every Envoy event reaches a real Oh My Pi session and a real Claude Code session under `legion claude-bridge` exactly once
  — agent sends and Dispatch messages, comments on a followed Dispatch issue (in their publish order), role publishes through the listener, core role publishes through the role lane, and a publish to the team topic both sessions follow
  — also when it was published while the session was killed and resumed, its NATS connection was cut, either of two listeners was killed, or Dispatch was SIGKILLed right after its writes, all built from the checkout and run in an issue pod;
  and a message stored on a session's own agent subject before that session first registers reaches it once;
  with `--build-from` an earlier revision's listener and plugins show the losses under a session restart.
  The listener Dispatch sends through names Dispatch's principal and Dispatch presents its identity there, so every Dispatch message must arrive once in every window but d, whose killed listener Dispatch cannot reach.
  Manual, never CI.

  `--serve` runs the same stack and leaves it up instead of driving the windows, which is how a check that drives a browser gets a live stack to open.
  It serves Dispatch's web app built from the checkout: the build `SESSION_DELIVERY_WEB_DIST` names, else one it builds itself.
  Both sessions use a Dispatch-enabled `envoy.json`, so a person's Send from the page can reach the session as that person's own turn.
  The script prints the Dispatch URL, Agents page, session IDs, Claude Code's `CLAUDE_CONFIG_DIR` and transcript, database name, and evidence directory.
  To restart only Claude Code, run the printed `kill -USR1 <pid>` command, including when you run `--serve --plugins-from <rev>`.
  The script resumes Claude Code with the same session ID and transcript, without publishing test events or restarting Oh My Pi or Dispatch.
  Wait for `Claude Code restart complete:` before reopening its live view.
  See the [full guide](#envoy-session-deliverysh) for browser sign-in, request logs, and socket paths.

  The browser those checks drive is Playwright's own, kept on the issue's own volume rather than on the container's disk, which is small enough that filling it evicts the pod.
  From `packages/dispatch`, once per pod:

  ```sh
  PLAYWRIGHT_BROWSERS_PATH="$TMPDIR/ms-playwright" bunx playwright install chromium
  ```

  That installs Chrome Headless Shell 156.0.8078.4 under that directory, and a run that exports the same `PLAYWRIGHT_BROWSERS_PATH` launches it with no `executablePath` of its own.
  No script CI runs downloads it

- `claude-bridge-stop.sh`

  stops the worker image's pinned Claude Code behind two real builds of `legion claude-bridge`, driving its Unix inbox and daemon RPC over stdin/stdout.
  It compares the checkout with `--base` for the stop capability, and records the raw stream, transcript, native Claude PID, timing and verdict for each case.
  Manual: a real model, no Dispatch, no daemon service and no database.

- `with-managed-settings.sh`

  runs a command with a managed-settings file at `/etc/claude-code/managed-settings.json`, on a machine whose `/etc` this account cannot write, which is what a proof of a Claude Code guard that only managed settings seat needs.
  It copies every entry of `/etc` this account can read into a directory of its own, writes the file the caller names under it as `claude-code/managed-settings.json`, and runs the command in a user and mount namespace where that directory is bound over `/etc` and a nested mapping gives the command the caller's own uid back, which Claude Code requires.
  It judges nothing: it is a harness another proof runs, and its exit status is the command's.

  ```sh
  bash scripts/e2e/with-managed-settings.sh --settings channels-on.json -- claude --version
  ```

## On a GitHub-hosted runner

[`.github/workflows/e2e.yaml`](../../.github/workflows/e2e.yaml) runs one proof per job on `ubuntu-24.04`, against a Postgres service.
Every script the `hosted` list of `.github/e2e-scripts.json` names runs there, and the `daemon-go` job of `ci.yaml` also runs `stage1-skeleton.sh`.
A proof whose row sets `omp` gets the Oh My Pi `.omp-pin` names, installed by `.github/actions/install-omp` and named to the script as `LEGION_OMP_PATH`:
`role-prompt-rule.sh`, `late-completion.sh`, `claim-compaction.sh`, `provider-error-retry.sh` and `live-rig-smoke.sh` run their panes on it, each pane answered by a model stand-in of its driver's own, so they need no model route.
None of them needs a secret, and none there may:
No API key goes into this repository, and a smoke test which calls a model runs in the deployment repository on workload identity federation.
The workflow refuses every other script by name with that row's `needs` text.
`.github/e2e-scripts.json` holds both lists, and a script in neither fails the run.

A person or a role starts a proof two ways, and takes no devbox for either:

```sh
gh workflow run e2e.yaml -f script=child-adoption   # one proof, with or without the .sh
gh pr edit <number> --add-label e2e                    # every hosted proof, on that pull request
```

A nightly run makes the whole hosted set on `main`:
GitHub starts a scheduled run from the default branch alone, so it proves main's scripts, never a pull request's.

Read the result, and take the evidence:

```sh
gh run list --workflow e2e.yaml --limit 5
gh run view <run id>        # one job per proof, each named for its script, and which one failed
gh run view --log --job <job id>
gh run download <run id>    # every evidence directory the run uploaded
```

Each job writes its evidence to one directory and uploads it as `e2e-<script>-<run id>-<run attempt>`, on a pass and on a failure.
The job sets the evidence variable of the script it runs, as `.github/e2e-scripts.json` names each, so that script writes its transcript and its logs there:

- `BEHIND_ENTRY_FENCE_EVIDENCE_DIR`

- `CHILD_ADOPTION_EVIDENCE_DIR`

- `CLAIM_COMPACTION_EVIDENCE_DIR`

- `CONFLICT_ACCEPTING_EVIDENCE_DIR`

- `CONFLICT_MERGER_EVIDENCE_DIR`

- `CONFLICT_NO_TAKEOVER_EVIDENCE_DIR`

- `CONFLICT_RETRO_EVIDENCE_DIR`

- `EXPERIMENT_EVIDENCE_DIR`

- `HANDOFF_RECORDS_EVIDENCE_DIR`

- `ISSUE_POD_START_EVIDENCE_DIR`

- `ISSUE_POD_START_SMALL_EVIDENCE_DIR`

- `LATE_COMPLETION_EVIDENCE_DIR`

- `LEFT_SESSION_CLAIMS_EVIDENCE_DIR`

- `LIVE_RIG_SMOKE_EVIDENCE_DIR`

- `LOOK_NAMES_ITS_CHECK_EVIDENCE_DIR`

- `MERGE_WAIT_READABLE_EVIDENCE_DIR`

- `NATS_CALLOUT_SESSIONS_EVIDENCE_DIR`

- `OWNER_STEPS_CLIENT_EVIDENCE_DIR`

- `OWNER_STEPS_EVIDENCE_DIR`

- `PARENT_WAITS_EVIDENCE_DIR`

- `PHASE_ENTRY_CONVERGE_EVIDENCE_DIR`

- `PLAN_GUIDANCE_EVIDENCE_DIR`

- `PLAN_RATINGS_EVIDENCE_DIR`

- `PRODUCTION_CHECK_LOOK_ID_EVIDENCE_DIR`

- `PROVIDER_ERROR_RETRY_EVIDENCE_DIR`

- `REGISTER_GATE_BASIS_EVIDENCE_DIR`

- `RETRO_AFTER_CLOSE_EVIDENCE_DIR`

- `REVIEW_RANGE_EVIDENCE_DIR`

- `ROLE_PROMPT_RULE_EVIDENCE_DIR`

- `SHARED_CLONE_EVIDENCE_DIR`

- `STEP_RECORDS_EVIDENCE_DIR`

- `SUB_ARCHITECT_EVIDENCE_DIR`

- `TAR_PIN_EVIDENCE_DIR`

It also keeps the run's own output as `output.log` in the same directory, which is what `stage1-skeleton.sh`, `dispatch-claimant-delivery.sh`, `dispatch-broker.sh` and `verification-results.sh` leave a reader:
they take no evidence variable, and that output names the path of what each keeps: a work directory of its own, or each test's tables and go test's output under `TMPDIR` for `dispatch-broker.sh`.

## stage1-skeleton.sh

```sh
bash scripts/e2e/stage1-skeleton.sh     # → "stage 1 e2e: PASS", exit 0
```

Needs:

- `go`

- `docker`

- `jq`

- `curl`

- `python3`

- `tmux`

It builds the binary from the checkout (`packages/daemon/cmd/legion`), so it proves the tree you are standing in.
When the first tmux on `PATH` is a script or mise itself, as on a devbox, the run's `PATH`, and so the daemon's, starts with the real binary that `mise which tmux` names in `packages/daemon`, the daemon's working directory ([`real_bin_path`](#librigsh) says why).
Such a devbox needs tmux pinned in mise.
CI's tmux is the runner's apt binary, which the run leaves alone.

The daemon supervises its agents under tmux, and it refuses to start without what a launch needs
— tmux on `PATH`, an `operator_token_file`, and an OMP to run
— and before anything else its plugin gate holds the Oh My Pi plugin a pane would load to this daemon's contract (`packages/daemon/internal/daemon/bootgate.go`).
The run supplies all of it: its `legion.yaml` names a 0600 operator token file in the work directory;
`LEGION_OMP_PATH` points at a stub there that answers the gate's load probe (`omp models --extension <probe> --json`) as a pane loading both plugins does
— `LEGION_PLUGIN_LOADED=yes` and, beside it, `LEGION_PLUGIN_LOADED_FROM=file://…/dist/legion.js` inside the `@sjawhar/pi-legion` package the gate read and `LEGION_PLUGIN_ENVOY_INTERFACE=1`, then `LEGION_ENVOY_INTERFACE=1` (one number on both lines, whatever the plugins' own version:
the gate compares the two with each other, never with a constant) and `LEGION_ENVOY_LOADED_FROM=file://…/dist/envoy.js` inside an `@sjawhar/pi-envoy` package;
`LEGION_PROMPT_AGENTS=resolved` and `LEGION_PROMPT_SKILLS=resolved` when the gate asks for the task agents and skills the role prompts name;
and `LEGION_AGENT_MODELS=resolved` when it asks whether those agents' models resolve
— and exits 1 on anything else, because this proof launches no agent;
and the daemon runs with `HOME=<work>/home` and no `OMP_PROFILE`/`PI_PROFILE`, where `<work>/home/.omp/plugins/node_modules/@sjawhar/pi-legion/package.json` is the checkout's `name` and `version` with the `legion` block a pack writes, since the checkout's own manifest declares no contract: its `daemonApiVersion` is the number `scripts/daemon-contract.sh` prints for the working tree, so it declares the contract this checkout's daemon requires, and `@sjawhar/pi-envoy/package.json` beside it owns the file the stub says the Envoy plugin loaded from.
The real gate against a real Oh My Pi is proven where a proof installs the plugins (`lib/install-plugin-profile.sh`); this one proves the skeleton.

Each item below names an input and its default, then what it means.

- `LEGION_E2E_PG_DSN` — unset

  the Postgres to run against.
  Unset, the script starts its own PostgreSQL 18 container (`legion-e2e-pg-<pid>`) on an ephemeral loopback port and removes it on the way out — the devbox path.
  Set, it starts no container: that is how CI hands it the job's service.
  Either way the run reads the DSN's host, port, user, password and database once, with Python's `urllib.parse`, and writes the DSNs of its first two steps from them;
  the server must check passwords, as CI's service and the container do, because the first step's wrong password must be refused.

Everything the run takes is its own, so two runs on one box
— a CI job and a devbox session, or two sessions — neither collide nor report each other as a leftover:

- a `mktemp -d` work directory (`$TMPDIR/legion-e2e.XXXXXXXX`, under `/tmp` where `TMPDIR` is unset)
  — the built binary, the four `legion.yaml`s (the daemon's, the wrong password's, the proxied daemon's and the project's second daemon's), the operator token file and the OMP stub, the daemons' `home` with the plugin manifest, the three state documents, the refusal log, and in `logs/` each daemon's, keeper's and the proxy's log.
  Removed when the run passes; **kept when it fails**, and its path printed, because those documents are the evidence.

- `XDG_STATE_HOME=<work>/xdg` — so the legions registry the run writes is its own, never the box's `~/.local/state/legion/legions.json`.
  The second daemon of the project, which starts while the first serves, runs under `<work>/second-xdg`, a registry of its own: in the first daemon's, the registry would refuse it as already running before its store opened, and it would never reach the project's hold.

- a per-run project key (`E2E` and the sum of the pid and the epoch, modulo 1,000,000), and that key with `R` after it for the daemon behind the proxy, each a Dispatch project key of at most ten characters, which is the one shape the loader takes
  — boots are counted per project, so a fresh key is what makes `boots == 1` true on a store that has served other runs, and the proxied daemon's boot is not counted in it.

- a daemon port the kernel chose, held for the whole run by a keeper ([`lib/rig.sh`](#librigsh)'s `keep_port`, [`lib/held-port.py`](#libheld-portpy)):
  `legion.yaml` names it, and each start serves on a copy of the keeper's socket (`LEGION_LISTEN_FD`, `start_kept`), so the restart serves the same port and nothing else can take it in between;
  the proxied daemon and the second daemon of the project each have a port and a keeper of their own, and the proxy a port the kernel chose;
  and on the devbox path the container `legion-e2e-pg-<pid>`.

After each of the main daemon's two healthy starts, the first and the restart, the run checks that the socket the daemon serves on is held by the daemon's and the keeper's processes alone (`held_only_by`:
the socket's inode from the `LISTEN` row of `127.0.0.1:PORT` in `/proc/net/tcp`, its holders from `/proc/*/fd`):
a copy that leaked into the daemon's tmux server, a pane or a `legion` CLI call would keep the port listening after the daemon stops.

After each healthy start the run also reads `GET /readyz` and requires 200, the daemon's own account of having reached serving (the `servingLatch` the boot sets once its runtime is built, its launcher acceptor installed and the goroutine that serves this API begun), over a route that carries no token and reads no database.
It polls that read for 5 seconds, because the daemon sets the latch on a goroutine of its own that starts when the serving goroutine does, so `/healthz` can be answered in the instant before it runs;
a daemon that answers `/healthz` and never latches fails the run all the same.
It is read at the first boot and again after the restart, never at one of them alone:
the latch is one-way and the booting process's own, so every start begins unlatched, and `/healthz` is answered whether or not the latch was set — a daemon that answers `/healthz` while it never latches is the state this read catches, at either boot.

After the first boot, the run also reads `legion state`'s `P0:` line and requires it to carry `P0 bound 3 in force, 3 in legion.yaml; none set while the daemon runs`: `admission_p0_bound: 3` from its `legion.yaml` as the bound in force and in `legion.yaml`, with none set while the daemon runs.
It then runs `legion project set-p0-bound --bound 0 --reason …` and requires exit 1 with the daemon's `400 Bad Request (INVALID_P0_BOUND)` named on stderr, the code the CLI prints beside a coded refusal's status.
Stage 1's daemon has no `dispatch_url`, so it runs no workflow and refuses every valid live change `P0_BOUND_UNAVAILABLE`, and an invalid bound `INVALID_P0_BOUND` first;
this step proves the configured bound and the floor of 1 on the real binary, so it reads neither the counts the `P0:` line gives before the bound nor the words of the refusal.

After any exit — pass, failure, or an interrupt
— the `EXIT` trap removes the container and signals the daemons, the proxy and the keepers;
`docker ps -a --filter name=legion-e2e-pg` comes back empty and nothing is left holding the run's ports.
A failed run prints each log of `<work>/logs` that holds anything: the three daemons' (`daemon.log`, `retry_daemon.log`, `second_daemon.log`), the proxy's and the keepers'.

### How it fails

Every step is fatal and names its reason:
a keeper that never held a port, a wrong password the daemon does not refuse, a refusal that does not name its host or that prints the password, a proxy that exits or holds no port, a first tmux that is a script or mise itself while neither `mise which tmux` nor `PATH` names a real tmux (`real_bin_path` refuses), a daemon that exits before it answers `/healthz` (the run stops at once and names the daemon's exit status; a daemon behind the proxy that exits at the first reset, as one that opens its store once does, stops it there), a `/healthz` that never answers (each poll times out after 2 s:
the kept port queues a request no daemon accepts), a `/readyz` that answers anything but 200 at either boot, behind the proxy or from the second daemon of the project (the failure names the status it got and the body with it, which says whether the daemon called itself starting or stopping), a daemon behind the proxy whose log does not hold exactly its two waits to open the store, attempt `1/10` with `retryIn` `1s` and `2/10` with `2s`, a socket held by any process but the daemon and its keeper, a state document that is not boot 1 with cap 4 and no issues, a `P0:` line that does not report 3 in force and in `legion.yaml` with none set while the daemon runs, a `legion project set-p0-bound --bound 0` that does not exit 1 with the daemon's `400 Bad Request (INVALID_P0_BOUND)` named on stderr, a registry without exactly one entry for this run, a `firstBootAt` that moved across the restart,
a second daemon of the project whose log holds no wait of the boot probe `project lock` naming the first daemon's pid within 30 s, that exits or answers `/healthz` while the first serves, or whose log holds no line that it took the project's hold within 30 s of the first daemon's stop, a state document of the second daemon that is not the project's third boot, a daemon that ignored a stop (SIGKILLed on the way out) or exited non-zero on one.
`stop_daemon` reads and judges the exit status, because `daemon.Run` returns 0 on a cancelled context — a non-zero status there is a defect, not a stop.

Two notes on what the script had to learn about its own surface:

- Postgres readiness is probed **over TCP** (`pg_isready -h 127.0.0.1`).
  The container entrypoint's bootstrap phase answers on the unix socket while nothing listens on 5432 yet, and a daemon that connects in that window is reset by the peer.

- The "never the password" assertion is written `grep -q … && exit 1`, not `! grep -q …`:
  `set -e` ignores a negated pipeline (shellcheck SC2251), so the negated form could never fail the run.

### In CI

On every pull request whose diff selects them, the `typecheck` job of `.github/workflows/ci.yaml` runs `go vet -tags e2e ./...` (which also compiles the e2e-tagged Stage 4a harness) in `packages/daemon`, and its `daemon-go` job installs `tmux` — the tmux runtime's tests drive a real tmux server and skip without one, and the daemon refuses to start without it
— and the pinned `jj` (through mise, as the pi-legion job does)
— the workspace tests drive a real jj, and the daemon resolves jj at boot and refuses to start without it
— then runs `go test ./...` against its Postgres service (`LEGION_TEST_PG_DSN`, and `BROKER_TEST_DATABASE_URL` for the real broker that `internal/cipher`'s contract tests drive, which fail there rather than skip without it), then this script with `LEGION_E2E_PG_DSN` pointing at the same service, so the script runs no docker of its own there.
`daemon-go` is the Go daemon's own job: that suite left the `test` job in dispatch://INFRA-1413, where one filter had to cover both it and the shell-script harnesses.

## claude-backend-tmux.sh

```sh
LEGION_E2E_MODEL_ROUTE=gateway LEGION_E2E_CLAUDE_KEY_FILE=<file holding an Anthropic API key> LEGION_E2E_MODEL_GATEWAY_URL=<gateway>/anthropic \
LEGION_E2E_REVIEW_APP_KEY_COMMAND='<command that prints the review App PEM private key>' \
  bash scripts/e2e/claude-backend-tmux.sh     # → "claude backend e2e: PASS", exit 0
LEGION_E2E_MODEL_ROUTE=key-file LEGION_E2E_ANTHROPIC_KEY_FILE=<0600 file> \
LEGION_E2E_REVIEW_APP_KEY_COMMAND='<command that prints the review App PEM private key>' \
  bash scripts/e2e/claude-backend-tmux.sh     # the same, for a devbox with no Hawk gateway: one key file for both halves
LEGION_E2E_MODEL_ROUTE=key-file LEGION_E2E_ANTHROPIC_KEY_FILE=<0600 file holding the gateway key> LEGION_E2E_MODEL_BASE_URL=<gateway base URL> \
LEGION_E2E_REVIEW_APP_KEY_COMMAND='<command that prints the review App PEM private key>' \
  bash scripts/e2e/claude-backend-tmux.sh     # the same through an Anthropic-compatible model gateway: no Anthropic key
LEGION_E2E_MODEL_ROUTE=key-file LEGION_E2E_ANTHROPIC_KEY_FILE=<0600 file> \
  bash scripts/e2e/claude-backend-tmux.sh     # the same on the proxy route: no review App key command, both roles the implement App
LEGION_E2E_PROOF_HUMAN_SECRET=GITHUB_APP_SJAWHAR_AGENT \
LEGION_E2E_MODEL_ROUTE=key-file LEGION_E2E_ANTHROPIC_KEY_FILE=<0600 file holding the gateway key> LEGION_E2E_MODEL_BASE_URL=<the in-cluster model gateway's base URL> \
  bash scripts/e2e/claude-backend-tmux.sh     # the same from a Legion issue pod, on the proxy route, whose gh is not the proof human
```

The key file may come from a secret store whose client puts the key in one command's environment (the form `agent-secrets <NAME> -- <command>` takes).
Name the gateway key your deployment issues for proof runs, never a vendor key:
a run on a vendor key exercises no gateway, and the preflight's alias note shows which key the endpoint saw.
The key is written 0600, never printed and never in an argv, and the subshell's `EXIT` trap removes the file however the run ends (a failure, Ctrl-C, or a deadline that kills the shell), where a plain `rm` at the end would leave it behind:

```sh
(
  key=$(mktemp)   # 0600 already
  trap 'rm -f "$key"' EXIT
  <runner> <GATEWAY_KEY_NAME> -- sh -c 'umask 077; printf %s "$<GATEWAY_KEY_NAME>" >"$1"' sh "$key" &&
    LEGION_E2E_MODEL_ROUTE=key-file LEGION_E2E_MODEL_BASE_URL=<gateway base URL> \
      LEGION_E2E_CLAUDE_KEY_FILE=$key LEGION_E2E_ANTHROPIC_KEY_FILE=$key \
      LEGION_E2E_REVIEW_APP_KEY_COMMAND='<command that prints the review App PEM private key>' \
      bash scripts/e2e/claude-backend-tmux.sh
)
```

Claude Code has no box-login route: Claude Code 2.1.309 writes `~/.claude/.credentials.json` by writing a temporary file and renaming it over the old one, without following a symlink, so a symlinked credentials file would be replaced on its first token refresh and the operator's own file would keep a refresh token that is already spent.
This script keeps its key file and gateway.

**CI does not run this script.**
It runs in two places.
On a devbox it runs from the operator's own Oh My Pi session, on either route to GitHub below, and that session's `gh` is the proof human.
In a Legion issue pod it runs on the proxy route, with `LEGION_E2E_MODEL_ROUTE=key-file`, the model gateway's key file as `LEGION_E2E_ANTHROPIC_KEY_FILE`, `LEGION_E2E_MODEL_BASE_URL` the in-cluster model gateway, `LEGION_E2E_PROOF_HUMAN_SECRET=GITHUB_APP_SJAWHAR_AGENT` and no `LEGION_E2E_REVIEW_APP_KEY_COMMAND`.
It proves `worker_backends` on the tmux runtime: a real Go daemon whose `legion.yaml` puts the implementer on Claude Code (`worker_backends:
{implementer: claude}`) drives one scratch Dispatch issue, a real Oh My Pi architect and planner take it to implementing, the implementer runs as `legion claude-bridge -- claude -p …` in its pane, and its completion moves the issue to testing, where the daemon starts an Oh My Pi tester.
That tester's verdict `fail` sends the issue back from testing once, for a second step of the same Claude Code implementer, live in its relaunched pane, which is the step the run's reading of its own step records judges.
The checks:

- `claude-implementer-registers`: the implementer's claim registers its Claude Code transcript, `<state>/claude/<claim token>/projects/<cwd>/<session id>.jsonl`, as its session file and the session id as its session;
  its `claude` runs as a child of the run's `legion claude-bridge`, started with `--session-id <that id>`.
  The parent counts as the bridge only when its executable (`/proc/<pid>/exe`) is the run's `legion` and its arguments, read whole from the NUL-delimited `/proc/<pid>/cmdline` in the shell, are `claude-bridge`, `--` and the run's `claude`, in that order, after the executable's name:
  no other word of the command line counts, the pane's system prompt (past 64 KB, with newlines) included, and no pipe can end early on it.
  A failure prints the claude's ancestry.

- `stop-hook-reminds-the-open-phase`: told to answer in one line of prose and call nothing, the implementer ends a turn with `implementing` still open, so the pane's `legion` MCP server answers Claude Code's `Stop` hook with `{"decision":"block","reason":…}` (`legion_phase_hook`, the hook entries of `packages/claude-envoy/legion/hooks/hooks.json`, the endpoint `packages/claude-envoy/src/legion-phase-hook.ts`).
  The transcript holds that reason as one `Stop
  hook feedback` user turn carrying the reminder's own wording
  — "This reminder repeats at the end of every turn", a sentence of `owedReminder` in `packages/pi-shared/src/phase-stall.ts`, the only reminder text, so a later rewording of the rest of it does not break the proof silently
  — and an assistant turn follows that feedback, so the block carried the turn on in the same session rather than ending it.
  The run moves no `LEGION_STALL_*` number:
  this first reminder of a run is the hook's own answer as the turn settles, not a timer's, and the instruction before it resets the run of reminders, so no wait here rides on those four delays.

- `claude-implementer-handoff`: told through Dispatch to make the spec's one-file change, push it, write its handoff with `dispatch handoff-write`, open a pull request from the issue branch and call the `legion` tool's `handoff_complete`, it does:
  the daemon records the completion's Dispatch handoff record, which Dispatch holds as the issue's `implement` handoff written by the implementer's claim session (its Claude Code session, `assert_handoff_record`), and its commit, which the implement App authored and committed, which is on `sjawhar/legion-smoke` and which changes nothing under `.legion/`, and the transcript holds the `mcp__legion__legion` call with a result that is not an error.
  Exactly one pull request is open on `legion/<issue>` at the completion, and the teardown closes it.
  The daemon refuses a completion of implementing with none open, unless GitHub cannot be read or a merged one is recorded (`HANDOFF_NO_PULL_REQUEST`).

- `claude-background-tasks`: the implementer's Claude Code carries no `CLAUDE_CODE_DISABLE_BACKGROUND_TASKS` and keeps `CLAUDE_CODE_DISABLE_CRON=1`, read once from `/proc/<pid>/environ` (the runtime never sets the first,
  so an operator who wants background tasks off sets it itself).
  Told to start a background `Bash` job (`run_in_background`) and a background `Task` subagent, each sleeping 90 s behind a marker of the run's own, and to end its turn at once, it does:
  the two calls are read from the transcript's tool calls rather than from its prose, the claim goes idle with the job's file still unwritten, and the daemon then has the claim working on no delivery of its own
  — the turn Claude Code starts when a background result lands, which the bridge reports as `agent_start`…`agent_end`.
  Each result is read in the turn it starts:
  the reply naming it is written past the offset the first turn ended at, so neither line can be that turn's own prose, and the bash job's file carries its marker.
  The implementer's phase is complete by here, so these turns are its own and no `Stop` hook reminder rides on them.

- `kill-resumes-the-same-claude-session`:
  its pane killed, the claim relaunches one generation on, registers the same session id and transcript path, runs `claude --resume <that id>`, and the transcript's bytes from before the kill are unchanged.
  The resumed session, asked to quote the marker its earlier instruction carried, quotes it, so the earlier turns are in its context and not only on disk.

- `claude-implementer-second-step`: the run sends the issue back from testing once, for a second implementer step, which `step-models-c-real` judges.
  The check first waits for the Oh My Pi tester the daemon started at the implementer's handoff to register, and reads the one file the pull request changes.
  Told through Dispatch to fail the change, the tester records its test handoff with the verdict `fail`, naming one correction the spec permits (a line of the run's own appended to the end of that file), and calls `handoff_complete` with that verdict and no `return_to`, changing no file itself.
  The issue returns to implementing at review round 0, since a tester's fail is no review round, the daemon records the tester's verdict `fail`, and Dispatch holds the tester's record ([`assert_handoff_record`](#libworkflowsh)).
  The new step starts with the Claude Code implementer live, so the daemon reads its calls at that start:
  the check waits up to 120 s for the daemon log's `workflow: a step used a read of its agent's calls` line with `side` `start`, `kind` `step` and the implementer's claim token, and a run whose start read never comes fails here by name rather than at the reading.
  Once the step's task has reached the implementer's session and the turn that answers it has ended, with the claim idle and holding no task, the implementer is told to make that correction, commit it on the issue branch, push it to the same pull request, write its handoff with `dispatch handoff-write` and call `handoff_complete` again.
  It then ends its turn with a closing reply of about 800 words: the comparator refuses a step with a response ending within 2 s of either read, past the one that holds the completion call, and in an issue pod a one-line closing reply ended 1.310 s after the end read and one of about 200 words 1.989 s after it.
  The issue returns to testing at review round 0 on the completion's new Dispatch record and a new commit, which the implement App authored and committed, which is the tip of `legion/<issue>` on `sjawhar/legion-smoke`, and whose copy of the file ends with the correction's line.

- `every-launch-endpoint-checked`: every pane the daemon launched, Oh My Pi or Claude Code, was checked by the watcher before it registered.
  The watcher reads an agent's environment once, NUL-delimited;
  an environment it cannot read is not checked, never clean, and is recorded with why in the evidence's `pane-endpoints-unchecked.txt`, which this check's failure names.

- `step-models-c-real`: before the teardown the run reads its own Claude Code step's record, as an operator reads one with [`step-models-check.sh`](#step-models-checksh).
  The step it judges is the implementer's second, from `claude-implementer-second-step`: the comparator takes a step only on one read of its agent's calls at its start and one at its end, the daemon reads at a step's start only an agent whose launch is live then (`keepStartTotals`, `packages/daemon/internal/workflow/step_models.go`), and the implementer's first step started before its claim launched.
  It writes the agents file `step-models/agents.json` in the evidence directory from `legion claims list`: each claim with a session file, by claim token, with its transcript copied beside the file and named by that copy, its harness `claude` for the implementer and `omp` for every other role, and its `setModel` read from the run's own settings, never from a record.
  The Claude Code claim's is `anthropic/` and the `model` of its claim directory's `settings.json`, and an Oh My Pi claim's is the `modelRoles` default of the run's Oh My Pi profile's `config.yml`; a copy of each settings file is kept beside the agents file.
  It then runs `step-models-check.sh --issue <issue> --daemon-log <evidence>/logs/daemon.log --agents <that file>` against the run's own Dispatch, as the daemon's Go live proofs run it: a `dispatch` first on its `PATH` runs this checkout's CLI under `bun`, `DISPATCH_URL` is the scratch Dispatch and `DISPATCH_TOKEN_FILE` the run's agent token, and nothing else of the caller's environment reaches it but `PATH` and the run's mark, so no Dispatch, token or session of an operator's shell is read.
  The first output must hold the comparator's line `PASS: c-real: harness claude: …`, and the same reading with `--lower-one`, its negative control, its line `FAIL: c-real: harness claude: …`: that reading's `c-real: FAIL`, its last line but one, is the verdict over every harness, which an Oh My Pi step's fault alone would make.
  Both outputs are in the run's notes and in the evidence's `step-models-check.txt` and `step-models-check-lower-one.txt`.
  The first reading's own `c-real` verdict covers every harness of the agents file: it is noted whatever it is and fails nothing, since this run exists for `c-real`'s Claude Code half.

Inputs.
The App inputs ([`lib/github-apps.sh`](#libgithub-appssh)) name the role Apps and pick the route to GitHub:
`LEGION_E2E_REVIEW_APP_KEY_COMMAND`, shell text that prints the review App's PEM private key on stdout, takes the key route where it is given, set even to an empty value, which that route refuses by name, and the proxy route where it is unset (below).
`LEGION_E2E_IMPLEMENT_APP_ID` is optional on either route, and `LEGION_E2E_IMPLEMENT_APP_SECRET` and `LEGION_E2E_REVIEW_APP_ID` are optional on the key route; a run here sets none of them and takes this deployment's own.
The proxy route reads neither of those two, so it refuses a run that sets either, or the retired `LEGION_E2E_REVIEW_APP_SECRET`, by name and without printing the value.
`LEGION_E2E_MODEL_ROUTE` (required) picks the Oh My Pi agents' route, every pane on the run's Oh My Pi profile — the architect's, the planner's and, once the implementer's completion moves the issue to testing, the tester's:

- `gateway`: the Hawk model gateway, with `LEGION_E2E_MODEL_GATEWAY_URL` (required in this mode) and `hawk-token` on `PATH` ([`lib/install-model-gateway.sh`](#libinstall-model-gatewaysh)).

- `key-file`: `LEGION_E2E_ANTHROPIC_KEY_FILE` (required in this mode unless `LEGION_E2E_CLAUDE_KEY_FILE` names the file), a 0600 file holding a plaintext key for the model endpoint, for a devbox with no Hawk gateway at all ([`lib/install-key-file-model-route.sh`](#libinstall-key-file-model-routesh)).
  `hawk-token` is not required here.

`prerequisites` refuses any other value, naming it, before it writes anything.

`LEGION_E2E_CLAUDE_KEY_FILE` names a file holding the key the Claude Code implementer reaches its model with.
It is required under `gateway`; under `key-file`, left unset, it falls back to `LEGION_E2E_ANTHROPIC_KEY_FILE`, so one key file serves both halves of the run, and naming both puts the Claude Code pane on `LEGION_E2E_CLAUDE_KEY_FILE` and the Oh My Pi agents on `LEGION_E2E_ANTHROPIC_KEY_FILE`, with both paths in the run's notes.
`LEGION_E2E_MODEL_BASE_URL` (optional; an `http://` or `https://` URL with no credentials, refused by name otherwise) is the endpoint those keys are for, Anthropic's own when unset:
an Anthropic-compatible model gateway (a LiteLLM proxy, say) whose gateway key the key file holds, so the run needs no Anthropic key.
The Claude Code pane calls it under either route, as `ANTHROPIC_BASE_URL` in the run's `legion.yaml` (`runtime.tmux.pane_env`, a plain value every pane carries;
an Oh My Pi pane calls its own profile's `baseUrl`, which outranks it), and under `key-file` the Oh My Pi agents' profile names it as the `anthropic` provider's `baseUrl` (`--base-url`).
`prerequisites` refuses a run with neither key file, naming the variables, before it writes anything, and refuses a key the endpoint's `GET /v1/models` does not accept (the key goes by a 0600 header file, never an argv).
With `LEGION_E2E_MODEL_BASE_URL` named it holds that endpoint to more ([`lib/model-endpoint.sh`](#libmodel-endpointsh)):
`GET /v1/models` with no key must not answer 200, or the endpoint checks no key;
the alias its `GET /key/info` names for the key is noted (or that it names none); and the agents' key file, when it is another file, is held to the same.
The run copies the pane's key once into its work directory, 0600, and writes the implementer's claim directory (`<state>/claude/<claim token>`, which the daemon creates only when missing) before the claim exists:
a `settings.json` whose `apiKeyHelper` is a command that prints that copy, and whose `model` is `claude-sonnet-5`.
So no pane's environment carries `ANTHROPIC_API_KEY`, `ANTHROPIC_AUTH_TOKEN`, `ANTHROPIC_OAUTH_TOKEN`, `ANTHROPIC_FOUNDRY_API_KEY` or `CLAUDE_CODE_OAUTH_TOKEN`, which the watcher checks for every agent process, and the key is in no argv and no transcript.
`CLAUDE_E2E_EVIDENCE_DIR` names the evidence directory; by default it is a fresh one under `/tmp`.
`LEGION_E2E_PROOF_HUMAN_SECRET` (optional, no default) gives the run its proof human where the caller's `gh` is not it, as in a Legion issue pod (the proof human, below).

The rig is scratch Postgres, NATS, Envoy listener and native Dispatch from [`lib/rig.sh`](#librigsh), the workflow's vocabulary from [`lib/workflow.sh`](#libworkflowsh), the transcript checks from [`lib/claude-transcript.sh`](#libclaude-transcriptsh) over the transcript's file on the devbox, `admission_cap: 1`, and the design gate off, so the architect's gate registration starts planning with no approval.
Postgres and NATS are docker containers where `docker` is on `PATH`.
Where it is not, as in a Legion issue pod, Postgres is a private cluster of the host's `legion-testpg` (with `psql`, which creates its `dispatch` database and reads the daemon's database there, where with `docker` the run reads it with `docker exec … psql`), its data directory in the run's work directory (`LEGION_TESTPG_DIR`) and its log the evidence's `logs/postgres.log`, on a loopback port the kernel picked for user `legion_e2ecc` with no password;
and NATS is `go run github.com/nats-io/nats-server/v2@<version>`, the version `go list -m` reads from `packages/envoy/go.mod`, waited for up to 300 s, since `go run` builds it first.
`prerequisites` refuses a host with neither `docker` nor `legion-testpg`, naming both.
Both DSNs the run writes (`legion.yaml`'s `postgres_dsn` and Dispatch's `DATABASE_URL`) name whichever server started, and the run's notes say which it was.
The daemon is started with the real `gh`, `jj`, `tmux` and `bun` first on its `PATH`, which every pane inherits ([`real_bin_path`](#librigsh):
the run's own `HOME` hides mise's global config from the box's shims, where a pane's `jj` shim hands the call back to itself, exit 127): each is the one `mise which` names, and where mise pins none, as in a Legion issue pod, the first on `PATH` that is the program itself, past the pod's wrapper scripts, so each must be pinned in mise or have its real binary on `PATH`.
Every Oh My Pi pane runs the build `.omp-pin` names (`omp_invocation: mise x <pin> -- omp`), which the run first installs with `mise install` when mise has none, unless `LEGION_OMP_PATH` is set, as a Legion issue pod sets it to its own Oh My Pi:
that binary outranks the invocation, so the run installs nothing, both plugin installs run that binary too ([`lib/install-plugin-profile.sh`](#libinstall-plugin-profilesh) `--omp-path`), and its notes name `LEGION_OMP_PATH` and the first line of its `--version`.
`LEGION_CLAUDE_PATH` is set to the `claude` on the operator's `PATH`, `LEGION_BUN_PATH` to that real `bun`, and `LEGION_CLAUDE_PLUGIN_DIR` to the run's own copy of the claude-envoy plugin, which it builds from this checkout into its work directory (`packages/claude-envoy/scripts/build.ts --out`), with `dist/envoy-channel.js` and `legion/` fresh.
That build refuses any Bun but the release the repository's `.bun-version` pins, so the `bun` first on the run's `PATH` must be that release:
`prerequisites` compares `bun --version` with the pin and refuses another by name.
On a devbox whose version manager defaults to another release, put the pinned release's own `bin` directory first on `PATH` for the run.
With no `claude` on `PATH` (and `npm` there instead), `prerequisites`, once the proof human and the smoke repository have passed it, installs the Claude Code `/opt/legion/claude-code` pins as an issue pod's own Claude launch does (`claudeCodeBlock`, `packages/daemon/internal/runtime/sandbox/plugins.go`):
it copies that directory's `package.json` and `package-lock.json` into `$work/claude-code`, runs `npm ci --ignore-scripts --omit=dev` there with a cache in the work directory, which it deletes once `npm ci` has succeeded, and its output in the evidence's `logs/claude-code-install.log`, refuses a binary whose `--version` does not name the release `package.json` pins, naming both, and runs the platform package's own `claude` (`linux-x64` on x86_64, `linux-arm64` on aarch64), which `LEGION_CLAUDE_PATH` then names.
Legion's role Apps reach GitHub by one of two routes (`read_role_apps`, `write_role_apps`).
On the key route, where `LEGION_E2E_REVIEW_APP_KEY_COMMAND` is given:
the daemon runs the implement App's `token_command`, `agent-secrets <implement App secret> … -- …` (`agent-secrets`, which `prerequisites` requires on `PATH`;
the secret name `LEGION_E2E_IMPLEMENT_APP_SECRET` gives), so that App's installation tokens come from the secrets broker's github-app secret, while the review App's key is resolved before the daemon starts:
`prerequisites` runs `LEGION_E2E_REVIEW_APP_KEY_COMMAND` once, here on the driver, in the operator's own environment, into `$work/app-key/review/key.pem` (0600, in a directory of mode 0700 that cleanup removes on every exit), and the daemon reads it through that App's `private_key_command`, a `cat` of that file, and mints and renews that App's tokens from the key itself.
The proxy route, where no key command is given, is a Legion issue pod's, whose secrets broker serves no review App:
both roles act as the implement App `legion-implementer`, and `legion.yaml`'s `github_apps` names that App's id for both roles with `one_app_for_both_roles: true`, the daemon's setting that takes one App for both roles.
Every GitHub call the run makes with a role's credential goes through the secrets broker's airlock proxy, so no process of the run holds a GitHub token or an App key, only placeholders that the proxy alone replaces.
Each role's `token_command` ([`write_github_apps --proxy`](#libgithub-appssh)) runs a nested `agent-secrets GITHUB_WRITE` run, or `GITHUB_READ` for a read-only request, narrowed with `--target sjawhar/legion-smoke`, and prints a release for `sjawhar` whose token is that run's placeholder, or no installation for any other account.
The driver's proof of the App runs inside an `agent-secrets GITHUB_WRITE --target sjawhar/legion-smoke` run of its own, and the daemon starts inside one such run of six hours (`start_daemon`), whose proxy address, `NO_PROXY` and trust variables the daemon and every process it starts inherit, its panes' `gh` among them.
Right before `legion start`, inside that run, the run's certificate bundle is copied to `airlock-bundle.pem` in the work directory, and `legion.yaml`'s `runtime.tmux.pane_env` names that copy as `GIT_SSL_CAINFO`, in the one block that also holds `ANTHROPIC_BASE_URL` where a model base URL is named, so each pane's `git` trusts the proxy:
the daemon hands a pane no `GIT_SSL_CAINFO` of its own environment.
The listener and Dispatch run outside any proxy run.
On either route `prerequisites` proves each App from a token of its own ([`read_app_logins`](#libworkflowsh)) before the run's first write, and the run's notes name in one line each role's App, by its login and id, and its broker profile, and the proof human's App and profile (`note_github_route`).
The proof human is the devbox's ordinary `gh` acting as `sjawhar-agent[bot]` ([`require_proof_human`](#libworkflowsh)), so the run starts from the operator's own Oh My Pi session.
A Legion issue pod has no such session, and its `gh` acts as the pod's own role App, so there `LEGION_E2E_PROOF_HUMAN_SECRET` names a broker proxy profile of the proof human's App, in the form `agent-secrets <NAME> --target <owner>/<repo> -- <command>` takes:
`agent-secrets` puts a placeholder, never a token, in the variable `<NAME>` and points its command's `HTTPS_PROXY` and CA variables at the broker's proxy, which puts the App's token in place of the placeholder on the smoke repository's calls alone.
The run writes a `gh` of its own into a 0700 directory of its work directory, which runs the real `gh` (the first on `PATH` that is the program itself, past the pod's `/opt/legion/bin/gh`, a wrapper that refuses `GH_TOKEN`) under `agent-secrets <NAME> --target sjawhar/legion-smoke --ttl 2h`, with `GH_TOKEN` the placeholder and a 0700 `GH_CONFIG_DIR` of its own, and puts that directory first on the driver's `PATH`:
every `gh` call of the driver and its libraries, under `timeout` too, then acts as the proof human, which `require_proof_human` holds to `sjawhar-agent[bot]` as on a devbox.
The run's notes name the profile and the real `gh`.
The daemon, the listener and Dispatch are given the `PATH` from before, so none of them, and no pane, finds that `gh`: each keeps its own credentials.
A value that is not letters, digits and underscores, at most 64 and not beginning with a digit, is refused without being printed.
Run inside a Legion role's process (`LEGION_ROLE` set), as in an issue pod, the script first drops that role's own environment, which every process the run starts would otherwise inherit:
its Oh My Pi session and profile (`PI_*`, `OMP_*`, `OMPCODE`), among them the deployment's live session store, which holds every agent's conversation, and the role's own agent directory;
its GitHub routing (`GH_CONFIG_DIR`, `GH_TOKEN`, `GH_HOST`, and `GIT_CONFIG_COUNT` with its `GIT_CONFIG_KEY_<n>` and `GIT_CONFIG_VALUE_<n>`), whose credential helper hands out the role's own App tokens;
its production Envoy and Dispatch (`ENVOY_*`, `DISPATCH_*`);
and its Legion role (`LEGION_*`), all but the run's own `LEGION_E2E_*` inputs and `LEGION_OMP_PATH`.
Everything else stays, `HOME`, `PATH`, `TMPDIR` and the broker's own `AGENT_SECRETS_*` among it, and the run's notes name each variable it dropped, never a value.
With `LEGION_ROLE` unset, as in an operator's own session, it drops nothing.
The `EXIT` trap stops every process and container, `legion-testpg`'s cluster with `legion-testpg stop` and the `go run` of nats-server with its tree before the sweep of the run's processes, copies every Oh My Pi session and Claude Code transcript into the evidence directory's `transcripts/`, closes any pull request of the run's project, and deletes the issue's branch on the smoke repository.

## dispatch-live-stop.sh

This proof stops a running turn from Dispatch's live view.
It runs on Linux with Go, Bun, Git history, `jq`, `curl`, `psql`, `tar` and Python 3.
Set `LEGION_TEST_PG_DSN` to a loopback PostgreSQL server with pgvector in its template database.
The script creates and drops only its own database.
It builds the checkout and the comparison commits under `TMPDIR` and starts an Envoy listener, NATS and two Dispatch processes on loopback.
The no-responder page control starts a third Dispatch process only when its Stop-capable comparison SPA differs from the selected production SPA.
They share the database and bus, and every Dispatch process runs this head's backend.
Each Dispatch process serves a different dashboard.
The default Oh My Pi checks use only a local stand-in model.
It answers text, calls `sleep 60`, or streams for 60 seconds.
The opt-in `claude-*` checks forward real requests to the operator's model gateway.
The queue check witnesses a streaming reply for at least 30 seconds and confirms that the unique second Send remains in the host's steering queue just before Stop.
Oh My Pi can move a sleeping bash tool to the background and run the next Send before Stop.

Read `.commit` from production Dispatch's `/healthz` into `production_commit`.

```sh
LIVE_STOP_OLD_WEB_COMMIT="$production_commit" bash scripts/e2e/dispatch-live-stop.sh
```

- `LIVE_STOP_OLD_WEB_COMMIT` is required and must name that commit in local Git history.

- `LIVE_STOP_BASE_COMMIT` defaults to `73ef500901ef80b19ee88ad03fed922b9a44f586`, the pi-envoy commit before it handled Stop.
  The script packs that plugin for `base-plugin-negative-control`.
  This plugin comparison does not change the checkout's base and is separate from the queue-withdrawal control.
  For the focused checks below, the merged Stop base can be used without selecting that earlier plugin check.

- `LIVE_STOP_RELEASED_PI_ENVOY` defaults to `21.71.0`.
  The script prints the release tag and commit.
  An override needs its local Git tag.

- `LIVE_STOP_CHROMIUM` defaults to `/usr/local/bin/chromium`.
  `LEGION_TEST_OMP` defaults to `/opt/omp/bin/omp`.
  For the queue proof, set `LEGION_TEST_OMP` to `bin/omp` from the archive at `.omp-pin`, not the pod's older `omp.real`.
  The evidence records its absolute path and SHA-256.

- `LEGION_E2E_NATS_BIN` can name a local `nats-server`.
  If unset, the script builds v2.15.1 inside the run's directory.

- `LIVE_STOP_ONLY` takes comma-separated check names.
  The selected checks run in the order below.
  A check can prepare its own stopped turn or withdrawal when the earlier check did not run.

- `LIVE_STOP_BUILD_CACHE` can name a directory you created under `TMPDIR`.
  The script reuses Go and Bun build inputs there and leaves that directory for you to remove.

| Check | What it verifies |
| --- | --- |
| `stop-running-turn` | The browser click ends the active bash turn, with at most 2 seconds between the click and the saved abort, and the page says the turn stopped. |
| `next-message-same-session` | The same Oh My Pi process and session answer the next Send. |
| `queued-send-withdrawn` | Stop withdraws the queued Send and marks it Not run before a resend creates one new message. |
| `queue-withdrawal-negative-control` | Removing only host withdrawal makes the same positive queue assertions fail on a surviving body. |
| `no-responder-page` | A real Stop press after host exit reports `no_responder` without a late-stop warning. |
| `no-responder-page-negative-control` | The earlier Stop SPA fails the same no-warning assertion against this head's backend. |
| `base-plugin-negative-control` | The base plugin finishes its bash turn while the page offers no Stop and says the session does not report its turns. |
| `nothing-to-stop-when-idle` | Stop answers `nothing_to_stop` and changes no session entry. |
| `ended-turn-stops-nothing` | Stop names a past turn, and the current turn finishes on its own. |
| `press-as-turn-ends` | When the session ends its turn without publishing a frame, the stale Stop press reports that there was nothing to stop. |
| `cannot-stop-sessions` | Neither session shows Stop: one gives its reason, and the silent session shows that it is not answering. |
| `codex-session` | The rig reports whether Codex is installed and why it starts none; the live-view browser matrix covers the corresponding page states. |
| `who-may-stop` | Unauthenticated, shared bearer and malformed-session requests publish no interrupt, while a trusted-header person and a personal token with `person` scope each stop a turn. |
| `withdrawn-not-run` | Both people see the same two withdrawal marks, including after reload; HTTP omits `withdrawn_at` on the other session's attempt, the released CLI reads the body, and Send again stores one new message. |
| `released-pi-envoy-ignores-interrupt` | Stop times out in five seconds, the turn finishes, and the released plugin answers a later replay. |
| `old-page-ignores-turn-frame` | The older page receives a withdrawal event and shows its normal update banner, with the same conversation and without Stop or withdrawal marks. |
| `stop-log-line` | Every admitted Stop is logged once, with caller, plugin, outcome, elapsed-time and withdrawal-field checks. |

- `queued-send-withdrawn` witnesses a stream for at least 30 seconds.
  The host queue and submission log identify the unique Send and its tag.
  Stop returns exactly that Dispatch id, removes its queued body, and records one private withdrawal entry without a user message.
  The next unrelated model request excludes the body.
  No model request contains the private entry.
  The page shows Not run and Send again.

  One resend creates one new id, tagged user message and model request.

- `queue-withdrawal-negative-control` runs the same positive assertions with a separately packed head plugin.
  Its only source change removes the host withdrawal invocation and leaves normal abort intact.
  Evidence must show the surviving body in a queue, transcript user message or model request before the specific assertion failure is accepted.

- `no-responder-page` starts a separate host that runs a turn and shows Stop.
  After SIGKILL and an awaited exit, a real press gets 409 `AGENT_NO_ANSWER` with cause `no_responder`.
  The passive NATS control observer is absent for that press.
  The matching route log names `no_responder`.
  The page shows no late-stop warning and says:

  > The stop reached no session.
  > Nothing stopped.

- `no-responder-page-negative-control` repeats the same press and positive no-warning assertion against this head's backend.
  The real Stop SPA is at commit `10b9e59372efb2f0f9a84ff3870aaa2b1c8aa346`.
  Only the assertion failure on an actual “The turn may still stop” warning is accepted.
  This is not the production-SPA comparison.

- `stop-log-line` checks that every admitted Stop is logged once, with caller, plugin, outcome, elapsed-time and withdrawal-field checks.
  Bus counts exclude only the recorded no-responder presses made while the passive observer was absent.
  Those presses still require their actual HTTP answers and route logs.
  Observed presses retain their bus order checks.

Run the two positive checks and their deliberate faults together to reuse builds:

```sh
LEGION_TEST_OMP="$archive_omp" \
LEGION_E2E_NATS_BIN="$nats_server" \
LIVE_STOP_BASE_COMMIT=10b9e59372efb2f0f9a84ff3870aaa2b1c8aa346 \
LIVE_STOP_OLD_WEB_COMMIT="$production_commit" \
LIVE_STOP_ONLY=queued-send-withdrawn,queue-withdrawal-negative-control,no-responder-page,no-responder-page-negative-control,stop-log-line \
bash scripts/e2e/dispatch-live-stop.sh
```

Here `archive_omp` names the verified pinned archive executable, `nats_server` an existing local NATS executable, and `production_commit` the actual production `/healthz` commit.
Keep `LEGION_TEST_PG_DSN`, `TMPDIR` and any Chromium/cache overrides set as above.
To run either control alone with those inputs exported:

```sh
LIVE_STOP_ONLY=queue-withdrawal-negative-control bash scripts/e2e/dispatch-live-stop.sh
LIVE_STOP_ONLY=no-responder-page-negative-control bash scripts/e2e/dispatch-live-stop.sh
```

A control succeeds only after catching its intended positive assertion failure.
Its transcript prints `EXPECTED FAILURE: queued input survived Stop in …` or `EXPECTED FAILURE: no_responder page warned: The turn may still stop`.
A missing submission log, wrong HTTP reply, setup failure or transport failure still fails the rig.
The ordinary packed plugin is never changed.
The queue control changes only the archived head source while packing and restores that source on exit.
The patch and both bundle digests are saved.
The no-responder control uses the Stop page before it read the no-answer cause, at `10b9e59372efb2f0f9a84ff3870aaa2b1c8aa346`.
It reuses `oldDispatchUrl` only when `LIVE_STOP_OLD_WEB_COMMIT` is exactly that page commit.
Otherwise, it builds and serves that commit separately.
It never substitutes that commit for the production comparison.
Select `old-page-ignores-turn-frame` to run the existing comparison against the production SPA: it still checks the older page's lack of Stop and withdrawal marks, receipt of the new frames/event and normal update banner.

Every build function supplies defaults of `NODE_OPTIONS=--max-old-space-size=2048`, `GOGC=40` and `GOMEMLIMIT=1GiB`.
The allowlist preserves caller values, including an explicitly empty value, instead of replacing them.
Callers who override a default must supply their own suitable bound.

Native Bun dependency installs, contracts builds and plugin packing additionally run with soft and hard Linux `RLIMIT_AS` at most `3221225472` bytes (3 GiB), retaining either inherited limit when stricter.
The subprocess-local `ulimit -v` uses `3145728` KiB and fails the build if it cannot set the bound.
The native contracts bundle has completed under this 3 GiB address-space limit.
Bun's native bundler does not obey `NODE_OPTIONS`.

The browser build receives the separate Node/V8 old-space heap bound, not an added address-space limit that could prevent V8 from reserving virtual memory.
`GOMEMLIMIT` is Go's soft runtime memory target and `GOGC` its collection setting, not hard native-memory limits.
None of these is a process-tree RSS or cgroup ceiling.
Each build log records the effective environment, and each bounded native command records `/proc/self/limits`.

The script prints the evidence directory under `TMPDIR` and preserves it through teardown.
It contains:

- `transcript.log`, context traces (`alice-trace.zip` and `no-responder-control-trace.zip` when selected), and screenshots under `checks/`.

- `model-requests.jsonl`: every complete parsed model POST, with its request id and receipt time, appended before any model answer.
  It is independent of the RPC log, which can truncate long lines.

- `checks/queue-*.json` and `checks/queue-control-*.json`: real Send and Send again POSTs/replies, full RPC states and transcript/request snapshots while queued, just before Stop, after Stop, before resend and after resend, as far as that arm runs.
  The before-resend snapshot includes the unrelated next turn's actual model request.
  The `*-running.jsonl` samples preserve the 30-second stream witness, and `*-submitted.log` and `*-host.log` preserve the host's tag submission witness.

- `checks/<selector>-stop-<turn-id>.json`: complete Stop POST and HTTP answer, including status, cause and withdrawn ids.
  `checks/no-responder*-page.json`, `*-stop.log` and `*-outcome.png` bind the killed process's awaited exit, real press, page text and matching route log to the session and turn.

- `checks/*-expected-failure.json`, `queue-control.patch` and `queue-control-bundles.sha256`: the deliberately wrong source change, the distinct packed bundles and the precise positive assertion each control failed.

- `sessions/<host-label>.jsonl`, `logs/omp/`, RPC/stderr logs, all service/build logs, `omp.sha256`, and `stop-lines.log` when its selector runs.
  `unobserved-stop-presses.json` records the no-responder HTTP expectations separately from actual NATS deliveries in `interrupts.jsonl`.

The transcript retains the original two-second click-to-saved-abort result, unchanged session id/PID, withdrawn receipt ids and refused calls that published nothing when those checks run.

### Real Claude browser checks

Run only one kind of Claude session at a time.
List comma-separated checks of that kind in `LIVE_STOP_ONLY` to reuse one build and local stack.
The driver completes each check before it starts the next.
Run `claude-base-plugin-tmux` alone in `LIVE_STOP_ONLY`, because the driver stops at its first failing check and must not skip `claude-delayed-browser-stop`.
No Claude check starts an Oh My Pi session, but the existing setup still requires its pinned executable.
Each run records that executable's absolute path and SHA-256.
All existing Oh My Pi check names and assertions remain unchanged.
The default selection does not run Claude checks.

The launcher builds `legion claude-bridge` and claude-envoy from the archived head.
It runs the exact Claude Code version in `packages/daemon/docker/claude-code/package.json` through `bunx`.
Claude uses the shared local listener, NATS, Dispatch database and head dashboard in real Chromium.
Each Claude launch has its own HOME, project, config and short private runtime directory under `TMPDIR`.
The private tmux pane starts interactive Bash without profile or rc files.
The harness types `claude` at that shell during startup.
A private `claude` command execs the pinned `bunx` invocation, which starts native Claude as the shell's foreground job.
Claude starts the selected plugin's channel server through its explicit MCP configuration.
The tmux client uses the same `PATH`, including the private command directory.
Other launch values reach the pane through tmux's `new-session -e` options.
Tmux supplies `TMUX` and `TMUX_PANE`.
The CLI uses `--setting-sources project,local`, as the `/clear` smoke launcher does, to exclude unrelated user settings and plugin installs.
After the initial command, only startup and trust dialogs receive test input.
After Stop, the product must recover from the next Dispatch Send without test input to the terminal.

Set these inputs beside the existing database, production-dashboard and Oh My Pi inputs:

- `LIVE_STOP_ONLY`: Comma-separated check names from the list below.
  Run one session kind at a time.

- `LIVE_STOP_CLAUDE_GATEWAY`: The real Anthropic-compatible gateway URL.
  Defaults to the caller's `ANTHROPIC_BASE_URL`.

- `LIVE_STOP_CLAUDE_KEY_FILE`: Mounted model key file.
  Defaults to `/var/run/model-gateway-key/key`.
  Never put key bytes in an argument.

- `LIVE_STOP_CLAUDE_MODEL`: Defaults to `claude-haiku-4-5`.

- `LIVE_STOP_CLAUDE_TMUX`: Absolute path to tmux 3.5a built with `lib/build-tmux.sh`.
  If omitted for a tmux check, the launcher builds it under the run directory.

- `LIVE_STOP_CLAUDE_KIND`: `bridge` or `tmux` for `claude-delayed-browser-stop`.
  Defaults to `bridge`.

The launcher selects the newest stable remote `claude-envoy-vX.Y.Z` tag during setup.
It downloads that release's published `sjawhar-claude-envoy-X.Y.Z.tgz` asset, not a source archive.
`claude-release.txt` records the exact tag, source commit and download URL.
`claude-released-package.sha256` records the SHA-256 of the downloaded archive.
The launcher extracts the package into `claude-plugin-released` without an install or rebuild.
It requires the package manifest to declare `@sjawhar/claude-envoy` and the selected version.

The base bridge and base plugin always come from `5b588242a2ecb93bbdec78643e035dfe5dfa0dc0`, not `main`.
`LIVE_STOP_BASE_COMMIT` still controls only the existing Oh My Pi comparison.

```sh
LIVE_STOP_ONLY=claude-bridge-live \
LIVE_STOP_OLD_WEB_COMMIT="$production_commit" \
LIVE_STOP_CLAUDE_GATEWAY="$ANTHROPIC_BASE_URL" \
LIVE_STOP_CLAUDE_KEY_FILE=/var/run/model-gateway-key/key \
  bash scripts/e2e/dispatch-live-stop.sh

LIVE_STOP_ONLY=claude-tmux-live \
LIVE_STOP_CLAUDE_TMUX="$private_tmux_prefix/bin/tmux" \
LIVE_STOP_OLD_WEB_COMMIT="$production_commit" \
  bash scripts/e2e/dispatch-live-stop.sh

LIVE_STOP_ONLY=claude-tmux-note-control \
LIVE_STOP_CLAUDE_TMUX="$private_tmux_prefix/bin/tmux" \
LIVE_STOP_OLD_WEB_COMMIT="$production_commit" \
  bash scripts/e2e/dispatch-live-stop.sh

LIVE_STOP_ONLY=claude-base-plugin-tmux \
LIVE_STOP_CLAUDE_TMUX="$private_tmux_prefix/bin/tmux" \
LIVE_STOP_OLD_WEB_COMMIT="$production_commit" \
  bash scripts/e2e/dispatch-live-stop.sh

LIVE_STOP_ONLY=claude-delayed-browser-stop LIVE_STOP_CLAUDE_KIND=tmux \
LIVE_STOP_CLAUDE_TMUX="$private_tmux_prefix/bin/tmux" \
LIVE_STOP_OLD_WEB_COMMIT="$production_commit" \
  bash scripts/e2e/dispatch-live-stop.sh
```

Keep the gateway input available for every invocation.
Use each other check name in the same `LIVE_STOP_ONLY` form.

- `claude-bridge-live`: Head bridge and head plugin.
  Browser Send starts an intended 35-second foreground tool.
  Stop withdraws the next Send, ends aborted within two seconds, marks it Not run and permits a reply from the same native process/session.
  Also checks early Stop, a stale turn ID, and two queued messages behind a running first message.

- `claude-tmux-live`: The same lifecycle in interactive tmux, three fresh positive runs.
  The next literal multiline Dispatch Send has a native UUID, mod-stamped Dispatch ID and matching delivery acknowledgement.
  Its first conversation model request after Stop must contain the withdrawal note.

- `claude-tmux-command-after-stop`: A separate interactive tmux session.
  Chromium stops a real foreground turn, then sends `/context`.
  The native transcript must contain its real echo, stdout and Markdown context report.
  The reply must equal that native context report, not the printed-nothing fallback.
  The same native process/session must remain, and the live page, reload and replay must show the command once without its native echo.

- `claude-tmux-note-control`: Three fresh runs with only the note append removed from an archived scratch copy.
  Saves the exact mutation diff, withdrawn token, marker-file outcome and native tool-call outcome.
  It requires the first conversation request after Stop to lack the note.
  It records, rather than hides or presupposes, whether the model acted on the withdrawn request.

- `claude-no-bridge-cannot-stop`: Real noninteractive Claude with no bridge or tmux.
  While its native turn runs, the page shows its reason without Stop.
  The route answers `cannot_stop` with that same reason.

- `claude-base-bridge-cannot-stop`: Head plugin behind the actual pre-change bridge, with matching page and route refusal.
  While its native turn runs, the page shows its reason without Stop.

- `claude-base-plugin-bridge`: Actual pre-change plugin behind the head bridge takes a Send that asks for a long plain answer.
  This is the bridge negative control for `c-claude-live`.

- `claude-base-plugin-tmux`: Actual pre-change plugin in interactive tmux takes a Send that asks for a long plain answer.
  This is the tmux negative control for `c-claude-live`.

- `claude-released-plugin`: The published package for the newest stable remote release, selected during setup, behind the head bridge.
  While its native turn runs, the page shows no Stop and says the session does not report its turns.
  The released handler's interrupt-ignored test remains a separate `c-bridge-sign` prerequisite.

- `claude-delayed-browser-stop`: A one-shot barrier holds a genuine completed gateway answer containing this Send's unique token.
  Chromium presses Stop while its native turn still runs.
  A persistent `page.route` interceptor holds that original request, then releases the unchanged answer bytes.
  After the native answer and normal turn end, the interceptor continues that same request.
  It must finish with `nothing_to_stop`, and the page must agree.
  The proof rejects retries and checks request-object identity, unchanged native transcript/mod conversation and unchanged process/session identity.
  Run once per kind.

The command-after-stop check does not run inside `claude-tmux-live`.
It leaves that check's first literal Send and withdrawal-note experiment unchanged.

Each recovery Send requests a fresh reply token, without restricting other actions or tools.
The proof matches the exact native user row to a later final assistant row containing that token.
The assistant row must precede a normal completion of its own native turn.
The live page must show the token in a visible assistant answer that is no longer running.
The native PID, process start time and session ID must still match the launch.
The delayed-Stop check uses the same native-answer and page-token proof.

All compatibility comparisons send a long plain-answer request, wait for the page's reason without Stop, and confirm the native turn still runs.
They match the plain Send in the mod's events and record the reply and stop reason when the turn ends.
Any stop reason is allowed except `aborted`, which fails because no Stop was pressed.
A missing assistant reply is recorded as `null`, distinct from an empty answer.
They require neither a tool call nor a reply token: Haiku refused script Sends in runs of these cases.
A transcript row can arrive after the mod reports `turn-complete`, so a single read at that moment can miss the reply.

Ordinary Sends do not create stored Dispatch replies.
Only slash-command reply assertions wait for those records.

The withdrawal-note check matches the last user message's exact text string or text block to the native Send.
It must be the first conversation request after Stop, classified against text blocks from observed native user rows.
Auxiliary title requests wrap that input in other text and do not match.
Selection never depends on the withdrawal note, and a later request cannot replace a selected request whose note is missing.
Evidence keeps the Stop boundary, original request indices and skipped auxiliary requests beside the selected conversation request.

The delayed-Stop barrier uses the same exact native user-text match and excludes auxiliary title requests.
It buffers that Send's model responses and holds only a complete final answer containing its unique token.
Tool-call responses continue with their original bytes, so the real native operation can reach its final answer.
All unarmed requests keep the normal streaming pipe.
The barrier changes no model output, page timer or keyed-write timeout.
Remote generation finishes before the click, so it does not consume the held Stop request's 15-second attempt deadline.
Native completion and the exact unique-token check must still finish before that original request continues.
The live page must receive the ended frame and remove its Stop control before that request continues.
The interceptor remains active through the response and page checks.
It aborts extra requests and fails the proof on any retry or failed original request.
Failure cleanup releases the model bytes, aborts an unreleased Stop request and awaits the route callbacks without an unhandled rejection.

Acknowledgement capture accepts only actual reply subjects from observed relay deliveries.
It watches both relay-reply subjects and `_INBOX.*` subjects before delivery can complete.
It discards unrelated private-inbox messages before decoding or recording their payloads.
The Send check still requires `done` on its delivery's exact reply subject and a matching accepted receipt.

Each queued Stop keeps the real delivery, mod, model and session-frame taps active for five minutes after the click.
The next prompt does not independently prohibit the withdrawn marker, tool or unique reply token.
Positive runs refuse any created marker or later native tool call naming that marker path.
A reply that quotes the withdrawn token, including a refusal, is not an action.
The three-message cases also refuse either queued marker or a later native tool call naming its path.
Mutation runs report marker-file and native tool-call outcomes even when the model does not act on the withdrawn request.
A control with no observed violation is not evidence that the note made the difference.

Evidence includes the real Playwright trace and screenshots, native transcript, PID/executable/start time and session ID.
It also includes raw bridge streams, transparent mod HTTP bodies, session frames, relay deliveries and acknowledgements.
The existing launch record captures native, parent and group-leader executable paths, `argv0`, PIDs, process groups, OS sessions and terminal foreground groups.
Its tmux fields include the server PID, session/window/pane IDs, pane PID, current command, terminal, dead state and copy-mode state.
It also records the pane process's identity and groups.
Process evidence contains no environment values or command arguments other than `argv0`.
Per-launch `verdicts.jsonl` records browser timing, withdrawal IDs, stored receipts, exact literal input and first next conversation model request.
`model-requests.jsonl` contains real forwarded request bodies, never authentication headers.
The forwarding proxy alone reads the mounted real key.
Claude receives a local placeholder, and build, browser, Oh My Pi and service children receive no real model key.
Evidence remains outside the checkout.

The owner-approved memory workaround is separate from this extension.
Until the rig's memory allowlist fix merges, run from the approved scratch copy under `TMPDIR`.
Its only unrelated delta passes `NODE_OPTIONS`, `GOGC` and `GOMEMLIMIT`.
Record that scratch path and exact diff with each proof.
Do not change an existing assertion for that workaround.

Run the scoped static checks after editing:

```sh
bunx tsc --noEmit -p scripts/e2e/lib
bunx biome check --error-on-warnings --diagnostic-level=warn --max-diagnostics=none scripts/e2e/lib/dispatch-live-stop.ts scripts/e2e/lib/live-stop-claude.ts
shellcheck --norc --severity=error --format=gcc -- scripts/e2e/dispatch-live-stop.sh
```

If ShellCheck is absent, use the pinned ShellCheck 0.11.0 executable supplied by the proof environment.
Do not substitute a whole-library test suite for these real browser checks.

## dispatch-session-settings.sh

INFRA-195's local-stack proof.
Dispatch's live view shows a real Oh My Pi session's current model and thinking level and switches them from its header.
The stack is real: Oh My Pi with this checkout's Envoy plugin, an Envoy listener, NATS, Postgres, Dispatch built from the checkout, and its page driven in Chromium.
The rig never takes the page as its own oracle.
Each value the header shows is compared with what the session reports without the page:
RPC `get_state` (the model) and `get_available_models`, the `Thinking:` and `Available:` lines an `/effort` prompt prints (RPC `command_output`), the session file's `model_change`, `thinking_level_change`, `model-cooldown`, `entry_patch`, card and user-message entries, and Dispatch's stored messages, read with the person's header.

```bash
LEGION_TEST_PG_DSN='postgres://postgres@127.0.0.1:5433/postgres?sslmode=disable' \
  bash scripts/e2e/dispatch-session-settings.sh     # → "dispatch session settings e2e: PASS in <n>s", exit 0

# Through a model gateway: its key in the provider's key variable, its URL as the provider's base URL.
LEGION_TEST_PG_DSN=… ANTHROPIC_API_KEY=<gateway key> SESSION_SETTINGS_ANTHROPIC_BASE_URL=<gateway> \
  SESSION_SETTINGS_MODELS="anthropic/<id> anthropic/<id>" bash scripts/e2e/dispatch-session-settings.sh
```

The script does only the setup and the cleanup.
The driver, [`lib/dispatch-session-settings.ts`](lib/dispatch-session-settings.ts), owns every Oh My Pi process and one held-open page, signed in as `alice`, and runs the checks in order, each its own function.
The parts it drives are its siblings in `lib/`:
[`session-settings-omp.ts`](lib/session-settings-omp.ts) (Oh My Pi in `--mode rpc`), [`session-settings-services.ts`](lib/session-settings-services.ts) (Dispatch, the listener and the bus), [`session-settings-browser.ts`](lib/session-settings-browser.ts) (the held-open page), [`session-settings-session-file.ts`](lib/session-settings-session-file.ts) (the session file's entries) and [`session-settings-common.ts`](lib/session-settings-common.ts) (the rig's setup, the transcript and the waits).

The script uses the following setup:

- **It runs in an issue pod.**
  It needs no docker, tmux, mise or root.
  It uses `go`, `bun`, `jq`, `curl`, `psql`, `tar`, `python3` and `perl`.
  Each process the run stops leads a process group of its own: the script starts each service through [`lib/rig.sh`](#librigsh)'s `start_process`, and the driver starts each Oh My Pi through [`lib/own-group.ts`](#libown-groupts)'s `ownGroup`, which needs `perl`.
  The cleanup stops each process with `SIGSTOP` before it ends it ([`lib/process-tree.sh`](#libprocess-treesh)'s `stop_pid`), and one check stops the main Oh My Pi so too.
  gVisor hangs up an orphaned process group that holds a stopped member when another member exits, and the group of every command an issue pod's bash tool runs is orphaned, so a stop inside the caller's group would hang up the caller too.
  In a group of its own, each stop reaches nothing of the caller's.
  The cleanup also ignores `SIGHUP` before it stops anything, so a second signal does not cut it short.

- **Oh My Pi runs in `--mode rpc`, as a Legion pane runs it, not as the TUI in tmux.**
  The command is `omp --extension <pi-envoy> --mode rpc`, with the plugin packed by [`lib/pack-plugin.sh`](#libpack-pluginsh) and unpacked as the worker image unpacks `/opt/legion/pi-envoy`.
  The driver reads and writes the RPC protocol on the process's stdin and stdout.
  The profile is an isolated `PI_CODING_AGENT_DIR` under a `HOME` of the run's own.
  That `HOME` links `.omp/natives` to the caller's cache, as [`lib/omp-home.sh`](#libomp-homesh) does.
  The Oh My Pi is `LEGION_TEST_OMP`, not a mise tool spec.

- **The model turns use the caller's own provider keys, not the Hawk gateway.**
  The script takes `ANTHROPIC_API_KEY` and `OPENAI_API_KEY` out of its environment before it starts anything, so no build, install, service or log of the run inherits them, and gives them back to the driver alone, which takes them off its own environment at once and passes them to each Oh My Pi it starts and to no other process (Chromium included).
  It sets no key of its own, and prints only each key's length.
  A key is needed only for a model of its provider.
  `SESSION_SETTINGS_ANTHROPIC_BASE_URL` and `SESSION_SETTINGS_OPENAI_BASE_URL` are optional: each one set is the `baseUrl` the run's `models.yml` gives its provider (`anthropic`, `openai`), so that provider's models are reached through a model gateway, whose key goes in the provider's key variable.
  The script takes both out of its environment with the keys and prints neither: its note says only whether each is set, and the evidence's copy of `models.yml` names the input in place of its URL.

- **Postgres is a loopback server the caller names**, in `LEGION_TEST_PG_DSN`, as for [`child-adoption.sh`](#child-adoptionsh).
  The script creates a database of its own in it with `psql` and force-drops it with `psql` on any exit.
  It takes the DSN only when [`lib/loopback-dsn.py`](#libloopback-dsnpy) takes it, through [`lib/loopback-dsn.sh`](#libloopback-dsnsh)'s `run_database_url`, which it calls in `setup`, before it builds or starts anything.
  Dispatch's `DATABASE_URL` is the connection string `run_database_url` rebuilds from the keywords libpq reads of the DSN, with that database as its `dbname`, so no client of the run is handed the DSN's own text, and `setup` refuses a DSN the rebuild cannot carry.
  psql is libpq, and Dispatch reads that rebuilt string with pgx (`pgxpool.ParseConfig`), which reads the keyword/value form as libpq does: the pinned `github.com/jackc/pgx/v5 v5.11.0` carries a port of libpq's parser, and `lib/loopback-dsn.sh` says what a raise of that pin moves.
  In a pod, start one without root as `docs/solutions/testing/the-real-dispatch-stack-runs-inside-a-legion-pod-with-no-postgres-no-docker-and-no-root-INFRA-42.md` says.

- **NATS is a pinned `nats-server`**: `LEGION_E2E_NATS_BIN`, or v2.15.1, which the rig installs once with `go install`.
  In an issue pod it installs into `/legion/scratch/bin`, on the issue's volume, and otherwise into the run's own directory.
  The server starts with JetStream on a port the kernel picks, as `child-adoption.sh` starts it.

- **No variable of the caller's shell named `DISPATCH_*`, `ENVOY_*`, `NATS_*`, `OMP*`, `PI_*`, `PGHOSTADDR`, `PGSERVICE` or `PGSERVICEFILE` reaches any process of the run.**
  A Legion pane's own Dispatch, Envoy and profile stay out of it, and the three `PG` variables stay out of every psql and every client the run starts.

**The listener names Dispatch's principal, and Dispatch presents its identity there** ([`lib/dispatch-identity.sh`](lib/dispatch-identity.sh)), as a deployment gives it one.
The listener's send route takes the source `dispatch` from that principal alone, so `forged-switch-changes-nothing` sends its forged frame with the listener token, requires the refusal (403 whose `expected` is `["source"]`), and puts the same frame on the session's agent subject with a bare NATS client instead.

**The model list `picker-refusal` picks from is injected, not reported by the session.**
The check makes the session refuse a model because it has no key for that model's provider.
Under the run's keys, the session lists no such model, so its header cannot offer one.
A bare NATS client publishes a `settings` frame on `agentstream.<session>.frames`.
The frame's `seq` is above the session's own, and it lists the session's own models plus `google/gemini-2.5-flash`, a catalog model of a provider the run has no key for.
The person picks that model.
The refusal comes from the real session, and the page shows it.
The check then reloads the page, so that the session's next replay puts its real frame back.
Any process that can reach NATS can publish this frame.
That is the frames subject's existing exposure.

The default models are the cheapest reasoning models of each provider that the pinned host's `get_available_models` lists under a pod's keys:
`anthropic/claude-haiku-5-5` and `openai/gpt-5-nano`.
Their `/effort` lists differ, and the preflight refuses two models whose lists are the same.
`anthropic/claude-haiku-5-5` offers `off, auto, low, medium, high, xhigh, max`, and `openai/gpt-5-nano` offers `off, auto, minimal, low, medium, high`.
Before any check, the preflight runs a one-word prompt on each model, in a session with no plugin.

The rig serves the checkout's built `packages/dispatch/web/dist` live.
Do not run `bun run build:web` or `bun run e2e` in this checkout while a run is live.

Each item below names an input and its default, then what it means.

- `LEGION_TEST_PG_DSN` — required

  a loopback PostgreSQL with pgvector; the run makes and drops its own database there, and takes the DSN only when [`lib/loopback-dsn.py`](#libloopback-dsnpy) takes it

- `LEGION_E2E_NATS_BIN` — the pinned `nats-server` v2.15.1, installed as above

  another `nats-server`

- `LEGION_TEST_OMP` — the `omp` on `PATH`, else the worker image's `/opt/omp/bin/omp`

  the Oh My Pi to run.
  The rig refuses a host whose first replay has no `commands` frame, because that host cannot run typed input from Dispatch

- `SESSION_SETTINGS_MODELS` — `anthropic/claude-haiku-5-5 openai/gpt-5-nano`

  two `provider/id` models the caller's keys serve.
  The first is the profile's default model (every `modelRoles` entry) and the fallback target.
  Two Anthropic models run every check but `fallback`:
  Oh My Pi skips a same-provider fallback candidate after a turn with another Anthropic model's signed thinking, and only retries (dispatch://INFRA-309)

- `ANTHROPIC_API_KEY`, `OPENAI_API_KEY` — required for a model of that provider

  passed through to Oh My Pi only

- `SESSION_SETTINGS_ANTHROPIC_BASE_URL`, `SESSION_SETTINGS_OPENAI_BASE_URL` — unset

  each one set, the `baseUrl` the run's `models.yml` gives that provider, such as a model gateway's; an `http://` or `https://` URL of letters, digits and `:/._~-` alone ([`lib/model-endpoint.sh`](#libmodel-endpointsh)'s `model_base_url_refusal`), refused naming the input and never printed

- `SESSION_SETTINGS_CHROMIUM` — `/usr/bin/chromium`

  the Chromium Playwright launches (`executablePath`); a pod has no Playwright browser of its own

- `SESSION_SETTINGS_EVIDENCE_DIR` — a fresh directory under `TMPDIR`

  kept and printed: `transcript.log`; `checks/`, one screenshot per check;
  `logs/`, with the builds, the services, each Oh My Pi's stderr and RPC events (`omp-<label>.rpc.jsonl`), the Oh My Pi logs (`logs/omp/`) and the profile's `config.yml` and `models.yml` (each base URL's input named in place of its URL); and `sessions/`, each session file

The profile's `config.yml` sets `defaultThinkingLevel: low` and every `modelRoles` entry to the first model, so no side request (a title, a summary) goes to another model.
It also sets `retry.fallbackChains` (the key the fork's `session/retry-fallback-chains.ts` reads) from `rig-broken/broken-model` to the first model.
`models.yml` adds the provider `rig-broken`:
a literal key and one model, `broken-model`, whose `baseUrl` is a loopback port that a `python3` process of the run binds and never listens on.
Every connection to that port is refused.
With a base URL input set, `models.yml` also gives its provider that `baseUrl`, which overrides the provider's own endpoint for its catalog models.

Each check prints `== <name>`, what it observed, and `ok <name>`.
The first check that fails ends the run non-zero and names itself.
Check 2 of the plan is three checks here, so a passing run prints 19 `ok` lines.
On any exit, the script stops what it started by the pid it started:
the `nats-server`, the listener, Dispatch, the token issuer of Dispatch's identity, the port holder and every Oh My Pi in `$work/omp.pids`.
It stops an Oh My Pi only while that pid's command line still names the run's work directory.
It also drops the database and removes the work directory.

Each item below names a check, then what it holds.

- `header-before-any-turn`

  before any prompt, the header shows `get_state`'s model and the level on `/effort`'s `Thinking:` line.
  The model picker offers exactly what `get_available_models` lists, and the thinking picker offers `/effort`'s `Available:` list, in its order.
  No turn has run in the session file or on the page

- `terminal-set-model`

  RPC `set_model` to the second model, then back to the first.
  The same open page shows each within 20 s of the RPC answer, `get_state` agrees, and the session file gains no user message

- `terminal-set-thinking`

  RPC `set_thinking_level medium`.
  The page shows it within 20 s, `/effort` reports it, and no user message is added

- `terminal-typed-effort`

  an RPC `prompt` of `/effort high`, the host's own typed route.
  It prints `Thinking set to high.`, the page shows `high` within 20 s, and no user message is added

- `message-switch`

  the composer sends `/model <second>` as a Send.
  The header shows it within 20 s, and the session replies `Model set to <second>.`

- `picker-model`

  a pick of the first model.
  Dispatch stores `/model <first>` authored by `alice`, the thread shows it as hers, and the session's reply `Model set to <first>.` shows on the switch line and in the thread.
  `get_state` and the header agree, and the header shows the level `/effort` reports.
  A composer prompt then runs, and its turn's `model` is the first model in the session file and on the page's turn label

- `picker-auto-kept`

  a pick of `auto`, then a pick of the second model.
  `/effort` still reports `auto`, and the header shows `auto`

- `picker-level-after-model`

  a concrete level of the second model that the first model lacks (`minimal` by default), then a pick of the first model.
  The level the header shows, and the one `/effort` reports, equals what `/effort` reports in a twin session after a person's `/model <first>` Send.
  The twin is a second session of the same profile, brought to the same model and level through RPC

- `picker-effort`

  a pick of a concrete level (`medium`).
  `/effort` reports it, and the header shows it

- `picker-during-turn`

  while a prompt runs `sleep 45` in the bash tool, a pick of the second model.
  The session answers within 30 s, while `get_state` still says the turn is streaming.
  Oh My Pi chooses the route that serves a run once, at the run boundary, so every request of that run is on the first model, each request started after the answer included, and at least one request starts after the answer.
  The next composer prompt runs on the second model

- `picker-refusal`

  the injected list described above, then a pick of `google/gemini-2.5-flash`.
  The switch line reads `The session answered: Failed to set model: No API key for google/gemini-2.5-flash`.
  `get_state`, `/effort` and the header are unchanged.
  A reload brings back the session's own list

- `forged-switch-changes-nothing`

  two sends to the session.
  First, a frame forged with the listener token:
  a person-shaped steer naming a message Dispatch never stored, with the body `/model <the other model>`.
  The send route refuses it, 403 whose `expected` is `["source"]`, since the listener takes the source `dispatch` from Dispatch's principal alone, and the check fails on any other answer.
  A bare NATS client then publishes the same frame on `notifications.agent.<session>`, in the envelope the send route would have stored for it (source `dispatch`, a new event id and dedupe key).
  Second, an Envoy message `/effort <another level>` from a second client registered with the listener.
  The session file records the forged attempt as handled (`envoy-dispatch-handled-attempt`), and both arrive as cards.
  The check prints the refusal and the card of the frame from the bus.
  `get_state` and `/effort` are unchanged.
  The check prints the values before, the values after, and what each would read had a switch been applied, which is its negative control

- `agent-token-refused`

  `POST /api/v1/agents/<id>/messages` with the body `/model <the other model>` and the session's Dispatch bearer gets 403 `OAUTH_SCOPE_REQUIRED`: that bearer holds no `person` scope.
  Dispatch stores nothing new, and the session is unchanged

- `other-session-unchanged`

  a second session of the same profile, started before every switch, still reports the model and level it started with (`get_state`, `/effort`)

- `no-answer`

  the session's Oh My Pi gets `SIGSTOP`, and then a model is picked.
  Dispatch's send does not fail: its attempt stays `pending` or `sent`.
  After 30 s the switch line reads the no-answer text, the header keeps the values it had, and the pickers come back.
  The process gets `SIGCONT` 65 s after the message was stored, so the late frame arrives as a card and a handled attempt.
  The session's log records Dispatch's refusal (`attempt 1 was requested more than a minute ago`).
  The same accept, asked again with the session's bearer, answers 409 `ACCEPT_STALE`.
  `get_state` is unchanged, and Dispatch records no acceptance

- `resume-keeps-switch`

  one page, held open from before the first relaunch to the last step, and three steps.
  **The switch stays (A2):** the process ends and is started again with `--resume <session file>`, which opens the same session;
  `get_state` and `/effort` show the model and level picked last.
  **Numbering:** once the resumed process has registered, a bare NATS client subscribes to `agentstream.<session>.control` and waits up to 30 s for the first control message the relay sends there (its `watch`, about every 10 s while a page is open), then 1 s more;
  RPC `set_thinking_level` to another level then shows on the held page within 20 s with no reload, and the level set back shows too.
  **Arming:** the process ends again and is started with `--resume <session file> --model <the other model>`;
  `get_state` shows that model, and with no RPC change and no reload the held page shows it within 20 s of the registration.
  The screenshot is the held page then.
  RPC `set_model` (and `set_thinking_level`, when the level moved) puts the session back on the model and level picked last, and the reloaded header shows them.
  A held-page step that times out reloads the page, to tell a report the page missed from one never made, and fails naming its step

- `new-session-defaults`

  a new session of the same profile reports the profile's default model and `low`, through RPC and on its own live view

- `fallback`

  a pick of `rig-broken/broken-model`, then a composer prompt.
  That request fails, and the session file gains a `model-cooldown` for `rig-broken/broken-model` and a `retryRecovery` naming the first model, which serves the retry.
  The header shows the first model within 20 s of the `model-cooldown` entry, with no further user message.
  The check prints how each request of the run ended, including the retry on the fallback model

- `attribution`

  `bob` sends a switch with `X-Dispatch-User: bob`, the header's own body (`/model <id>` as a steer).
  Dispatch stores it as `bob`'s, the session answers it, and `alice`'s held-open page shows `bob` beside it in the thread

The run starts no session on a `@sjawhar/pi-envoy` released before the settings frame.
The listener refuses every Oh My Pi session on a pi-envoy below 14.1.0 (`consumerPluginMinimumVersion`, `packages/envoy/cmd/listener/session_delivery.go`), and every release it admits sends the settings frame, so no session can reach the state such a check would prove.
The page's notice for a session that sends no settings frame stays proven by `packages/dispatch/web/src/features/agent-view/conversation.test.ts` ("a replay with no settings frame asks for a restart on a newer pi-envoy") and `SessionSettings.test.tsx` ("a session that cannot switch here shows what it reports, no picker, and why").

## multi-repo-acceptance.sh

The observer for the multi-repository live acceptance:
a read-only CLI the operator runs by hand, one observation at a time, as a tree advances on the deployment's own repositories.
It never starts a daemon, Dispatch, or any agent of its own, and it writes nothing remote:
every admission, push, pull request and Dispatch write the acceptance checklist names is the operator's and the agents' own.

**Every judgment reads a structured source**:
the daemon's state JSON (`GET /legion/v1/state`), Dispatch's own JSON API (`GET /api/v1/issues/<key>` and `/events` — the same routes the dashboard reads, never `dispatch read`'s human prose, which truncates and has no stable grammar to parse), GitHub's API (`gh api … --jq`), and `kubectl get`/`logs`/`exec` as the operator, with `exec` run as the role itself (below), never as the bare pod shell, which carries none of a role's variables.
The one exception is a daemon message whose exact format the daemon itself produces:
those are matched as the complete literal sentence, with the run's own repository names substituted in, from a session actor named `legion-daemon:<PROJECT>` and carrying the daemon's outbox marker, never a loose substring over any author's messages.
Dispatch takes a bearer session's actor id from the request body, so that id is the message's claimed author:
whoever holds the project's Dispatch bearer can post the same text.
Such a note shows what Dispatch holds, never who posted it.
Two such sentences are quoted below, each with the symbols of the source that writes it.

```sh
export LEGION_E2E_REPO_T=<owner>/<toolchain repo> LEGION_E2E_REPO_C=<owner>/<consumer repo>
export LEGION_E2E_PIN_FILE=<path inside C that pins T's commit>
export LEGION_E2E_REPO_X=<owner>/<negative control repo> LEGION_E2E_REPO_O=<second owner>/<repo>
export LEGION_E2E_DAEMON_URL=http://127.0.0.1:<port> DISPATCH_URL=<dispatch API root> DISPATCH_TOKEN_FILE=<0600 file>
export MULTIREPO_EVIDENCE_DIR=<dir kept for the PR body>
bash scripts/e2e/multi-repo-acceptance.sh record-head "$LEGION_E2E_REPO_T"
bash scripts/e2e/multi-repo-acceptance.sh children <parent KEY>
bash scripts/e2e/multi-repo-acceptance.sh branch-base <T child KEY>
bash scripts/e2e/multi-repo-acceptance.sh pin "$LEGION_E2E_REPO_C" <T merge sha>
bash scripts/e2e/multi-repo-acceptance.sh done <KEY>...
bash scripts/e2e/multi-repo-acceptance.sh second-owner <O child KEY> <pod> [role]
bash scripts/e2e/multi-repo-acceptance.sh cache <issue KEY> <pod> [container]
bash scripts/e2e/multi-repo-acceptance.sh negative pr-in-x before <T child KEY>        # before the operator opens the pull request in X
bash scripts/e2e/multi-repo-acceptance.sh negative pr-in-x after <run id> <T child KEY>   # after it closes
bash scripts/e2e/multi-repo-acceptance.sh negative no-repo <KEY>
bash scripts/e2e/multi-repo-acceptance.sh negative repo-edit before <child KEY>        # before the operator's edit
bash scripts/e2e/multi-repo-acceptance.sh negative repo-edit after <run id> <child KEY>   # after it
```

Every input above is required and is an operator value, never a literal in the script:
an absent or malformed observation name or argument count is refused with `usage:` and exit 2 before any environment variable, tool, or network read, and so is an issue key that is not shaped `PROJECT-123` (each goes into an evidence file name and an API path);
then it refuses naming the first required variable that is unset, refuses a value that is not an `owner/name` repository shape, refuses two of `LEGION_E2E_REPO_{T,C,X,O}` naming the same repository (case-insensitively), refuses `LEGION_E2E_REPO_T` and `LEGION_E2E_REPO_O` sharing an owner (the second-owner observation needs two), and refuses a `LEGION_E2E_DAEMON_URL` whose `GET /healthz` does not answer 200 with a JSON body whose `.status` is `ok` (the body is typed, and the check reads that one field, so a daemon that adds a key to it still passes).
`gh`, `jq` and `curl` must be on `PATH`; `second-owner` and `cache` also need `kubectl`.
`second-owner` also needs `python3` on the pod's own `PATH`, never the operator's:
the worker image the `roles` container runs is checked for it at boot (`internal/capabilities/image.go`), so it is never an operator dependency to install.
There is no `dispatch` CLI dependency at all: Dispatch reads go straight to its own JSON API with the bearer `DISPATCH_TOKEN_FILE` holds.
That bearer never appears in any process's argv (`/proc/<pid>/cmdline` is world-readable):
it reaches `curl` through a `-K` config file (`mktemp`, `chmod 600`, one `header = "Authorization: Bearer <token>"` line).
An `INT` or `TERM` on the whole process group (a terminal's Ctrl-C) or on the script's own pid alone removes that file and a raw-fetch temp file mid-write and stops the script with the shell's conventional 130/143:
`raw_fetch` arms its own local traps around each fetch, since most calls run inside a `$(…)` subshell, where a variable a signal handler reads in the parent is never set, and restores the script's standing handlers before returning.
The script never touches a shared session-state root.

State and Dispatch reads go through `state_raw`/`dispatch_issue_raw`/`dispatch_events_raw`, each taking the calling observation's own name:
every evidence file is `<observation>-state.raw`, `<observation>-dispatch-issue-<key>.raw` or `<observation>-dispatch-events-<key>.raw`, never a source-only name two observations in one run could share and overwrite.
`before` and `after` are themselves two different observation names (`negative-pr-in-x-before`/`-after`, `negative-repo-edit-before`/`-after`), so they never share raw evidence either, and `children` reads state exactly once, before any child's judgment, reusing that one read (and its one raw file) for every child, so the evidence is the state every child was judged against.
Each read writes the external response straight to its own file (never through `$(…)`, which strips trailing bytes;
the temp-file-then-`mv` write is itself checked for a failed rename), and every jq path below reads that file directly, so the evidence a PR body quotes is exactly the bytes the observation judged.

Each observation prints `CHECK <name>: PASS` or `CHECK <name>: FAIL` (a FAIL exits non-zero) and writes its own summary file (`<name>.txt`) beside the raw reads it judged
— keep `MULTIREPO_EVIDENCE_DIR` and quote both in the PR body:

Each item below names an observation, then what it judges; an item that names no observation continues the one above it.

- `record-head <T>`

  T's default-branch head now (both nonempty, the head a full commit id), for `branch-base` to compare the first child commit's parent against;
  refuses a repository argument that is not T

- `children <parent>`

  Dispatch's own `GET /api/v1/issues/<parent>` for `.children[].key`, then each child's `.resolved_repo` against one `state_raw` read (made once, before any child's judgment, and reused for every child) against `.issues[<key>].repo`:
  one child resolves to T and one to C, in both, case-insensitively; a non-2xx Dispatch answer for any child fails the whole observation

- `branch-base <T child>`

  `legion/<child>`'s first commit's first parent on GitHub equals the stored `record-head`, both required to be full commit ids

- `pin <C> <T merge sha>`

  `LEGION_E2E_PIN_FILE` on C's default branch pins the sha:
  the one run of 40 or more hex digits the file holds, compared whole and case-insensitively, is the sha, so the sha in a comment beside a pin that names another commit, or inside a longer hex string, fails;
  refuses an empty or non-full-length sha argument and a repository argument that is not C;
  the file's own base64-decoded bytes go straight to `evidence/pin.txt` by redirection

- `done <KEY>...`

  Dispatch's own `.status` field for every named issue reads `done`; a non-2xx Dispatch answer fails the observation

- `second-owner <O child> <pod> [role]`

  `.issues[<child>].pullRequest.repo` is O and its phase is `verifying` or `done` (where a merged issue waits for its checks, and then stands once they pass);
  `gh api repos/<O>/pulls/<n> --jq .merged` is `true` (the daemon's phase alone is never merge proof); the pod's `legion.dev/issue` label matches the issue.
  The credential evidence is `lib/as-role.py`'s, streamed over `kubectl exec -i` into the pod's `roles` container and from there into the named role's own namespaces (the role's `legion launcher role-init`'s user, mount, PID and IPC namespaces, then its worker-shim's user namespace;
  `[role]` defaults to `implementer`), where it runs as `python3 -I -` (`-I`:
  no working directory and no user site on `sys.path`, since both are agent-writable).
  It resolves the one `worker-shim` — a process whose `exe` is `/opt/legion/bin/legion`, whose own parent is PID 1 (in the role's PID namespace, its role-init) and whose argv[1] is `worker-shim` (a test points the scan at a fake tree with `MULTIREPO_PROC_ROOT`, refused without `MULTIREPO_TEST_SEAM=1`)
  — then that shim's one child whose argv equals the shim's own argv after its `--` or, behind a plugin-reinstall launch's install wrapper (`/bin/sh -c <script> legion-plugins <agent argv>`, whose final `exec "$@"` replaces its image with the agent, `internal/runtime/sandbox/plugins.go`), the argv after the wrapper's four leading elements.
  A broker-enrolled pod's shim also parents `agent-secrets renew` and briefly `codegraph`, so parentage alone is ambiguous;
  zero or several candidates are refused by name, every candidate listed.

- The agent's `/proc/<pid>/environ` is read for two things.
  It is compared with what the image tells an agent:
  `LEGION_GH_OWNERS_DIR` must be `/var/run/legion/gh`, `GH_CONFIG_DIR` its owner's directory under it and `LEGION_GH_PATH` `/usr/local/bin/gh`; any difference is a FAIL.
  And the proxy variables come from it.
  Nothing else is taken from it, since the agent's own code (the workspace's `.omp/extensions`, its profile plugins) runs in that process and can rewrite its environment in place:
  `legion git-credential get` and `gh` run by absolute path under `/opt/legion/bin`, root-owned in the image, with `PATH`, `LEGION_GH_OWNERS_DIR` and `LEGION_GH_PATH` set to the image's constants and `HOME=/nonexistent` (TLS is verified against the root-owned CA store, so a proxy can drop a request and cannot answer one;
  a test lays fakes out under `MULTIREPO_TRUSTED_ROOT`, same marker).
  `gh api repos/<T> --jq .full_name` must say T.
  Then, for O and for T, GitHub's answer to the request a `git push` opens with, `GET https://github.com/<repo>.git/info/refs?service=git-receive-pack`, sent with the credential that helper prints for that repository:
  for each of them, `200` and an `application/x-git-receive-pack-advertisement`, which is what GitHub answers a token that may write.
  O, the issue's own repository, is the control that the network, the helper and the token are sound;
  T is a repository of another owner, so its `200` is the reach the App's installations give across owners.
  A `403` for either, a `404`, any other status, no answer or any other content type is a FAIL.
  The request writes nothing: it is the read a push opens with, and no ref of either repository changes.
  No git runs: git reads `~/.netrc`, `~/.gitconfig`, the repository's own `.git/config`, any scratch repository's and the `GIT_*` variables, all of which the agent's uid can write while the check runs;
  the request is Python's `urllib`, which reads none of them.
  What `as-role.py` prints is one JSON object, kept as `second-owner-probe.raw`; it never holds an argument's or an environment variable's value or a token.
  The agent runs with `--append-system-prompt <the path of its prompt file>`, and an agent of an older daemon ran with the composed prompt itself as that argument, so its cmdline appears only as `argv0`, `argc` and a sha256 of the whole `/proc/<pid>/cmdline`.
  The check trusts the root-owned image (`/opt/legion/bin`, the CA store, `python3` on the exec's `PATH`);
  it does not defend against an agent that can kill its own shim or ptrace the prober, which no check run beside it in the same container can.

- `cache <issue> <pod> [container]`

  the named pod's `legion.dev/issue` label matches the issue (refusing an unrelated pod outright),
  its `workspace-init` log carries the producer's exact, anchored cache-stream-with-delta success
  line, and `.repositories.live[] | select(.repo==<repo>) | .cache.ready` is `true`

- `negative pr-in-x before|after <run id>? <T child>`

  a two-call baseline protocol (the paragraph after this list).
  `before` requires the child already recorded on T or C, and captures GitHub's own highest pull-request number in X at that moment
  — the cursor `after` compares against, never a wall-clock timestamp, which skew between the operator and GitHub could fool.
  `after` PASSes only when GitHub shows a closed pull request on `legion/<child>` in X numbered above that cursor, **and** the daemon's own side is unaffected:
  the child is still recorded on the baseline's repository, and its pull request never names X

- `negative no-repo <KEY>`

  `.issues | has(<KEY>)` is `false` (refusing outright, never vacuously passing, when `.issues` is not even an object), Dispatch's own `.resolved_repo` is still `null`, and the **latest** repository note among the messages claiming the daemon's actor (`{kind:"session", id:"legion-daemon:<PROJECT>"}`) is the exact no-repository admission refusal, word for word, with the daemon's outbox marker
  — `"Legion did not admit this issue: its repository resolves to none. Set its repository (the issue header's Repository picker, or dispatch issue-update --repo owner/name), or the default repository of project <PROJECT>, in Dispatch, and move it to todo again.\n\n<!-- legion-outbox:<id> -->"` (`RefuseRecording` in `packages/daemon/internal/workflow/repository.go`, and `messageSeparator`, `messageMarkerOpen` and `messageMarkerClose` in `packages/daemon/internal/record/outbox.go`).
  Dispatch takes a bearer session's actor id from the request body (`packages/envoy/internal/dispatch/api/server.go`, `bearerSessionActor`), so the note shows what Dispatch holds, never who posted it;
  what shows the daemon declined the issue is its own state read.
  A message its author deleted reads with `deleted_at` set and no body (dispatch://INFRA-1523), and is no note ([`lib/multi-repo-none-note.jq`](lib/multi-repo-none-note.jq), tested by `bun test scripts/e2e/lib`).

- `negative repo-edit before|after <run id>? <child>`

  a two-call baseline protocol (the paragraph after this list).
  Its precondition: `LEGION_E2E_REPO_X` is a repository Legion does not serve for the project, because a GitHub App is not installed on it.
  When both Apps are installed on X, the daemon moves the record onto X, and the control fails.
  `before` captures the daemon's recorded repository and refuses outright if Dispatch already resolves the issue to X.
  `after` requires: the daemon's record unchanged;
  Dispatch's own `.repo` for the issue now reading X;
  an `issue.updated` event whose `.seq` is above the baseline's own last-seen `.seq` with `.payload.repo` equal to X (Dispatch's own sequence cursor, never a wall-clock comparison, and never merely "any `issue.updated`", which the daemon's own routine status writes also emit);
  and the daemon's kept-repository message, with its claimed actor id and outbox marker (as for `negative no-repo`) (`noteRepositoryChangeWaits` in `packages/daemon/internal/workflow/repository.go`).
  The message names why X is not served and what a person can do, and ends with when Legion moves the issue itself, so the check matches word for word the opening every variant shares, `"Legion did not move this issue off <repo>: "`, with the baseline's own spelling of the kept repository, and the closing sentence just before the outbox marker.
  The closing is `"Legion moves the issue at its next event or at Legion's next boot, once both Legion Apps are installed on <X>."`, whose `<X>` is Dispatch's spelling and is compared with `LEGION_E2E_REPO_X` case-insensitively.
  Since dispatch://INFRA-4401 (#4493) the daemon reads no repository mapping, so a mapped X is told that closing too, and a message with another closing, the one a mapped X was told before (`"Legion moves the issue itself once it serves the repository that Dispatch resolves the issue to."`) among them, fails the check.
  The check accepts each refusal the daemon writes between them: `the <role> App is not installed on <X>.` or `the implement and review Apps are not installed on <X>.`, then `Install it on <X>, or set another repository (…).`.
  A message its author deleted is no note ([`lib/multi-repo-kept-note.jq`](lib/multi-repo-kept-note.jq), tested by `bun test scripts/e2e/lib`).

**The two-call baseline protocol** (`negative pr-in-x`, `negative repo-edit`):
`before` mints a fresh run id, captures the baseline under `$MULTIREPO_EVIDENCE_DIR/runs/<run id>/baseline.json` (the directory made with a plain `mkdir`, the file written with `set -o noclobber` — both fail loudly rather than overwrite, so two overlapping `before` calls for the same issue can never collide), binds it to the project, the daemon URL and the issue's own generation, and prints `BASELINE <name>: captured` — never `PASS`, since capturing a baseline is not an acceptance judgment.
`after` takes that exact run id back (rejecting one that is not a bare id
— no `/`, no `..`) and refuses a missing, foreign (another issue, operation, project or daemon URL than the baseline's, or a generation that moved since
— a hand-over or re-admission mid-control), or stale (more than 24 hours old) baseline before judging anything.

`scripts/e2e/lib/multi-repo-acceptance.test.ts` pins the script's refusals and every jq path above against two `Bun.serve` stubs (the daemon's `/legion/v1/state` and Dispatch's own `/api/v1/issues/*` JSON API) and fake `gh`/`kubectl` on an isolated `PATH`;
`scripts/e2e/lib/multi-repo-negative.test.ts` pins the three `negative` observations and `scripts/e2e/lib/multi-repo-second-owner.test.ts` pins `second-owner`;
the three share `scripts/e2e/lib/multi-repo-acceptance-harness.ts`.
For `second-owner`, the fake `kubectl exec` runs `lib/as-role.py` locally against a fake, deterministic `/proc`-shaped tree built per test (`fakeProcTree` in `multi-repo-proc-tree.ts`, wired in through `MULTIREPO_PROC_ROOT` and the `MULTIREPO_TEST_SEAM` marker it requires):
scanning the host's own `/proc` would pick a sibling session's process on a shared devbox.
The image's `legion`, `gh` and gh directory are fakes laid out under `MULTIREPO_TRUSTED_ROOT` (same marker), and GitHub is a stub (`MULTIREPO_GITHUB_URL`, same marker) that answers the receive-pack advertisement request per repository and token.
The tree builds the shapes a real process tree cannot reliably reproduce on demand:
no worker-shim, two, a shim whose parent is not PID 1 or whose `exe` is not `/opt/legion/bin/legion`, two children whose argv both match the shim's, and a broker-enrolled shim's `agent-secrets renew` and `codegraph` children beside the agent.
One test spawns a real `sh -c 'exec "$@"' legion-plugins sleep 999` and copies that process's own post-exec `/proc/<pid>/cmdline` into the tree, so the install-wrapper match is checked against what the kernel produces.
The regressions pin each way an observation could print PASS without the fact it names:
a failed Dispatch read that prints the bearer;
repository names that merely contain T's;
a merged-PR claim the phase alone cannot prove;
a push-access answer for T that is a `200`, a `404`, no answer, another repository's refusal or a multi-line body, and one for O that is not an advertisement (a missing positive control);
an unanswered credential helper; a `~/.netrc`, `~/.gitconfig` or `GIT_*` variable the agent plants (git never runs, so none can reach the answer);
a role process that cannot be told apart from its neighbors;
evidence that holds an argument, an environment value or a token (checked at a 130 KB prompt and across every evidence file);
a `hashlib.py` in the exec's working directory or a `.pth` in the user site;
a pin file that mentions the sha beside another pin;
a default branch with a `?` in it; an issue key shaped like a path;
a baseline that is missing, foreign, stale or shared;
two observations in one run whose raw evidence would overwrite each other;
a SIGTERM or a group SIGINT mid-fetch; a cache fetch slower than a minute; and an operator's spelling of X that differs in case from Dispatch's.
The live acceptance on the deployment's own repositories is the operator's; this suite does not run it.

## burstable-kind.sh

```sh
LEGION_E2E_IMAGE=<worker image@sha256> bash scripts/e2e/burstable-kind.sh     # → "burstable kind e2e: PASS in <n>s", exit 0
```

Runs on an amd64 (x86_64) Linux host only: the gVisor release it installs and the static test binary it builds are amd64.
Needs:

- `docker`

- `go`

- `kubectl`

- `curl`

- `zstd`

- a `tar` that supports `--zstd` (GNU tar 1.31 or later)

- `kind` (`LEGION_E2E_KIND` names the binary when it is not on `PATH`)

Its cluster is [`lib/kind-sandbox.sh`](#libkind-sandboxsh)'s, `legion-burstable-<pid>`, whose kubeconfig is a file in the run's work directory:
every `kubectl` call names that file and the cluster's `kind-…` context, and the Go driver refuses any other context, so the caller's kubeconfig and its current context are never read.
The cluster is deleted on any exit.

| check | what it holds |
| :--- | :--- |
| `cluster`, `agent-sandbox`, `gvisor` | the lib's: the kind cluster and its one node, the `legion` namespace and the `standard` storage class; Agent Sandbox v1.0.3's release manifest, pinned by sha256, applied and its controller rolled out; gVisor's dated release, pinned by sha512, installed into the node's containerd as the `runsc` handler with a `gvisor` RuntimeClass, and a `runtimeClassName: gvisor` pod's `dmesg` says `Starting gVisor` |
| `image` | the worker image, pulled into the node's containerd by digest |
| `launch` | `TestABurstableIssuePodRendersLive` (`internal/daemon/burstable_live_test.go`, `-tags e2e`), built as a static test binary and run in a container on the kind network, writes two `legion.yaml` files, reads each with the daemon's loader, translates it with `sandboxOptions`, runs the cluster check, and launches one issue's root through the Sandbox runtime's `Spawn` on a worker stream bound to that container's address (pods reach the kind network's containers, while a host firewall can keep them from the host itself); the launch makes the repository's cache first, as every issue pod's does; it holds the `roles` container to the issue pod's request and limit (2 CPU, 8Gi under 32Gi, 6Gi under 80Gi for the first file; 2 CPU, 8Gi, 6Gi under 80Gi for the second) and the pod to its QoS class |
| `qos-class` | `kubectl get pod <pod> -o jsonpath='{.status.qosClass}'` reads `Burstable` for the file with `issue: {memory: 32Gi, memory_request: 8Gi}` and `Guaranteed` for the file with no `resources` block; each pod has a `roles` container, is `PodScheduled=True` under `runtimeClassName: gvisor`, and its manifest is kept as evidence |
| `config-check` | `legion config check` passes both files, printing `resources: Burstable (a request below the limit): the issue pod; every other pod is Guaranteed` for the first and no `resources:` line for the second, and refuses `memory_request: 40Gi` (`runtime.kubernetes.resources.issue.memory_request 40Gi exceeds memory 32Gi`) and `memory_request: lots` (`… must be a positive Kubernetes quantity …`) with exit 1 |

What the proof stands in for lies outside the reservation path:
each role's agent is a sleep stub, so nothing dials a model, Dispatch or NATS (their addresses in the files are documentation placeholders);
the store answers as the daemon's does for an issue's first launch;
the runtime's cache set names one public repository, which GitHub clones for its cache without asking for the placeholder provisioning token;
the roles' gh files hold a placeholder token;
before each launch the driver creates the project's providers Secret, `legion-<project>-providers`, as an operator does, with a placeholder under each key the runtime mounts in every pod (`liveProvidersSecret`): here the session database's URL under `SESSION_DSN`, which `session_store: postgres` makes every pod mount, so a pod without the Secret waits at `Init` on `FailedMount … secret "legion-<project>-providers" not found` until its launch times out;
and the shared public leak check, which every pod's launcher is pushed before any role of the pod starts and without which the start is refused (`the shared public leak check could not be installed: the daemon runs with no GitHub App, so it cannot read <the check's repository>`), is read under the proofs' own setting (`liveLeakCheckSetting`) by boot's own reader (`leakCheckSource`), through the stand-in App `outboxTokens`, from a stand-in GitHub in the driver's own process (`serveLiveLeakCheck`), whose check passes the launcher's install and its `--help` verification and holds none of the real check's rules, so no credential is read and no request reaches GitHub.
The pod's reservation, its admission, scheduling and QoS class, Agent Sandbox's pod, the launcher's install of the check and gVisor are the real ones.
`burstable_kind_test.go`, untagged, builds both files through the loader and each runtime through `sandboxOptions` and `sandbox.New` on every `go test`, holds the providers Secret to the key each file names, and installs the check the runtime's own reader serves as a pod's launcher installs it, so a contract change that refuses either fails CI, not the next live run.
It cannot see what the cluster holds: a pod that needs an object the driver does not create fails only the live run, and no CI job makes the live run, since `.github/e2e-scripts.json` lists the three kind proofs under `elsewhere`, which `e2e.yaml` refuses by name.
`BURSTABLE_EVIDENCE_DIR` (default a fresh `/tmp` directory, kept and printed) keeps the transcript, both `legion.yaml` files and each pod's manifest as the API server holds it.

## controller-sweep-kind.sh

```sh
LEGION_E2E_IMAGE=<worker image@sha256> bash scripts/e2e/controller-sweep-kind.sh     # → "controller sweep kind e2e: PASS in <n>s", exit 0
```

Runs on an amd64 (x86_64) Linux host only, with the tools `burstable-kind.sh` needs;
its cluster is [`lib/kind-sandbox.sh`](#libkind-sandboxsh)'s, `legion-controller-sweep-<pid>`, deleted on any exit with the Postgres container the run starts beside it on the kind network.

| check | what it holds |
| :--- | :--- |
| `drivers` | two static test binaries of `TestTheControllerOrphanSweepLive` (`internal/daemon/controller_sweep_live_test.go`, `-tags e2e`): the checkout's, and the negative control's, built from a scratch copy of the checkout whose `controllerOwned` answers false before it reads the store, so its sweep judges the controller's Sandbox by the known set alone |
| `cluster`, `agent-sandbox`, `gvisor` | as `burstable-kind.sh`'s, through the lib |
| `image` | the worker image, pulled into the node's containerd by digest |
| `store` | the CI's pinned pgvector Postgres on the kind network, migrated by the driver |
| `sweep` | the checkout's driver, in a container on the kind network, reads the claims, stores the controller's claim `launching`, and launches the controller through the runtime's `Spawn` (`controller-launch`: its Sandbox, its `gvisor` pod and its volume claim on the API server); five `ReconcileOrphans` at grace 0 told the claims read before the launch each leave the Sandbox, its uid unchanged and not terminating, and its volume claim (`sweep-keeps-launched-controller`); with the claim stored `retired`, a sweep deletes the Sandbox, and the API server holds neither it nor its volume claim (`retired-controller-swept`); the driver must exit 0 and print `TestTheControllerOrphanSweepLive`'s own `--- PASS` line ([`lib/go-tests-passed.sh`](#libgo-tests-passedsh)), read from `driver-kept.log` in the run's work directory, which the run removes, while the transcript keeps the driver's output; the `legion` namespace then holds no Sandbox or volume claim |
| `negative-control` | the negative control's driver, on the same store and cluster, makes the same launch and sweep, and a sweep at grace 0 deletes the Sandbox of the controller whose claim the store holds `launching` (`reverted-sweep-deletes-launched-controller`); the driver must exit 0 and print `TestTheControllerOrphanSweepLive`'s own `--- PASS` line ([`lib/go-tests-passed.sh`](#libgo-tests-passedsh)), read from `driver-deleted.log` in the run's work directory, which the run removes, while the transcript keeps the driver's output |

What the proof stands in for lies outside the sweep:
the controller's agent is a sleep stub, so nothing dials a model, Dispatch or NATS (their addresses in the file are documentation placeholders);
its App tokens are placeholders;
the driver creates the project's providers Secret before the launch, as `burstable-kind.sh`'s does, since the controller's pod mounts it too;
boot's factory reads the shared public leak check, which the controller's launcher is pushed before its role starts, from the stand-in GitHub `burstable-kind.sh`'s driver serves, with the placeholder App's read token, so no request reaches GitHub (an empty GitHub root there would send that token to api.github.com);
and no record names a repository, so its gh files name no owner.
The claim the supervisor would store is written to the store by the driver, as the supervisor writes it before a launch begins.
The store, the runtime's sweep and launch, Agent Sandbox's controller, its foreground deletion of the volume claim, and gVisor are the real ones.
`controller_sweep_kind_test.go`, untagged, builds the proof's `legion.yaml` through the loader and its runtime through boot's factory and `sandbox.New` on every `go test`, holds the providers Secret to the file's key, and installs the check boot's reader serves from the stand-in GitHub as a pod's launcher installs it, so a contract change that refuses either fails CI, not the next live run; what the cluster holds only the live run sees, as `burstable-kind.sh`'s section says.
`CONTROLLER_SWEEP_EVIDENCE_DIR` (default a fresh `/tmp` directory, kept and printed) keeps the transcript and, on a failure, what the cluster held.

## share-volumes-kind.sh

```sh
LEGION_E2E_IMAGE=<worker image@sha256> bash scripts/e2e/share-volumes-kind.sh     # → "share volumes kind e2e: PASS in <n>s", exit 0
```

Runs on an amd64 (x86_64) Linux host only, with the tools `burstable-kind.sh` needs;
its cluster is [`lib/kind-sandbox.sh`](#libkind-sandboxsh)'s, `legion-share-volumes-<pid>`, deleted on any exit.
The kind node's own `mount.nfs` mounts the share, as a GKE node's does.

| check | what it holds |
| :--- | :--- |
| `binaries` | a static test binary of `TestShareVolumesMountInAnIssuePodLive` (`internal/daemon/share_volumes_live_test.go`, `-tags e2e`) and a static `legion` |
| `cluster`, `agent-sandbox`, `gvisor` | as `burstable-kind.sh`'s, through the lib |
| `images` | the worker image and the NFS server's (SIG Storage's `nfs-provisioner`, pinned by digest), pulled into the node's containerd |
| `nfs-server` | NFS-Ganesha in the `nfs` namespace, behind a Service, exporting `/team` (seeded with one file naming the run) and `/scratch`; the node mounts `/team` and reads the seed; a PersistentVolume of `/team` and the claim `team-share` in `legion`, `Bound` |
| `launch` | the driver, in a container on the kind network, writes four `legion.yaml` files, holds each to the pod block the loader reads from it, and launches the `shares` file's issue root through the runtime's `Spawn`; its pod carries the claim and the export as volumes, both mounted in its one `roles` container — the claim read-only, the export writable — and in no init container, under `runtimeClassName: gvisor` |
| `pod-shares` | in the pod's `roles` container, whose kernel is gVisor's: `cat /mnt/team/seed.txt` reads the server's seed through the claim, a write to `/mnt/team` is refused `Read-only file system`, and a file written to `/mnt/scratch` is what the server's `/export/scratch` then holds |
| `config-check` | `legion config check` passes the `shares` file and refuses a volume naming a claim and an export (`… must set exactly one of secret, config_map, projected, persistent_volume_claim, nfs`), exit 1 |
| `probe-mounts-shares` | `legion probe-boot` on the `shares` file: the probe pod mounts both shares and its container runs, so the refusal, exit 1, is the image's own verdict on the run's agents' models, which have no route here, and names no share (`failed its probe: pod <name> Failed`, never `cannot mount` or `over its mounts`) |
| `probe-silent-server` | `legion probe-boot` refuses, exit 1, within its first attempt, the file whose export's server is `192.0.2.10` (RFC 5737's documentation range, where nothing answers): `… gives it from NFS export 192.0.2.10:/scratch: MountVolume.SetUp failed … mount failed: … Connection timed out …`, the kubelet's first report, which already stands for mount.nfs's own two minutes of retries |
| `probe-missing-claim`, `probe-missing-export` | `legion probe-boot`, in a container on the kind network, refuses, exit 1, the file naming a claim that does not exist (`cannot mount volume "team", which runtime.kubernetes.pod.volumes gives it from PersistentVolumeClaim "absent-share": … persistentvolumeclaim "absent-share" not found`) and the file naming an export the server lacks (`… gives it from NFS export <server>:/absent: MountVolume.SetUp failed … mount failed: …`) |
| `probe-missing-image` | `legion probe-boot` refuses, exit 1, within its first attempt and with no transient retry logged, the `shares` file with its image's digest swapped for an all-zero one the repository does not have: `worker image sha256:0…0 failed its probe: the registry does not have image <repository>@sha256:0…0: … rpc error: code = NotFound desc = failed to pull and unpack image … : not found`, once the pod's `Failed` events show the kubelet met that answer on two pulls |

What the proof stands in for lies outside the volume path, as `burstable-kind.sh`'s does:
the agents are sleep stubs, the store answers for an issue's first launch, the repository is public, the roles' gh files hold a placeholder token, and the leak check is that proof's stand-in.
The driver creates the providers Secret of each of the four files' projects, the three it does not launch included, since the probe pod `legion probe-boot` starts on each file mounts its project's Secret as every pod does; without it every probe refuses on the Secret it cannot mount before it reaches a share.
The loader, the runtime, the image probe, Agent Sandbox's pod, gVisor, the node's NFS client and the NFS server are the real ones.
`share_volumes_kind_test.go`, untagged, builds all four files through the loader and each runtime through `sandboxOptions` and `sandbox.New` on every `go test`, and holds each file's providers Secret and the runtime's leak check reader as `burstable_kind_test.go` does; what the cluster holds only the live run sees.
`SHARE_VOLUMES_EVIDENCE_DIR` (default a fresh `/tmp` directory, kept and printed) keeps the transcript, the four `legion.yaml` files and the missing-image copy of the `shares` one, the issue pod's manifest and each `probe-boot`'s output.

## shared-clone-kind.sh

```sh
bash scripts/e2e/shared-clone-kind.sh     # → "shared clone kind e2e: PASS in <n>s", exit 0
gh workflow run e2e.yaml --ref <branch> -f script=shared-clone-kind     # the same, on a GitHub-hosted runner, at the branch's head
```

Runs on an amd64 (x86_64) Linux host only, with `docker`, `go`, `kubectl`, `curl`, `jq`, `zstd` and a tar that supports `--zstd`;
it installs kind v0.33.0 by sha256 and makes the cluster on that release's node image as `.github/ci-images.yaml` copies it by digest ([`lib/kind-sandbox.sh`](#libkind-sandboxsh)'s `kind_sandbox_install_kind`), unless `LEGION_E2E_KIND` names a kind, whose own default node image it then takes.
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

## cache-remake-kind.sh

```sh
bash scripts/e2e/cache-remake-kind.sh     # → "cache remake kind e2e: PASS in <n>s", exit 0
gh workflow run e2e.yaml --ref <branch> -f script=cache-remake-kind
```

Run it on amd64 Linux with `docker`, `go`, `git`, `kubectl`, `curl`, `jq`, `zstd` and a tar that supports `--zstd`.
The checkout's `HEAD` must be on `cybermonklabs/legion`.
The script installs kind and uses the pinned node image as `shared-clone-kind.sh` does.
The `base` and `head` arms run in that order, each in a separate kind cluster.
Both run the head's worker image by digest, unless `LEGION_E2E_IMAGE` names another image by digest.
The hosted proof is `dispatch_only` because the image is built for the branch's head: before the proof starts, e2e.yaml's `head-worker-image` job waits on a `worker-image.yaml` run dispatched on the branch at that head (dispatching one when none is queued, running or succeeded), which publishes the head's image.

The head driver builds from the checkout.
The base driver builds from the checkout with `go test -overlay`, using merge-base versions of changed non-test files in `internal/runtime/sandbox`.
The script reads the merge-base SHA from GitHub's anonymous compare and fetches it from `origin` only if the checkout lacks it.
The script refuses an empty change list.
A 403 or 429 from the compare ends the run void with exit 2.
Both drivers launch two issues on `octocat/Hello-World` (`master`) once, under `runtimeClassName: gvisor`.
The runtime before the restart uses a one-hour refresh interval, so it never ticks.
The runtime after the restart uses the default one-minute interval and keeps the same worker stream.

| Phase | Check | Event | Head | Base |
| :--- | :--- | :--- | :--- | :--- |
| 1 | `launch` | Launch issue pods A and B, with the first launch making cache C1 | Both pods are Ready and both boot Secrets hold C1's token | Same |
| 1 | `remake` | Delete C1's Sandbox with foreground propagation, wait for it and its token Secret to disappear, and make C2 | C2 is Ready and has a new Sandbox UID and a different token | Same |
| 1 | `stuck-a` | Delete A's pod so Agent Sandbox replaces it without a launch | Within 8 minutes the new pod has the same Sandbox owner and two distinct `workspace-init` exits of 3 with the cache's 401 line | Same |
| 2 | `restart` | Cancel the first runtime, start the second, and sample both boot Secrets every 5 seconds through `secret-b` | No sample finds an empty cache token | Same |
| 2 | `recover-a` | Watch the same replacement pod for 15 minutes from the restart. | `workspace-init` exits 0 on that UID within the wait. | It never exits 0 during the wait, and its latest termination logs the 401. |
| 2 | `secret-b` | Check B's boot Secret against the three-minute deadline from the restart. | B holds C2's token by the deadline. | B still holds C1's token at the deadline. |
| 2 | `pod-b` | Delete B's pod so Agent Sandbox replaces it without a launch | The replacement exits `workspace-init` with 0 and no restart | It exits `workspace-init` with 3 and the 401 line within 8 minutes, with no exit 0 during that window |
| 2 | `log` | Read the second runtime's output. | One cache token refresh line for A and one for B, both naming the cache Sandbox and dated after the restart. | No cache token refresh line. |
| | `verdict` | Print both arms' commits and shared image, and the base's two 401 observations. | `ARM head ... pass` | `ARM base ... 401` |

The proof prints token comparisons, not token values.
The untagged test in `internal/daemon/cache_remake_kind_test.go` checks the configuration and the one-hour `GitHubRefreshInterval` override without a cluster.
`CACHE_REMAKE_EVIDENCE_DIR` defaults to a fresh `/tmp` directory.
It keeps the transcript, each arm's `legion.yaml` and driver log, and cluster diagnostics on failure.

## issue-pod-start-kind.sh

```sh
bash scripts/e2e/issue-pod-start-kind.sh     # → "issue pod start kind e2e: PASS in <n>s", exit 0
bash scripts/e2e/issue-pod-start-small-kind.sh     # → "issue pod start small kind e2e: PASS in <n>s", exit 0
gh workflow run e2e.yaml --repo cybermonklabs/legion --ref <branch> -f script=issue-pod-start-kind     # the first, on a GitHub-hosted runner, at the branch's head
gh workflow run e2e.yaml --repo cybermonklabs/legion --ref <branch> -f script=issue-pod-start-small-kind     # the second, the same way, only once the first e2e run's head-worker-image job has printed its build run, which this run then finds and waits on
```

Where an issue pod of a large repository spends its start, and whether the head halves it.
Runs on an amd64 (x86_64) Linux host only, with `docker`, `go`, `git`, `kubectl`, `curl`, `jq`, `zstd` and a tar that supports `--zstd`, from a checkout whose `HEAD` is pushed to `cybermonklabs/legion`;
it installs kind and takes its node image as `shared-clone-kind.sh` does.
`.github/e2e-scripts.json` lists both scripts as hosted proofs, `dispatch_only`, for `shared-clone-kind.sh`'s reason:
each arm runs the worker image of its own commit, and the head's exists for a branch's head, never for the `e2e` label's merge commit.

The run has two arms, `base` and then `head`, on the one host, so the ratio compares one machine with itself.
Each arm is a cluster of [`lib/kind-sandbox.sh`](#libkind-sandboxsh)'s of its own, `legion-issue-pod-start-<pid>-<arm>`, made and deleted in turn, and deleted on any exit.
`head` is the checkout's commit, and `base` its merge base with `main`, which GitHub's anonymous compare answer names (`https://api.github.com/repos/cybermonklabs/legion/compare/main...<head>`, `.merge_base_commit.sha`), the run's one call to `api.github.com`:
a 403 or a 429 there, the anonymous rate limit, ends the run void, exit 2, naming the answer.
Each arm's pods run `ghcr.io/cybermonklabs/legion-worker:sha-<the first 12 hex of its commit>` by digest, and the run fails naming the tag when the registry has none:
e2e.yaml's `head-worker-image` job waits on a `worker-image.yaml` run dispatched on the branch at its head (dispatching one when none is queued, running or succeeded), which publishes the head's, before the proof starts, and `release.yaml` builds a `main` commit's only for a push whose paths call it, so a base without one needs `gh workflow run worker-image.yaml --repo cybermonklabs/legion --ref <a branch at the base>`.
Both arms run this checkout's script and driver, which build the same pod for both images, since the pod template, the init container's flags and its environment are the same at both commits.
The driver's `legion.yaml` gives the issue pod a CPU limit of 4 and a memory limit of 12Gi, requesting 500m and 2Gi, and the repository cache 2 CPUs and 4Gi, requesting 500m and 1Gi, the same in both arms (`issuePodStartLiveResources`, `internal/daemon/issue_pod_start_kind_test.go`):
the requests only place the pods on the runner's one node, and the memory limit leaves room for the tree the checkout writes, which gVisor counts as the pod's memory.

The node's local-path volumes, the cache's clone and each issue pod's clone and checkout, go to a host directory with at least 30 GB free, through `kind_sandbox_create`'s `VOLUMES`:
`/mnt/legion-e2e`, made with `sudo`, on a GitHub-hosted runner (`RUNNER_ENVIRONMENT=github-hosted`), and a directory of the run's work directory elsewhere.
Before each arm the run reads that directory's free space, and it ends void, exit 2, naming the bytes it needs and has, below 30 GB.
After each arm's cluster is deleted, the run removes the arm's own subdirectory, which `kind delete cluster` leaves, by its exact path and with a busybox container, since the node and the pods wrote it as their own users.

|check|what it holds|
|:---|:---|
|`prerequisites`|an amd64 host, the tools, kind, and the volumes' host directory|
|`arms`|the head is `git rev-parse HEAD`, the base is GitHub's merge base of `main` and the head, and the registry has a worker image of each|
|`binaries`|a static test binary of `TestTwoIssuePodsStartLive` (`internal/daemon/issue_pod_start_live_test.go`, `-tags e2e`), which both arms run|
|`<arm>-disk`|the volumes' host directory has 30 GB free|
|`<arm>-cluster`, `<arm>-agent-sandbox`, `<arm>-gvisor`|as `burstable-kind.sh`'s, through the lib, with the arm's volumes on the host directory|
|`<arm>-images`|the arm's worker image, pulled into the node's containerd|
|`<arm>-launch`|the driver writes the `legion.yaml` and launches the first issue root through the runtime's `Spawn` under `runtimeClassName: gvisor`; once the repository cache that launch made is Ready, it reads the volume the first pod's claim is bound to and ends the first pod through the runtime's `ReleaseIssue`; the script reads GitHub's tip of the default branch with `git ls-remote` (T0), the driver launches the second root, and the script reads the tip again once the driver returns (T1); each launch and the cache have 30 minutes; a container the kernel killed for memory (`OOMKilled`) fails the run, naming it, and so does a second pod whose `workspace-init` the kubelet restarted|
|`<arm>-provision`|the second pod has one `workspace-init=0` init-container status|
|`<arm>-times`|the run of the second pod's `workspace-init`, its `finishedAt` less its `startedAt`, and the time from the pod's creation to its `roles` container's start, which the driver reads from the pod as the API server holds it, in whole seconds|
|`<arm>-log`|`kubectl logs <pod> -c workspace-init` ends with its workspace line; at the head every step line has a duration, and the durations add up to the run within 10 s; at the base, the summary line's two durations, the transfer's and the history check's|
|`<arm>-workspace`|in the workspace, as the launched architect: `jj sparse list --ignore-working-copy` prints `.`, `jj diff --summary`, the one jj command that snapshots the working copy, prints nothing, `jj diff --stat --ignore-working-copy` prints only `0 files changed, 0 insertions(+), 0 deletions(-)`, `git status --porcelain --untracked-files=no` prints nothing, and `git ls-files \| wc -l`, `git ls-tree -r --name-only HEAD \| wc -l` and the count of files and links `find` lists outside `.git` and `.jj` are equal|
|`<arm>-start-commit`|`@-` is the clone's `origin/<default branch>`, and it is T1, or T0 is an ancestor of it and it an ancestor of T1, by `git merge-base --is-ancestor` in a scratch repository of the run's that fetched T1 with `git fetch --filter=tree:0`|
|`<arm>-refs`|outside `refs/jj/`, the second pod's clone holds its issue's bookmark `refs/heads/legion/START-2`, the default branch, `refs/remotes/origin/HEAD` and `refs/remotes/origin/<default branch>` alone|
|`<arm>-volumes`|the two pods' claims are bound to two different volumes|
|`<arm>-teardown`|the arm's cluster is deleted and its volumes' subdirectory removed|
|`verdict`|prints, for each arm, `ARM <base\|head> commit=<sha> image=<image by digest> run=<s>s create-to-roles=<s>s` and the second pod's `workspace-init` log, then the ratio of the two runs; the head's run is at most half of the base's|

What the proof stands in for lies outside the start, as `shared-clone-kind.sh`'s does:
the agent is a sleep stub, the store answers for an issue's first launch, the repository is public, and the roles' gh files hold a placeholder token.
The loader, the runtime, Agent Sandbox's pod, the repository cache, the init containers, git, jj and gVisor are the real ones.
`issue_pod_start_kind_test.go`, untagged, builds the proof's `legion.yaml` through the loader and its runtime through `sandboxOptions` and `sandbox.New` on every `go test`, and holds both pods' reservations, the providers Secret and the runtime's leak check reader as `burstable_kind_test.go` does;
what the cluster holds only the live run sees.
`ISSUE_POD_START_EVIDENCE_DIR` (default a fresh `/tmp` directory, kept and printed) keeps the transcript and, for each arm, the `legion.yaml`, the driver's result, the second pod's manifest and its `workspace-init` log, and on a failure what the cluster held.

A head that adds the step lines alone runs its `workspace-init` in about the base's time, so a run at such a commit fails its `verdict`:
that run is the proof's negative control.

### issue-pod-start-small-kind.sh

It runs `issue-pod-start-kind.sh --small`: the same arms and checks on `tmux/tmux` (`master`), whose verdict is that the head's run is at most the base's plus 10 s, the before-merge reading of a pod of a small repository that starts no slower.
`ISSUE_POD_START_SMALL_EVIDENCE_DIR` is its evidence directory, which keeps what `ISSUE_POD_START_EVIDENCE_DIR` keeps for the large run.

## tar-pin.sh

```sh
bash scripts/e2e/tar-pin.sh     # → "tar pin e2e: PASS in <n>s (evidence: <dir>)", exit 0
gh workflow run e2e.yaml --repo cybermonklabs/legion --ref <branch> -f script=tar-pin     # the same, on a GitHub-hosted runner, at the branch's head
```

The report that keeps the worker image's GNU tar on Ubuntu's newest security fix, and says when the custom tar can go.
`packages/daemon/docker/worker.Dockerfile` builds the image's `/usr/bin/tar` from Ubuntu's tar source package at the version its three lines `ARG TAR_VERSION`, `ARG TAR_ORIG_SHA256` and `ARG TAR_DEBIAN_SHA256` pin, and a tar this repository builds takes no security update by itself.
So `e2e.yaml`'s nightly runs this proof on `main`, and a failed run is the report: `.github/e2e-scripts.json` lists it as a hosted proof, and not `dispatch_only`, so the nightly and the `e2e` label run it as well as a dispatch.
It runs on an amd64 (x86_64) Linux host with `docker`, the GitHub-hosted `ubuntu-24.04` runner among them, and needs no Go, no PostgreSQL, no secret and no image of the checkout's own commit.

Its three containers are copies `.github/ci-images.yaml` makes, named by digest, each with `--cpus` and `--memory` inline and `--rm`, and each mounts the checkout read-only:
alpine 3.24.4, the tar stage's base, compiles `packages/daemon/docker/tar/openat2-enosys.c` statically into the run's work directory, the one mount a container may write;
ubuntu 26.04 and debian trixie-slim mount that directory read-only, and run every check but `--imports` as uid 1000 through `setpriv`.

|check|what it holds|
|:---|:---|
|`prerequisites`|an amd64 host and `docker`; an evidence directory that holds no file the verdict reads; the pin, the three `ARG TAR_` lines of `worker.Dockerfile`, each once, read by `lib/tar-pin-verdict.sh`'s `tar_pin_parse`|
|`wrapper`|alpine 3.24.4 compiles `openat2-enosys` with `gcc -static`, the ENOSYS profile every check of the image's tar runs under|
|`ubuntu-apt`|ubuntu 26.04 turns `deb-src` on and runs `apt-get update -o Acquire::Retries=3`, which checks each `InRelease` against the image's archive keyring, then prints `apt-get indextargets --format '$(SUITE) $(COMPONENT) $(FILENAME)' 'Identifier: Sources'`|
|`index`|the `Package: tar` stanzas of the `resolute-security main` and `resolute-updates main` Sources files those lines name, printed with `/usr/lib/apt/apt-helper cat-file`, and, for each pocket, the answer of the container's `dpkg --compare-versions`: the newest version, and how it stands to the pin|
|`ubuntu-tar`|ubuntu 26.04 upgrades its stock tar from the archive and installs `binutils`, and prints both versions and `apt-cache policy tar`; then `tar-check.sh --imports /usr/bin/tar` (`ubuntu-imports`), and `tar-check.sh` with `openat2` answering (`ubuntu-kernel`) and under `openat2-enosys` (`ubuntu-enosys`)|
|`debian-tar`|debian trixie-slim upgrades its stock tar from trixie, trixie-updates and trixie-security, and prints `dpkg-query -W tar` and `apt-cache policy tar`; then `tar-check.sh` with `openat2` answering (`debian-kernel`) and under `openat2-enosys` (`debian-enosys`)|
|`verdict`|`lib/tar-pin-verdict.sh`'s `tar_pin_verdict`, on the files the steps above wrote to the evidence directory: the pin against the `resolute-security main` stanzas, and both controls|

A control's exit status fails no step: the verdict reads each run's `tar-check:` lines and status, and judges each by its whole shape, so that a broken harness, such as a lost compressor, a filter that did not apply or an apt failure, fails the run rather than passing it.
Debian's control holds when `debian-kernel` and `debian-enosys` pass every case but `jail-rel` and `jail-abs`, which escape.
Ubuntu's holds when `--imports` refuses Ubuntu's tar, which calls glibc's `openat2`, `ubuntu-kernel` passes every case, and `ubuntu-enosys` makes both archives and fails every other case.
The verdict judges every part, and a run prints each failure it finds:

|the run finds|it prints, and exits|
|:---|:---|
|the pin is the newest tar of `resolute-security main`, whose stanza gives the pin's two SHA-256s, and both controls hold|a `tar pin:` line for each part, and the version `resolute-updates main` holds as a fact, which moves no pin; exit 0|
|a newer tar in `resolute-security main`|the three `ARG` lines of the newest version, with the SHA-256s its stanza gives, to paste; exit 1|
|the pocket's newest tar is older than the pin|that the pocket does not hold the pinned version; exit 1|
|the pin's SHA-256 of a file differs from the stanza's|which file, with both values; exit 1|
|no `resolute-security main` line, no `Package: tar` stanza, or no SHA-256 line for a file|which read failed; exit 1|
|Debian's or Ubuntu's stock tar passes every case on both paths, and, for Ubuntu's, `--imports` too|that the custom tar can go for the Debian or the Ubuntu images; exit 1|
|a control run exited 3, since its probe did not answer as its path needs|that the control proves nothing, with the probe's answer; exit 1|
|any other shape of a control|that the control changed, with each run's lines, and which evidence files to read; exit 1|

Each failure is printed as its message, then as the annotation `::error title=tar pin::<message>`, so the job's failure names its cause in the run's summary among the nightly's other failures.
A step that fails before the verdict, such as an `apt-get update` that fails, prints its own message and annotation the same way.

The pin moves in one commit: paste the three lines a failed run prints over the three `ARG TAR_` lines of `worker.Dockerfile`, and a run of this proof at that branch then passes.
The same commit sets `ARG UBUNTU_SNAPSHOT` to that commit's UTC time, the Snapshot ID at which the tar stage's second address fetches the two files of the new version.
The tar stage's `sha256sum --check --strict` fails a commit that moves one of the three `ARG TAR_` lines without the other two.
`gh workflow run e2e.yaml --repo cybermonklabs/legion --ref main -f script=tar-pin` reads the pocket again at any time.

`lib/tar-pin-verdict.test.ts` holds the verdict to each of those rows, and holds `tar_pin_parse` to the real `worker.Dockerfile` and to the three lines a newer version prints, on fixtures of the script's reads under `lib/testdata/tar-pin/`, each with a header line that says how it was made;
it runs no container and no `dpkg`.
`TAR_PIN_EVIDENCE_DIR` (default a fresh directory under `TMPDIR`, or `/tmp`, kept and printed) keeps the transcript, the compile and apt logs, and every file the verdict reads, as the header of `lib/tar-pin-verdict.sh` names them.

## dispatch-claimant-delivery.sh

```sh
DATABASE_URL=postgres://<user>@127.0.0.1:<port>/<database>?sslmode=disable \
  [DISPATCH_BIN=<envoy-dispatch>] bash scripts/e2e/dispatch-claimant-delivery.sh     # → "dispatch claimant delivery e2e: PASS in <n>s", exit 0
```

Runs on any Linux host with `go`, `bun`, `curl`, `psql`, `openssl` and `python3` (for [`lib/loopback-dsn.py`](#libloopback-dsnpy)) — no Docker.
It proves `addClaimantRoute` (`packages/envoy/internal/dispatch/outbox/publisher.go`) on the wire:
the real `envoy-dispatch` publishes each event, and the run reads which `notifications.agent.*` topics carried its envelope, `dispatch-<event id>`.

Each item below names an input and its default, then what it means.

- `DATABASE_URL` — required

  a scratch PostgreSQL database with `pgvector` available, on `127.0.0.1`, `localhost` or `::1`: [`lib/loopback-dsn.py`](#libloopback-dsnpy) asks libpq which host the DSN names, and the run refuses every other answer.
  The run empties its `public` schema with [`lib/loopback-dsn.sh`](#libloopback-dsnsh)'s `empty_public_schema` before the server migrates it: every table, view, routine and type goes, and the extensions stay.
  It leaves what it wrote there for inspection

- `DISPATCH_BIN` — unset

  a prebuilt `envoy-dispatch` to run; unset, the script builds `./cmd/dispatch` from this checkout's `packages/envoy`

- `CLAIMANT_E2E_DISPATCH_PORT` — `19051`

  the server's port; refused when something already answers on it

- `CLAIMANT_E2E_ENVOY_PORT` — `19053`

  the fake Envoy listener's port; refused the same way

The script drops every inherited `DISPATCH_*`, `ENVOY_*` and `NATS_*` variable (and `PGHOSTADDR`, `PGSERVICE` and `PGSERVICEFILE`) before it starts anything, so a Legion pane's real listener, Dispatch and NATS credentials reach none of it.
It starts a NATS of its own (`internal/testnats/cmd/natsd`, JetStream on, on a port the kernel picks), the harness's fake Envoy listener (`packages/dispatch/e2e/fake-envoy.ts`, where the three sessions are registered live and P and C advertise `steer`, a mention's default mode), and the server with NATS on, dev sign-in, an insecure cookie and an agent token minted for the run, in an environment holding nothing else.
The server presents `packages/dispatch/e2e/fake-listener-account-token` as its identity at the fake listener, which checks no bearer, as `packages/dispatch/e2e/run-server.sh` does, since a Dispatch with no identity refuses every send before it calls the listener.
The driver, `dispatch-claimant-delivery.ts`, subscribes to `notifications.>` on that NATS, acts as the sessions P, C and Q with the agent token (each write naming its session as `actor`) and as one person through `GET /auth/_dev/signin`, finds each event's id in the issue's event log, waits up to 10 s for its envelope on the issue's own topic and 2 s more for its other destinations, and prints the agent topics that carried it.
The mention cases listen 15 s rather than 2 s:
while a mention's send is pending the outbox holds back the mentioned session's copy and re-checks the event on its 5 s tick.
Issue `CLM-1` is the person's, with a spec and no route, claimed by P.

Each item below names a case and how it is driven, then what the event's envelope must have reached for the case to pass.

- `case3-ask-answer` — C opens an ask on `CLM-1`; the person answers it

  exactly `agent.C` and `agent.P`.
  It also prints `claimant`, `route` and `route_holder` of `GET /api/v1/asks/{id}` and of the ask's Inbox row's thread (`absent` on a server that predates them)

- `case2-thread-reply` — the person comments on a passage of `CLM-1`'s spec, then replies in that thread, mentioning nobody

  `agent.P`, among any others

- `untargeted-message` — the person posts a message on `CLM-1` with no target

  exactly `agent.P`

- `targeted-message` — the person sends a message on `CLM-1` targeted at `session:Q`

  no `agent.P`

- `agent-comment` — C comments on `CLM-1`

  no `agent.P`

- `unclaimed-issue` — the person comments on `CLM-2`, which nobody claims and which has no route

  no agent topic at all

- `mention-delivered-claimant` — the person comments on `CLM-1` mentioning `session:P`; the fake listener takes the send.
  It prints the payload's mentions (`session:P→P`), the sends the listener took and the comment's delivery rows from `GET /api/v1/comments/{id}`

  no `agent.P` within 15 s (the mention is P's one copy), and the delivery row `sent`

- `mention-failed-claimant` — the same, with the fake listener answering every send to P 404 while its registry read still finds P, so the mention resolves to P and its send fails

  `agent.P` within 15 s, and the delivery row `failed`

- `mention-failed-follower` — C opens an ask on `CLM-3`, which nobody claims, so C only follows it;
  the person replies in the ask mentioning `session:C`, and the fake listener answers every send to C 404.
  It prints the ask's `claimant`, `route` and `route_holder`

  `agent.C` within 15 s, and the delivery row `failed`

Each mention case fails when the comment.created payload's mention does not carry the mentioned session's `session_id`:
the cases are about a mention that resolved, whatever its send did.
A comment answers its mention attempts `pending` and its sender settles them after the response, so each mention case reads the comment's delivery rows once none is `pending`, and fails when one still is 10 s after the 201 (two of the listener client's 5 s windows).

Every case runs and prints `== <case>`, what it read, and `ok <case>` or `FAIL <case>: <why>`; a summary follows, and any FAIL exits 1.
The work directory, under `TMPDIR`, holds the binaries and the logs of natsd, the fake listener and the server:
removed when the run passes, kept (without the binaries) and printed when it fails.
Every process the run started is stopped on any exit.

**Negative control.**
Built from the pull request's base commit, `81a3b5ef7b47`, which has no claimant route, the same run must fail the three cases the claimant route adds and `mention-failed-claimant`, and pass the rest.
`mention-failed-follower` passes there by design: the base always sent the follower its copy, mentioned or not, and the case proves that behaviour is kept.
A binary built from the pull request's earlier head `15e414ed9b6b`, which skipped a mentioned session's copy as soon as the mention resolved, fails both `mention-failed-claimant` and `mention-failed-follower`.
Neither serves `route_holder`, printed `absent` there:

```sh
mkdir -p "$TMPDIR/base-src"
git --git-dir=<the checkout's git directory> archive <base commit> packages/envoy | tar -x -C "$TMPDIR/base-src"
go -C "$TMPDIR/base-src/packages/envoy" build -o "$TMPDIR/envoy-dispatch-base" ./cmd/dispatch
DATABASE_URL=… DISPATCH_BIN="$TMPDIR/envoy-dispatch-base" bash scripts/e2e/dispatch-claimant-delivery.sh
# → FAIL case3-ask-answer (agent.C alone), FAIL case2-thread-reply, FAIL untargeted-message and
#   FAIL mention-failed-claimant (no agent topic), ok for the other five, exit 1
# Built the same way from 15e414ed9b6b:
# → FAIL mention-failed-claimant and FAIL mention-failed-follower (no agent topic), ok for the
#   other seven, exit 1
```

## dispatch-served-addresses.sh

```sh
LEGION_TEST_PG_DSN=postgres://<user>@127.0.0.1:<port>/<database>?sslmode=disable \
  [DISPATCH_BIN=<envoy-dispatch>] [BASE_BIN=<envoy-dispatch>] [BASE_COMMIT=<commit>] \
  [ISSUER_BIN=<dev-oidc-issuer>] [DISPATCH_CLI=<bin/dispatch.ts>] \
  bash scripts/e2e/dispatch-served-addresses.sh
# → "dispatch served addresses e2e: PASS in <n>s: <n> subtests passed", exit 0
```

Runs on any Linux host with `go`, `bun` and this repository's `node_modules`, `python3` (for [`lib/loopback-dsn.py`](#libloopback-dsnpy)), and `git` and `tar` where it builds the base commit — no Docker.
It is the live proof of INFRA-5491's checks `c-l-served`, `c-l-record`, `c-l-proxy`, the API half of `c-l-refs` and `c-l-cli` (Verification v16):
it builds the binaries and runs `TestServedAddressesLive` and `TestTrustedProxyLive` of `packages/envoy/cmd/dispatch/served_addresses_e2e_test.go` (build tag `e2e`), each of whose subtests is one step of one check and is named after it.

Each item below names an input and its default, then what it means.

- `LEGION_TEST_PG_DSN` — required

  a PostgreSQL server on `127.0.0.1`, `localhost` or `::1`: [`lib/loopback-dsn.py`](#libloopback-dsnpy) asks libpq which host the DSN names, and the run refuses every other answer.
  The tests make a database of their own there for each server they start, copied from a template they migrate, as every Postgres-backed Dispatch test does (`storetest.Open`), and drop them when they end

- `DISPATCH_BIN` — unset

  the `envoy-dispatch` every server runs but the base one of `c-l-served` (6); unset, the script builds `./cmd/dispatch` from this checkout's `packages/envoy`

- `BASE_BIN` — unset

  the base commit's `envoy-dispatch`, whose answers to `c-l-served` (1) to (4) this build's with no served or former list must equal (`c-l-served` (6)); unset, the script builds it from `BASE_COMMIT`'s tree, which it takes with `git archive` into its work directory, so the checkout is never touched

- `BASE_COMMIT` — the script's `BASE_COMMIT` default

  the commit that build is built from when `BASE_BIN` is unset: the commit of `main` that the branch's latest merge of `main` took, which must be in this checkout's history.
  A later merge of `main` into the branch moves it: the script's header says how

- `ISSUER_BIN` — unset

  `dev-oidc-issuer`; unset, the script builds `./cmd/dev-oidc-issuer`

- `DISPATCH_CLI` — unset

  the `bin/dispatch.ts` that `c-l-cli` runs with Bun, in a tree whose dependencies are installed; unset, this checkout's `packages/envoy-client/bin/dispatch.ts`

The script drops every inherited `DISPATCH_*`, `ENVOY_*`, `NATS_*` and `SERVED_ADDRESSES_E2E_*` variable (and `PGHOSTADDR`, `PGSERVICE` and `PGSERVICEFILE`) before it starts anything, and hands the tests their inputs as `SERVED_ADDRESSES_E2E_*` with `DISPATCH_TEST_DATABASE_URL`.
Every server runs with nothing of the caller's environment or home (`startDispatchProcessWith`), cookie identity, `DISPATCH_SERVER_URL=https://a.example.test`, the sign-in through `dev-oidc-issuer` and never the dev sign-in route, and the stub broker of `internal/ciphertoken/ciphertokentest` as its secrets broker (`DISPATCH_AGENT_SECRETS_URL`, an account token file).
The issuer signs `ada@example.test` in at every authorization as a member of the sign-in pool group the servers admit (`--sign-in-as`, `--sign-in-group`, `DISPATCH_SIGNIN_GROUP`), since Dispatch takes a Workspace domain from Google's own issuer alone.
The server of the checks adds `DISPATCH_SERVED_ORIGINS=https://b.example.test` and `DISPATCH_FORMER_ORIGINS=https://old.example.test`.
The issuer serves two clients, each with its one callback, since it registers one per client id:
the one whose callback is `https://b.example.test/auth/callback`, which the server of the checks signs in through, and the canonical address's, which only the two servers of `c-l-served` (6) sign in through.
Each server stands behind a TLS front door of its own:
one listener on 127.0.0.1 with one certificate, from a CA the test makes in memory, for `a`, `b`, `old` and `other.example.test`, and an `httputil.ReverseProxy` that keeps the `Host`, passes on what the caller wrote, dials the process from 127.0.0.1 and writes `X-Forwarded-For` as Google's internal Application Load Balancer does:
what the caller wrote, then the caller's address, then `10.128.0.99` for the forwarding rule, in one line.
The test's callers resolve every example host to the front door with a dialer, trust the CA, and connect from 127.0.0.7 and 127.0.0.8, which Linux's loopback holds;
a request to a `Host` written another way (`B.EXAMPLE.TEST`, `b.example.test.`, `b.example.test:443`, `b.example.test:8443`) is sent to the front door under that `Host`, which the front door hands on as written;
a caller inside the cluster reaches the process itself under `Host: dispatch.test-ns.svc.cluster.local:8766`.
The issues, the document and the comment of `c-l-refs` and `c-l-cli` are written, and the `dispatch` command runs, as an agent session on the shared agent token every test server takes (`DISPATCH_AGENT_TOKEN`);
their project names the person `c-l-record` signed in as its default assignee, which a project needs when its creator acts for no person.
The command reaches the example hosts through an HTTP CONNECT proxy the test serves (`HTTPS_PROXY`, which Bun's `fetch` honours, since a pod's `/etc/hosts` is not writable), and trusts the CA through `NODE_EXTRA_CA_CERTS`, a file in a directory of its own.
Every log line a check reads is the process's own output.

Each item below names a subtest, then what it requires.

- `c-l-record …` — one `GET /auth/whoami` to each Host (`a`, `b`, `B.EXAMPLE.TEST`, `b.example.test.`, `b.example.test:443`, `b.example.test:8443`, `old`, `other` and the cluster's), then a browser sign-in at `b`

  each `dispatch: request` line names its request's `Host` as the request wrote it;
  the callback's line names the person, `host=b.example.test`, the browser's user agent and 302, and it is the one line written while the callback was served that names the person

- `c-l-served (3) …` — `GET /auth/start` at Host `b`, the issuer's authorization of the `redirect_uri` it names, and the callback

  `redirect_uri` `https://b.example.test/auth/callback`, and a session cookie `dsession` with no `Domain`

- `the runtime read …` — `GET /auth/whoami` at `b` with that cookie

  `origins` the canonical, the served and the former address, the list the page reads

- `c-l-served (1) …` — a cookie write (`POST /api/v1/me/agent-tokens` with the session cookie) with Origin `b` to Host `b`, Origin `a` to Host `a`, and Origin `b` to Host `B.EXAMPLE.TEST`, `b.example.test.` and `b.example.test:443`

  201 each

- `c-l-served (2) …` — Origin `a` to Host `b`, Origin `b` with `X-Forwarded-Host: b.example.test` to Host `a`, and Origin `b` to Host `b.example.test:8443`

  403 `ORIGIN_REFUSED` each

- `c-l-served (4) …` — broker-token requests: a proof at `b` to Host `b`, the same proof again, a proof at `b` with the request's path to the cluster's Host, and a proof at `other` to Host `b`

  200, 401 `BROKER_TOKEN_PROOF_INVALID`, 200 and 401 `BROKER_TOKEN_PROOF_INVALID`

- `c-l-served (4b) …` — a second server with the checks' settings and `DISPATCH_PROOF_ORIGINS=http://dispatch.test-ns.svc.cluster.local:8766`: to the cluster's Host, a proof at that origin and a proof at `b`

  200 each

- `c-l-served (7) …` — at Host `old`: `GET /auth/start`, `GET /auth/callback`, and cookie writes with Origin `old`, with Origin `a`, and with no Origin and `Sec-Fetch-Site: same-origin`; then a document socket (`/ws/doc/<artifact>`) with the session cookie and Origin `old` at Host `old`, with and without an `Authorization` header beside the cookie, beside the same socket at Host `b`

  404, 404, and 403 `ORIGIN_REFUSED` for each write; the socket at `b` is granted read-write and neither socket at `old` is

- `c-l-refs …` — a document and a comment that hold links to four issues, at `a`, `b`, `old` and `other`;
  `GET /api/v1/references?from=` the document, before and after `envoy-dispatch rebuild-refs` run beside the server with its settings, `?to=` each link, and `?from=` the comment;
  cookie writes with Origin `old` to Hosts `old` and `b`, and broker-token proofs at `old` to Hosts `old` and `b`

  the links at `a`, `b` and `old` are references in each read and the link at `other` is none (`?to=` it is 400 `INVALID_REFERENCE`);
  each write is 403 `ORIGIN_REFUSED` and each proof 401 `BROKER_TOKEN_PROOF_INVALID`

- `c-l-cli …` — `dispatch read --ref` on one issue's page at `old`, at `b` and at `other`, from the command with `DISPATCH_URL=https://a.example.test` and then `https://b.example.test`

  the links at `old` and `b` read as the issue, and the link at `other` is refused (exit 2, `ref must be a valid dispatch:// reference`), from either configuration

- `c-l-served (5) …` — four starts: two served addresses on one host, a served address with a path, a former address on `b`'s host, and a former address `DISPATCH_PROOF_ORIGINS` also lists

  each exits non-zero before it serves, its refusal naming the setting and the entry

- `c-l-served (6) …` — `c-l-served` (1) to (4) against this build with no served or former list and against the base commit's build, each signed in at the canonical address

  every answer of the one equal to the other's

- `c-l-proxy (1) …` — on the server of the checks with `DISPATCH_TRUSTED_PROXY_RANGES=127.0.0.1/32`, a request from 127.0.0.7 through the front door whose caller writes `X-Forwarded-For: 198.51.100.66`

  its line's `address` 127.0.0.7

- `c-l-proxy (2) …` — from 127.0.0.7 through the front door, distinct tokens the broker never issued, as fast as the test sends them and at most 200, until one is answered 429 `BROKER_TOKEN_RATE_LIMITED`;
  then at once a valid token from 127.0.0.8 that no request had presented

  the 429 within the 200, then 200 for 127.0.0.8, the two lines naming 127.0.0.7 and 127.0.0.8

- `c-l-proxy (3) …` — two more servers, with the setting unset and with `192.0.2.0/24`, each sent from 127.0.0.1 directly `X-Forwarded-For: 198.51.100.66`, and a request on the previous shared agent token whose `X-Forwarded-For` is `198.51.100.8, 198.51.100.66`

  every request line's `address` and the previous-token line's 198.51.100.66, the rightmost entry

- `c-l-proxy (4) …` — from 127.0.0.1 directly to the first server, two `X-Forwarded-For` lines (198.51.100.8, then 198.51.100.66) and the single entry 198.51.100.8, each sent once more than a broker-token bucket holds with a token the broker never issued, then a token keyed on 198.51.100.8

  400 `FORWARDED_FOR_INVALID` each, a line naming route `refused`, `address` 127.0.0.1 and 400, no call to the broker, and then 401 `BROKER_TOKEN_NOT_ACTIVE`, since no refusal spent a bucket keyed on 198.51.100.8

- `c-l-proxy (5) …` — four starts, each with one `DISPATCH_TRUSTED_PROXY_RANGES` alone: `10.0.0.1/8`, `0.0.0.0/0`, `::/0` and `not-a-cidr`

  each exits non-zero before it serves, its refusal naming the setting and the entry

The last line is the verdict, read from the tests' own `--- PASS`, `--- FAIL` and `--- SKIP` lines rather than from go test's exit status alone:
PASS with the count of subtests passed, or FAIL naming every subtest that failed and every one skipped, since a skipped subtest is a step the run did not prove, and a run whose two tests did not each print their own `--- PASS` line, which [`lib/go-tests-passed.sh`](#libgo-tests-passedsh) reads, fails, naming each that printed none.
The work directory, under `TMPDIR`, holds the binaries, the base tree, the tests' temporary files and go test's output (`go-test.log`):
removed when the run passes, kept without the binaries and the base tree, and printed, when it fails.

**Negative control.**
Each run flips one input to a build of `d871b84a1739ae79852f93b22ccc839883846d89`, a commit of main from before Dispatch served a list of addresses, whose tree and build sit outside the checkout.
It is not the script's `BASE_COMMIT` default, which already serves them.
That commit's `envoy-dispatch` as `DISPATCH_BIN` reads neither list, logs no `host` and reads no `DISPATCH_TRUSTED_PROXY_RANGES`, so it fails every subtest that holds a served or a former address, the `host` field or the proxy's client:
the request lines name no `host`; the start at `b` names the canonical callback, which the issuer's client for `b` refuses, so no sign-in at `b` completes and each subtest that writes with its cookie or needs its person fails on it, `c-l-cli` among them; the proofs at `b` are refused in (4) and (4b), where the proof at the `DISPATCH_PROOF_ORIGINS` origin, which the base reads, is still taken;
each of the eight starts of `c-l-served` (5) and `c-l-proxy` (5) still serves after 30 s; `c-l-proxy` (1) and (2) key both callers on `10.128.0.99`, and the refusals of (4) reach the broker.
`c-l-served (6)` holds that build equal to itself there (the command names it as `BASE_BIN` too), and `c-l-proxy (3)` passes by design: it proves that a peer in no range keeps the rule that build already has.
That commit's `dispatch` command as `DISPATCH_CLI`, against this build's server, refuses the links at `old` and `b` with `DISPATCH_URL=https://a.example.test` and the link at `old` with `https://b.example.test`, reads only the link at its own address, and so fails `c-l-cli` alone.
The test of `auth.ForwardedAddress` for a peer outside every range that fails with the range check removed is the unit control of `c-l-proxy`, `TestAPeerOutsideEveryRangeKeepsTheRightmostEntry`, not this script's.

```sh
base=$(mktemp -d "$TMPDIR/served-addresses-base.XXXXXX")
git -C <the checkout> archive d871b84a1739ae79852f93b22ccc839883846d89 | tar -x -C "$base"
go -C "$base/packages/envoy" build -o "$base/envoy-dispatch" ./cmd/dispatch
(cd "$base" && bun install --frozen-lockfile --ignore-scripts)
LEGION_TEST_PG_DSN=… DISPATCH_BIN="$base/envoy-dispatch" BASE_BIN="$base/envoy-dispatch" \
  bash scripts/e2e/dispatch-served-addresses.sh
# → FAIL naming c-l-record, c-l-served (1), (2), (3), (4), (4b), (5) and its four starts, and both
#   steps of (7), the runtime read, c-l-refs, c-l-cli, c-l-proxy (1), (2), (4), and (5) and its four
#   starts; c-l-served (6) and c-l-proxy (3) pass, exit 1
LEGION_TEST_PG_DSN=… DISPATCH_CLI="$base/packages/envoy-client/bin/dispatch.ts" \
  bash scripts/e2e/dispatch-served-addresses.sh
# → FAIL naming c-l-cli alone (old and b refused from a, old refused from b), exit 1
```

## verification-results.sh

```sh
DATABASE_URL=postgres://<user>@127.0.0.1:<port>/<database>?sslmode=disable \
  [DISPATCH_BIN=<envoy-dispatch>] [VERIFICATION_RESULTS_E2E_DISPATCH_CLI=<bin/dispatch.ts>] \
  bash scripts/e2e/verification-results.sh     # → "verification results e2e: PASS in <n>s", exit 0
```

Runs on any Linux host with `go`, `bun`, `curl`, `psql`, `openssl` and `python3` (for [`lib/loopback-dsn.py`](#libloopback-dsnpy)) — no Docker.
It proves `comparisonReader` (`packages/envoy/internal/dispatch/api/results_comparison.go`) and `recordPullRequestHead` (`packages/envoy/internal/dispatch/delivery/pull_request_heads.go`) on the wire:
the real `envoy-dispatch` records each result and says where its commit stands against the commits and branches its check compares with, and the head a `before_merge` result is compared with moves only because a pull-request event reached the bus.
Two of its cases prove the rest of that answer:
the bases each check names, read through the `dispatch results` command as well as through the API, and the attribution that decides which issue a pull request's head answers for (`packages/envoy/internal/dispatch/delivery/attribution.go`), the reconcile's re-judging of a stored row included.
Three more cases prove the `dispatch` command itself (`parseCommand` in `packages/envoy-client/src/dispatch-command.ts`).
It refuses a bare `-` given to any text flag its help lists, except `dispatch artifact --path`, whose value names a local file.
It keeps every other value of a text flag byte for byte.

Each item below names an input and its default, then what it means.

- `DATABASE_URL` — required

  a scratch PostgreSQL database with `pgvector` available, on `127.0.0.1`, `localhost` or `::1`: [`lib/loopback-dsn.py`](#libloopback-dsnpy) asks libpq which host the DSN names, and the run refuses every other answer.
  The run empties its `public` schema with [`lib/loopback-dsn.sh`](#libloopback-dsnsh)'s `empty_public_schema` before the server migrates it: every table, view, routine and type goes, and the extensions stay.
  In a Legion pod, a database that `createdb` makes on the server `LEGION_TEST_PG_DSN` names holds `vector`, so it serves.
  The run leaves what it wrote there for inspection.
  The driver reads it too, as `VERIFICATION_RESULTS_E2E_DATABASE_URL`, for the one fixture no route of Dispatch can write: a stored pull request row of the attribution rule before this build's, since every write of this build stamps the rule it judges by

- `DISPATCH_BIN` — unset

  a prebuilt `envoy-dispatch` to run; unset, the script builds `./cmd/dispatch` from this checkout's `packages/envoy`

- `VERIFICATION_RESULTS_E2E_DISPATCH_CLI` — unset

  the `bin/dispatch.ts` the driver runs in place of this checkout's `packages/envoy-client/bin/dispatch.ts`.
  The script reads it before it drops the inherited variables, and refuses a value that is not a readable file.
  The script makes the path absolute, because `dash-refused` runs the command in another directory.
  A negative control names the command of another tree here, with no change to the checkout

- `VERIFICATION_RESULTS_E2E_DISPATCH_PORT` — `19061`

  the server's port; refused when something already answers on it

- `VERIFICATION_RESULTS_E2E_ENVOY_PORT` — `19063`

  the fake Envoy listener's port; refused the same way

- `VERIFICATION_RESULTS_E2E_GITHUB_PORT` — `19065`

  the fake GitHub's port; refused the same way, and the three must differ

The script drops every inherited `DISPATCH_*`, `ENVOY_*`, `NATS_*` and `FAKE_*` variable (and `PGHOSTADDR`, `PGSERVICE` and `PGSERVICEFILE`) before it starts anything, so a Legion pane's real listener, Dispatch and NATS credentials reach none of it.
It starts a NATS of its own (`internal/testnats/cmd/natsd`, JetStream on, on a port the kernel picks), the harness's fake Envoy listener (`packages/dispatch/e2e/fake-envoy.ts`), the harness's fake GitHub (`packages/dispatch/e2e/fake-github.ts`, which the server reads as `DISPATCH_GITHUB_API_BASE`), and the server with NATS on, dev sign-in, an insecure cookie, an agent token minted for the run and a throwaway RSA App key, in an environment holding nothing else.
The App key is what makes the delivery intake run at all, and every GitHub call it makes goes to the fake.
The server presents `packages/dispatch/e2e/fake-listener-account-token` as its identity at the fake listener, which checks no bearer, as `packages/dispatch/e2e/run-server.sh` does, since a Dispatch with no identity refuses every send before it calls the listener.
The server also runs its delivery reconcile every two seconds, and its first pass as it starts (`DISPATCH_TEST_HOOKS=1`, `DISPATCH_TEST_DELIVERY_RECONCILE_INTERVAL=2s`, `DISPATCH_TEST_RECONCILE_AT_START=1`), in place of the five minutes a deployment runs it at:
the attribution case waits for one pass to re-judge two stored rows.

The driver, `verification-results.ts`, acts as one session with the agent token (each write naming the session as `actor`) and as the person `alice` through `GET /auth/_dev/signin`.
It also runs the `dispatch` command as a process: the `bin/dispatch.ts` that `VERIFICATION_RESULTS_E2E_DISPATCH_CLI` names, else this checkout's `packages/envoy-client/bin/dispatch.ts`.
The setup line names the command the run uses.
Each run gets `DISPATCH_HOST=omp`, the run's own session, `DISPATCH_URL` and token, and a scratch `HOME`, and the driver gives it a stdin and a working directory when a step needs them.
The bases case reads two of its answers through the command, which is the surface a reviewer reads.
The three cases of a bare `-` drive the command for every step, and judge each step by its exit code and what it printed.
The driver's setup seeds the fake GitHub with two repositories — `acme/verification-live`, whose default branch `main` holds three of the run's commits, and `acme/verification-hidden`, which the installation lookup answers 404 for — sets each as a project's default repository, and waits for the delivery intake to bind its durable, which it does with no `delivery_settings` row; the durable's first bind starts at the stream's next message, so no case publishes an envelope before it.
`acme/verification-live`'s `commits` names every commit a case records at, since the record route asks GitHub whether the repository holds a result's commit and refuses one it does not; the one commit it names nowhere is what the refusal case drives.
`commit_pulls` is empty on purpose:
the record route's read-through asks GitHub which pull requests name a result's commit, so with no answer there the only thing that can teach Dispatch a head is the envelope a case publishes.
`pulls`, what GitHub answers about one pull request, is empty until the attribution case seeds the two its own stored rows name, since one reader alone reads it: the reconcile's refresh of a stored head row.
Each case after the first seeds the issue it drives, with a spec that marks one requirement and a Verification document holding that case's checks.
The seed then gives the run's session the tester role of that issue through `PUT /api/v1/issues/{key}/role-holders`, written as the Legion daemon of the issue's project (`legion-daemon:<PROJECT>`), which the server takes from the agent token because it runs without `DISPATCH_LEGION_STATUS_SCOPE` and its projects record no proven sessions.
Dispatch stores, as a result's role, the role its recording session holds on the issue it is recorded on, so every result the session records there is the tester's, whatever role the call names.
The probe issue of the first case gets no role: its one result is refused, so no role is stored, and a role-holders write in the setup would stop the negative control's run there, before the case it must fail at.

Each item below names a case and how it is driven, then what must hold for it to pass.

- `the-results-route-is-served` — a result naming a check a plain issue does not have

  `400 UNKNOWN_CHECK`, which is the run's first result write.
  A binary that serves no such route answers `404`, and the run stops there, since every later case records a result too

- `a2-record-and-read` — one result recorded against a `before_merge` check, then read back through `GET /api/v1/issues/{key}/results`

  exactly one result under that check, at the commit it was recorded at, with the verdict and the `observed` it carried, and the pull-request body line Dispatch printed for it

- `a4-a-push-moves-the-head` — the pull request's `opened` envelope on `notifications.github.acme.verification-live.pr.7`, a result at that head, then its `synchronize` envelope at a later head, and a result at the new one

  the first result at that head once the envelope has landed, a pass of the check standing from the tester, then the same result at none of the compared commits after the push and no pass standing — with no write of Dispatch's, the reads alone — and the result at the new head standing there again

- `a-fork-pull-request-is-no-basis` — the same pull request published twice, first with its head branch in `stranger/verification-live` and then with its head in `acme/verification-live`, with one result at that head

  the check comparing with nothing while the head is the fork's, for `no_pull_request_or_branch`, and the result standing at that head once the same pull request names a head of this repository

- `a5-a-closed-issue-takes-the-after-merge-result` — the issue closed, then a result for its `after_merge` check, a result for its `before_merge` check, and a document write

  the after-merge result recorded, and `409 ISSUE_CLOSED` for both the before-merge result and the document write

- `a10-a-default-branch-result-follows-the-branch` — one `default_branch` check with a result at a commit the fake's compare calls `behind` and another at a commit it calls `diverged`

  the first at the branch the check compares with, the second at another commit

- `a-result-at-a-commit-the-repository-does-not-hold-is-refused` — a result at a 40-hex commit the fake GitHub was seeded with nowhere, against a `before_merge` check of an issue that resolves to `acme/verification-live`

  `400 RESULT_COMMIT_UNKNOWN`, naming the whole commit and `acme/verification-live`, and no result under that check afterwards

- `an-unreadable-repository-answers-unknown` — a `default_branch` result and a `before_merge` result on an issue whose project's default repository is `acme/verification-hidden`

  both unknown, naming the unreadable repository, and whether a pass of either check stands unknown with them:
  Dispatch can reach no installation token for that repository, so it can say nothing about where either commit stands

- `k-compared-commit-the-bases-each-check-names` — one issue holding a `before_merge`, an `after_merge` and a `default_branch` check, with two open pull requests at the heads A and A2, a merged pull request whose base branch `release/old` the fake holds no commits for, and five results: one at A, one at A2, one at a commit that heads no pull request, and one for each branch check at a commit `main` carries.
  The run reads them through `dispatch results` with no `--at`, with `--at A` and with `--at B` (a commit no result is at), and through `GET /api/v1/issues/{key}/results` and `?at=`, then publishes the `synchronize` envelope that moves A to A3 and reads the first check again.
  Its last read is of an issue whose project's default repository is `acme/verification-hidden`

  the before-merge check naming the head of every pull request of the issue, open and merged, each with its number and the time Dispatch learned it.
  Each result stands at its own pull request's head, which is this case's control:
  a read that named one head alone would leave the result at A2 at another commit and fail here.
  The after-merge check names `release/old` and `main`, and its result stands at `main`, the branch that carries it, named;
  the default-branch check names `main` alone.
  With a commit named, to the command or to the API, every check of the issue compares with that commit and nothing else, the result at A2 reads at another commit, and a named commit no result is at leaves every result there.
  After the event the basis names A3 at the event's own update time, as the pull request's update time and not as a read.
  The unreadable repository is reported as that, with no pass standing, and never as nothing to compare with

- `k-attribution-what-decides-a-pull-request-issue` — five pull requests of one parent and its child: one on `legion/<child>` whose title and body name the parent first and the child second, one whose branch names no issue and whose body names one, one on `legion/<child>` whose URL a person linked to a third issue, one whose branch names no issue, whose title names one issue and whose URL a person linked to another, and two rows the driver stores credited to the parent under attribution rule 1, one open and one merged, which only the reconcile can re-judge

  the branch deciding the first, the body the second, and the person's link the third and the fourth, each row naming the source that decided it (`branch`, `title_body`, `external_link`).
  The child's result stands at its pull request's head, while the parent's check takes none of it and its result at that commit reads at another commit.
  The reconcile moves both stored rows from the parent to the child, the merged one included, and each move appends one `issue.pull_request_attribution_changed` on the parent and one on the child, naming the issue the pull request left, the issue it reached and the source.
  The controls are in the case:
  the second pull request is on a branch that names no issue, so the branch rule swallows no other source;
  the third is on the child's own branch, so the person's link stands above it;
  and the last envelope moves a head without moving its attribution, which appends no event, so an event marks a change and never a pass

- `dash-refused` — one issue with the `before_merge` check `k1`, and eight calls of the command, in order.
  Step 1 is the reported call, `dispatch result --issue <issue> --check k1 --role implementer --verdict pass --commit <commit> --run - --observed - --negative-control -`, with a here-document on stdin.
  Step 2 gives `--run=-` alone, and step 3 gives `--observed -` with `--dry-run`.
  Step 4 is `dispatch comment --issue <issue> --body -`, and step 5 is `dispatch message --issue <issue> --body -`.
  Step 6 is `dispatch issue --project VRF --title -`.
  Step 7 is the call the refusal of step 1 leads to: `--run-file <file A>`, `--observed-file -` with the here-document, and `--negative-control-file <file B>`.
  Step 8 is `dispatch artifact --issue <issue> --name dash.txt --path -`, in a directory that holds a file named `-`

  step 1 exits 2, prints exactly the first text of R1 of dispatch://INFRA-2618/spec and a line feed, and prints nothing on stderr.
  When step 1 exits 0, the failure names the `run`, `observed` and `negative_control` that `k1` then stores.
  Steps 2 to 5 each exit 2.
  Between the `was not called` line and the `- Example:` line, each prints exactly the one problem line for the flag it gives `-`, and none prints a `- Allowed flags:` line.
  Step 6 exits 2 and prints exactly the second text of that requirement and a line feed.
  The project holds as many issues after step 6 as before it, each count read over every page of `GET /api/v1/issues?project=VRF`.
  After step 6, the issue holds no result, no comment and no message.
  Step 7 exits 0, and `k1` then holds one result, whose `run`, `observed` and `negative_control` equal the bytes of file A, the here-document and file B.
  Step 8 exits 0, and version 1 of `dash.txt`, read through `GET /api/v1/issues/{key}/artifacts/dash-txt/versions/1`, holds the bytes of the file named `-`

- `dash-refused-every-flag` — `dispatch --help`, then `dispatch <command> --help` for each command it lists.
  For each `--X-file <path>` row whose `--X` the help lists with a value other than `<json>`, the case calls `dispatch <command> --X - --dry-run`.
  It leaves out `--path-file` of `dispatch artifact`, because `--path` names a local file to upload

  each call exits 2, and its output holds, as a whole line, the problem line that R1 gives for `--X`.
  The case reads the line as well as the exit code, because a dry run that lacks a required flag also exits 2.
  The case stops at the first call that fails, and names its command, its flag, its exit code and its output.
  It prints each command with the flags it called, then the two counts.
  It fails when it called fewer than 28 commands or fewer than 112 flags

- `values-kept` — one issue with three `before_merge` checks, and five steps.
  Step 1 records a result for the first check with `--run "go test ./internal/workflow/ -run 'AppendOnly|Line|StartWrittenOverAnOwedRow' -count=1"`, with `--observed-file -` fed the two lines `--- PASS: TestAppendOnly (0.00s)` and `ok`, and with `--negative-control "-run 'A|B' with the guard taken out: 2 tests fail"`.
  Step 2 records a result for the second check with `--observed='--- PASS: TestLine (0.00s)'`, and with `--negative-control-file` naming a file that holds the one character `-` and no line feed.
  Step 3 records a result for the third check with `--observed-file -` fed the one character `-` and no line feed, and with `--negative-control` set to the control step 1 sends, because the server refuses a `before_merge` pass that states none.
  Step 4 gives the third check `--observed '--- PASS: TestLine (0.00s)'`, the value as a word of its own.
  Step 5 reads `GET /api/v1/issues/{key}/results`

  steps 1 to 3 each exit 0.
  Step 4 exits 2 and prints the whole line `- --observed needs a value`, as the command did before this change.
  In step 5 each check holds one result.
  Each stored `run`, `observed` and `negative_control` equals byte for byte what its step gave, and the stdin text of step 1 keeps both its line feeds.
  A field that a step did not send reads as the empty string

Every case prints `== <case>`, what it read, and `ok <case>` or `FAIL <case>: <why>`; a summary follows, and any FAIL exits 1.
The work directory, under `TMPDIR`, holds the binaries and the logs of natsd, the two fakes and the server:
removed when the run passes, kept (without the binaries) and printed when it fails.
Every process the run started is stopped on any exit.

**Negative control.**
Built from the pull request's base commit, `cd99d1b266d7`, which serves no `POST /api/v1/issues/{key}/results`, the same run fails at `the-results-route-is-served` and stops there:

```sh
mkdir -p "$TMPDIR/base-src"
git --git-dir=<the checkout's git directory> archive <base commit> packages/envoy | tar -x -C "$TMPDIR/base-src"
go -C "$TMPDIR/base-src/packages/envoy" build -o "$TMPDIR/envoy-dispatch-base" ./cmd/dispatch
DATABASE_URL=… DISPATCH_BIN="$TMPDIR/envoy-dispatch-base" bash scripts/e2e/verification-results.sh
# → FAIL the-results-route-is-served: the record route answers 404 NOT_FOUND, no other case run,
#   exit 1
```

The three cases of a bare `-` take their negative controls from `VERIFICATION_RESULTS_E2E_DISPATCH_CLI`, so the checkout does not change.
For `dash-refused` and `dash-refused-every-flag`, the input names the command of a git worktree of the commit this change starts from:

```sh
git -C <checkout> worktree add --detach "$TMPDIR/<base tree>" <base commit>
(cd "$TMPDIR/<base tree>" && bun install --frozen-lockfile)
DATABASE_URL=… [DISPATCH_BIN=<envoy-dispatch>] \
  VERIFICATION_RESULTS_E2E_DISPATCH_CLI="$TMPDIR/<base tree>/packages/envoy-client/bin/dispatch.ts" \
  bash scripts/e2e/verification-results.sh
# → FAIL dash-refused: step 1: dispatch result … --run - --observed - --negative-control - exited 0,
#   want 2: k1 stores run "-", observed "-", negative_control "-"
# → FAIL dash-refused-every-flag: step <n>: dispatch <command> <flag> - --dry-run exited <code>,
#   want 2: its output holds no problem line for <flag>
#   exit 1
git -C <checkout> worktree remove --force "$TMPDIR/<base tree>"
```

For `values-kept`, the input names the command of a git worktree of this change's head, where the new rule refuses every value that starts with `-` and not the value `-` alone:

```sh
git -C <checkout> worktree add --detach "$TMPDIR/<head tree>" <head commit>
(cd "$TMPDIR/<head tree>" && bun install --frozen-lockfile)
# In "$TMPDIR/<head tree>/packages/envoy-client/src/dispatch-command.ts", the bare-`-` rule of
# parseCommand tests `value === STDIN`: change that test to `value.startsWith(STDIN)`.
DATABASE_URL=… [DISPATCH_BIN=<envoy-dispatch>] \
  VERIFICATION_RESULTS_E2E_DISPATCH_CLI="$TMPDIR/<head tree>/packages/envoy-client/bin/dispatch.ts" \
  bash scripts/e2e/verification-results.sh
# → FAIL values-kept: step 1: dispatch result … exited 2, want 0, and its stdout holds the problem
#   line for --negative-control
#   exit 1
git -C <checkout> worktree remove --force "$TMPDIR/<head tree>"
```

## child-adoption.sh

```sh
LEGION_TEST_PG_DSN=postgres://<user>@127.0.0.1:<port>/<database>?sslmode=disable \
  [LEGION_E2E_NATS_BIN=<nats-server>] bash scripts/e2e/child-adoption.sh     # → "child adoption e2e: PASS in <n>s", exit 0
```

Runs on any Linux host with `go`, `git`, `jj` 0.38 or later (the daemon's boot refuses to start without them), `awk` and `python3` (for [`lib/loopback-dsn.py`](#libloopback-dsnpy)) — no Docker, no cluster.
`LEGION_TEST_PG_DSN` is required and names the PostgreSQL the daemon migrates and runs on;
the script starts none, so CI's service, a devbox container and a pod's own embedded PostgreSQL all satisfy it on a loopback address.
The DSN's host must be loopback: `prerequisites` refuses one that is not with exit 2, before the driver is built and before the broker starts.
The broker is the run's own: the `nats-server` `LEGION_E2E_NATS_BIN` names, or the pinned `v2.15.1` the script installs with `go install` into a GOBIN of its own, started with JetStream on a port the kernel picks for it (`-p -1`, read back from its log) and stopped on any exit.
The four checks below are [`lib/live-daemon-proof.sh`](#liblive-daemon-proofsh)'s.

| check | what it holds |
| :--- | :--- |
| `prerequisites` | `LEGION_TEST_PG_DSN` is set (the DSN itself is not printed), `go`, `awk` and `python3` are on PATH, the DSN names a loopback host ([`lib/loopback-dsn.sh`](#libloopback-dsnsh)'s `require_loopback_dsn` reads it, and a host that is not `127.0.0.1`, `localhost` or `::1` ends the run with exit 2 before the driver is built), and a `nats-server` is named or installed |
| `broker` | that `nats-server`, with JetStream, listening on 127.0.0.1 and ready |
| `driver` | a test binary of `TestAQueuedRootUnderALiveTreeJoinsItLive` (`internal/daemon/child_adoption_live_test.go`, `-tags e2e`) |
| `proof` | the eleven steps below, each printing what it drove and what it read back between its own `== <name>` and `ok <name>` |

The driver boots the whole daemon through `run`, the function `legion start` calls, over that PostgreSQL and that broker, with an admission cap of 3 and a linger of eight seconds, and seeds three trees that hold every slot:
T, the live tree, in planning with its design gate approved, that approved version recorded as the one its planner and its architect took, and its architect's launch unfinished, which the boot relaunches and the driver registers over the daemon's own worker stream and routes;
X, a second root, until step 5 moves it to backlog;
and Y, a third root, until step 2 moves it to backlog.
The cap counts every issue the daemon has started, a child's first phase among them, so each queued root waits in `admission.waiting` while every slot is held, and each child a release adopts into T waits there for a slot of its own.
T holds no slot while a Dispatch child of it is open (dispatch://INFRA-3320 R9, R11): it stands in `awaiting_children` from the moment C joins it until step 4 moves C, its last open child, to backlog, and then comes back to `planning` on a slot (R12).
C keeps running until then because the daemon's copy of Dispatch never shows D or E under T: no event of their re-parent reaches it, and the stand-in answers the release's read at sequence 1, older than the event that put each in the copy, so with C gone first T would come back and take the freed slot ahead of the step's own child.
In step 1 C takes the slot T gives back as C joins it, and in step 2 D takes Y's, which a person frees; in each of steps 3 and 4, T's architect moves the child the step before started to backlog once its own child has joined T, and that child takes the slot; step 4 then moves its own child and C to backlog and T takes a slot, and step 5 frees X's slot, so steps 5 to 7 start their children on free slots and move each to backlog at the step's end; each of steps 9 to 11 first frees again the slot the root the step before slotted holds, by moving it to backlog.
Every issue the change acts on is recorded by the daemon from its own Dispatch envelopes on the `ENVOY_NOTIFICATIONS` stream;
each release is T's architect's own call, with a grant its registered session bought, and each move of a child to backlog is that architect's own status write, which the driver delivers as the write's Dispatch event with that session as its actor.
A step reads `GET /legion/v1/state` for `admission.waiting` and each issue's phase, generation, slot, architect and planner claim;
`POST /legion/v1/children/rerun` answering 409 `CHILD_RUNNING`, not 403 `ISSUE_OUTSIDE_TREE`, as the route-visible proof that a running issue is in T;
what the daemon wrote to the Dispatch stand-in; and, for tree membership, which no route shows, the daemon's own record of the issue in its PostgreSQL.
Step 4 also reads the outbox table, for the rows the old linger queued.
Each child a step reads back as running in T is in `planning` with its planner's claim, on a slot of its own and out of `admission.waiting`, and holds its own architect's claim, which the fake runtime was asked to launch: a child's first phase start starts its own architect beside the worker of its first step.
A child read back as waiting for a slot is `admitted` in `admission.waiting`, with no slot, no architect and no launch of one.
Each move of a child to backlog first drives T's architect's `POST /legion/v1/children/rerun` of it, which answers 409 `CHILD_RUNNING` with no write taken by the stand-in, then the event of that architect's own write of `backlog` (actor its registered session, the next sequence), and reads the child back at `done` with its slot freed.

| step | driven by | read back as |
| :--- | :--- | :--- |
| `queued-root-leaves-the-line` | C labelled todo with no parent, then its re-parent under T, each as a `notifications.dispatch.issue.…` envelope | C in `admission.waiting`; after its re-parent, recorded in T's tree; T, with C an open child of it, in `awaiting_children` with no slot (dispatch://INFRA-3320 R9, R11); C running in T on the slot T gave back, `admission.active` C, X and Y; over three seconds C keeping its slot and its architect's claim, out of the line and still recorded in T's tree; and a `child-status` notice on T's architect topic saying C joined T's tree from the admission queue |
| `release-adopts-from-todo` | D labelled todo; the stand-in alone shows it todo under T; T's architect's `POST /legion/v1/waves/release` of D; then Y moved to backlog by envelope, which frees its slot | 200, and as it answers, before any further envelope, D recorded in T's tree and waiting for a slot; no status write taken by the Dispatch stand-in; once Y's slot is free, D running in T |
| `release-adopts-from-backlog` | F labelled todo, then moved to backlog by envelope (it lingers); the stand-in alone shows it in backlog under T; the release of F; then the echo of the release's write (actor `legion-daemon:<project>`, status todo, the next sequence); then T's architect's backlog of D | 200, and as it answers F recorded in T's tree, at `done` in backlog with no linger, and the stand-in took the release's PATCH to `todo`; after the echo, F waiting for a slot in T; once D is in backlog, F running in T on D's slot |
| `release-adopts-infra-214-state` | E labelled todo, moved to backlog (it lingers), its label taken off and moved back to todo, each by envelope; the stand-in alone shows it todo under T; the release of E inside its linger; then T's architect's backlog of F; at the step's end, its backlog of E, then its backlog of C | E todo at `done` and out of the line before the release (INFRA-214's state); 200, E recorded in T's tree and waiting for a slot; once F is in backlog, E running in T on F's slot; past its old linger's deadline plus an outbox poll, the old `linger_close` row run and gone, E still in `planning` with its planner's claim at the generation the release gave it, no `tree_close` supervise row and no `workspace_remove` row of E queued after the release, and no suspension, release or tree cleanup of E asked of the fake runtime; once E and C are in backlog, T, with no child of it open, back in `planning` on a slot (dispatch://INFRA-3320 R12) |
| `held-under-an-unreleased-child` | P on the stand-in alone, backlog under T, never recorded; H labelled todo under P, by envelope; then X moved to backlog by envelope, which frees its slot; then the release of H; then T's architect's backlog of H | H recorded as a root of its own but not in `admission.waiting`, with no slot and no architect; once X's slot is free, over three seconds, `admission.active` T's alone of cap 3, nothing waiting, and H still with no slot and no architect; then 200, H recorded in T's tree under P, running in T; then H at `done` with no slot |
| `child-of-an-ancestry-held-root-waits-with-it` | P3 on the stand-in alone, backlog under T, never recorded; H3 labelled todo under P3, then K3 labelled todo under H3, each by envelope; then the release of K3 alone; then the release of H3; then T's architect's backlog of K3; then its backlog of H3 | H3 recorded as a root of its own, T on the Dispatch chain it records; K3 recorded in H3's tree under H3; over three seconds, with two slots standing free (`admission.active` T's alone of cap 3), H3 and K3 each out of `admission.waiting`, with no slot, no architect and no launch of one; the release of K3 409 `CHILD_IN_OTHER_TREE` whose message names K3 and H3, K3's record as it was (H3's tree, parent, phase, status, generation, sequence) and no status write taken by the Dispatch stand-in; then the release of H3 200, and as it answers H3 and K3 both recorded in T's tree, H3 under P3 and K3 under H3; K3 running in T on a free slot while H3, waiting for its open child, stands `admitted` out of `admission.waiting` with no slot and no architect; once K3 is in backlog, H3 running in T on a slot of its own |
| `ancestry-held-past-a-parked-root-on-its-chain` | Q6 seeded as a root of its own in backlog (phase `done`, no parent recorded), shown on the stand-in backlog under T; P6 on the stand-in alone, backlog under Q6, never recorded; R6 labelled todo under P6, by envelope; then the release of R6; then T's architect's backlog of R6 | Q6 recorded in its own tree; over three seconds, with two slots standing free (`admission.active` T's alone of cap 3), R6 not in `admission.waiting`, with no slot, no architect and no launch of one; R6 recorded as a root of its own, T on the Dispatch chain it records, past Q6; then 200, and as it answers R6 recorded in T's tree under P6, then running in T; then R6 at `done` with no slot |
| `ancestry-held-root-queues-once-its-parent-leaves` | P2 on the stand-in alone, backlog under T, never recorded; H2 labelled todo under P2, by envelope; then P2 moved to no parent, on the stand-in and by P2's own envelope (status backlog, no parent, unlabelled) | H2 recorded as a root of its own, T on the Dispatch chain it records; over three seconds, with two slots standing free (`admission.active` T's alone of cap 3), H2 not in `admission.waiting`, with no slot, no architect and no launch of one; after P2's envelope, within the bounded wait, H2 holding one of those slots with its architect's claim, the fake runtime asked to launch H2's architect, H2 in `admission.active` and out of `admission.waiting`, recorded in its own tree with T on no chain it records, and P2 still unrecorded |
| `a-root-that-ran-keeps-queueing` | H2 moved to backlog by envelope, which frees its slot; a tree lifecycle seeded under R's key, as R's own run would have left it, R never recorded; P4 on the stand-in alone, backlog under T, never recorded; R labelled todo under P4, by envelope | H2 with no slot; within the bounded wait, R holding a free slot with its architect's claim, the fake runtime asked to launch R's architect, R in `admission.active` and out of `admission.waiting`, recorded in its own tree with T on no chain it records: not held under T, whose release would refuse it |
| `ancestry-held-root-queues-once-a-recorded-ancestor-leaves` | R moved to backlog by envelope, which frees its slot; Q seeded as T's child in backlog (phase `done`), shown on the stand-in backlog under T; P5 on the stand-in alone, backlog under Q, never recorded; H5 labelled todo under P5, by envelope; then Q moved to no parent, on the stand-in and by Q's own envelope (status backlog, no parent, unlabelled) | R with no slot; Q recorded in T's tree; H5 recorded as a root of its own, T on the Dispatch chain it records, through Q; over three seconds, with two slots free, H5 not in `admission.waiting`, with no slot, no architect and no launch of one; after Q's envelope, within the bounded wait, H5 holding one of those slots with its architect's claim, the fake runtime asked to launch H5's architect, H5 in `admission.active` and out of `admission.waiting`, recorded in its own tree with T on no chain it records, and P5 still unrecorded |
| `release-refuses` | H5 moved to backlog by envelope, which frees its slot; U seeded as a second live tree in a free slot, with G recorded as its child in backlog; the stand-in shows G in backlog under T; the release of G | H5 with no slot; 409 `CHILD_IN_OTHER_TREE` whose message names G and U; G's record as it was (U's tree, parent, phase, status, generation, sequence); no status write taken by the Dispatch stand-in |

What the proof stands in for lies outside the change:
the broker is a native `nats-server`, Dispatch is the board the whole-daemon drivers share (`liveDispatch`, in `internal/daemon/dispatch_board_test.go`), which holds each issue's status, parent and labels, answers the issue reads the release and the event preparation make, 404s an issue it does not hold, lists no issues at boot and records every write the daemon makes, Envoy's listener is the package's `noticeListener`, GitHub knows each repository's default branch, takes each issue branch the workflow creates and knows no pull request, the two Apps' tokens are placeholders, and no agent runs:
each claim is launched by the package's fake runtime, which provisions each claim's workspace in its own pod, so no host clone is made.
T, X, Y, step 7's Q6, step 9's tree lifecycle under R, step 10's Q and step 11's U and G are seeded through the store, as every daemon test seeds its fixture, and each seed is printed as one.
The configuration load, the store and its migrations, the HTTP API, the claim supervision, `openWorkflow`, the JetStream consumers and the outbox lanes are the real ones.
`CHILD_ADOPTION_EVIDENCE_DIR` (default a fresh directory under `TMPDIR`, kept and printed) keeps the transcript, the `nats-server`'s log and the daemon's own, which the driver writes through `LEGION_E2E_DAEMON_LOG`.

## sub-architect.sh

```sh
LEGION_TEST_PG_DSN=postgres://<user>@127.0.0.1:<port>/<database>?sslmode=disable \
  [LEGION_E2E_NATS_BIN=<nats-server>] bash scripts/e2e/sub-architect.sh     # → "sub architect e2e: PASS in <n>s", exit 0
```

dispatch://INFRA-3915's live proof that every child that starts runs under an architect of its own.
Runs on any Linux host with `go`, `awk` and `python3` (for [`lib/loopback-dsn.py`](#libloopback-dsnpy)) — no Docker, no cluster, no agent — so a Legion pod, CI and a devbox all run it.
`LEGION_TEST_PG_DSN` is required and names the PostgreSQL the daemon migrates and runs on;
the script starts none.
The DSN's host must be loopback: `prerequisites` refuses one that is not with exit 2, before the driver is built and before the broker starts.
The broker is the run's own: the `nats-server` `LEGION_E2E_NATS_BIN` names, or the pinned `v2.15.1` the script installs with `go install` into a GOBIN of its own, started with JetStream on a port the kernel picks for it (`-p -1`, read back from its log) and stopped on any exit.
A run took 60 s in a Legion worker pod, 53 s of it building the driver and 7 s the proof's seven steps.
The four checks below are [`lib/live-daemon-proof.sh`](#liblive-daemon-proofsh)'s, the run `child-adoption.sh` makes too.

| check | what it holds |
| :--- | :--- |
| `prerequisites` | `LEGION_TEST_PG_DSN` is set (the DSN itself is not printed), `go`, `awk` and `python3` are on PATH, the DSN names a loopback host ([`lib/loopback-dsn.sh`](#libloopback-dsnsh)'s `require_loopback_dsn` reads it, and a host that is not `127.0.0.1`, `localhost` or `::1` ends the run with exit 2 before the driver is built), and a `nats-server` is named or installed |
| `broker` | that `nats-server`, with JetStream, listening on 127.0.0.1 and ready |
| `driver` | a test binary of `TestEveryChildThatStartsRunsUnderItsOwnArchitectLive` (`internal/daemon/sub_architect_live_test.go`, `-tags e2e`) |
| `proof` | the seven steps below, each printing what it drove and what it read back between its own `== <name>` and `ok <name>` |

The driver boots the whole daemon through `run`, the function `legion start` calls, over that PostgreSQL and that broker, with an admission cap of 6, a slot for the root and one for each of the five children the proof starts, and seeds one live tree:
T, in planning with its design gate approved and its architect's launch unfinished, which the boot relaunches and the driver registers over the daemon's own worker stream and routes.
Every child is recorded by the daemon from its own Dispatch envelopes on the `ENVOY_NOTIFICATIONS` stream.
Each claim a step plays is registered, readied and answered over the daemon's own routes and worker stream, as a pane's shim and its agent do;
each release, rerun and completion is that claim's own call, with a grant its registered session bought, and each status write of an architect in Dispatch is that write's `issue.updated` envelope, with the architect's registered session as its actor.
The stand-in answers a status write with no sequence, so the route leaves the record to the write's own event, which the driver then delivers (actor `legion-daemon:<project>`, the next sequence).
A step reads `GET /legion/v1/state` for each issue's phase, generation, slot and `architect` entry;
the operator's claim listing for a claim's state, session and budgets;
the notices the listener stand-in took on each architect's role topic, decoded as the daemon wrote them;
what the daemon wrote to the Dispatch stand-in;
the launches the fake runtime was asked for;
the daemon's own `outbox notice published` lines;
and, for an issue's recorded parent, which no route shows, the daemon's own record of it.
Each child read back as started is in `planning` in T on a slot of its own with its planner's claim and an `architect` entry, and the fake runtime was asked to launch that architect.

| step | driven by | read back as |
| :--- | :--- | :--- |
| `release` | C and S on the stand-in alone, triage under T; T's architect's `POST /legion/v1/waves/release` of both; the echo of each write; then C's architect registered and readied | 200 and the stand-in's PATCH of each to `todo`; C and S each started with its own architect; a `catch-up` on C's architect topic at that architect's launch and C's generation, with no gate and the issues `[C]`, and no catch-up that lists C first on any other topic; the daemon's `outbox notice published` line for it, with the kind `catch-up`, the issue C and C's architect, whose `generation` is the catch-up's, whose `launch` is that architect's launch and whose `issues` is `1`; and a `child-status` on T's architect topic whose reason begins `C starts planning under T` and ends with the ownership sentence of a child's start (`workflow.ChildStartedNotice`), `Its own architect starts with it and owns it while that architect holds its role: its decomposition, its children and its acceptance. You hear its child-status and child-closed notices, a worker-died or worker-stalled of its architect, and its other notices while its architect does not hold its role, which the daemon's holdsRole decides` |
| `grandchild` | G on the stand-in alone, triage under C; C's architect's release of G with its own grant; the echo of the write | 200 and the PATCH of G to `todo`; G started with its own architect and recorded under C in T's tree; G's `child-status` on C's architect topic and not on T's, and the daemon's line for it naming C's architect |
| `ownership` | C's architect's `POST /legion/v1/children/rerun` of S and of T; then C's architect's own write of `backlog` on S, on T and on G, each as an `issue.updated` envelope with C's architect's session as its actor | each rerun 403 `ISSUE_NOT_OWNED`, its message naming the issue and C, with no write taken by the stand-in; S and T each set back, the stand-in taking the daemon's PATCH of the issue back to the status it had, and the issue still in its phase; G out of the workflow at `done`, in backlog, with no slot |
| `todo` | D moved to todo under T by a person, as an `issue.updated` envelope; then D's architect registered and readied | D started with its own architect; a `catch-up` on D's architect topic at that architect's launch and D's generation, with no gate and the issues `[D]` |
| `blocker` | B, an issue outside the tree with no Legion label, in progress by envelope; E moved to todo under T by a person, `blocked_by` B; then B closed by a person | E `admitted`, its `why` `blocked` with a reason that names B; then, over three seconds, E still `admitted` with no `architect` entry and no launch of one; once B is done, E started with its own architect, and a `child-status` on T's architect topic whose reason begins `E starts planning under T: every issue it waited on (B) is done` |
| `failure` | C's planner registered and readied, taking its task; C's architect's process ended (its shim's connection closed and the fake runtime's report of it `gone`) with every relaunch of it refused; then C's planner's process ended, its session file found in no store at the relaunch; then the fresh planner registered and readied, and its `POST /legion/v1/handoff/complete` naming its own `plan` record; then C's relaunched architect registered on its session | C's architect `failed`, with its session and its session file kept and its launch failures at the launch failure limit; a `worker-died` about the architect on T's architect topic whose reason begins `C's own architect failed`, and none on C's; a launch of the planner after its end, and its `session-lost` on T's architect topic whose reason begins `The planner of C lost the session it recorded`, and none on C's; no launch of C's architect until then, the claim still `failed`; after the completion, C in `implementing`, the fake runtime asked for one launch of C's architect, a resume from its own session file, and the claim no longer `failed`, on the same session with every budget at zero; and its relaunch's `catch-up` on C's architect topic at C's generation, with no gate and the issues `[C, G]` |
| `rerun` | T's architect's own write of `backlog` on D, as an `issue.updated` envelope with T's architect's session as its actor; then T's architect's `POST /legion/v1/children/rerun` of D and the echo of its write; then D's resumed architect registered on its session | D out of the workflow at `done`, in backlog, with no slot; D's architect `suspended` by the daemon with its session and its session file kept, its process suspended once; after the rerun, 200 and the PATCH of D to `todo`, D in `planning` at a later generation with an `architect` entry, the fake runtime asked for one launch of D's architect, a resume from its own session file, and none other, and the claim on the same session; and the resumed architect's `catch-up` at that architect's launch and D's generation, with no gate and the issues `[D]` |

What the proof stands in for lies outside the change:
the broker is a native `nats-server`;
Dispatch is the board the whole-daemon drivers share (`liveDispatch`, in `internal/daemon/dispatch_board_test.go`), fronted by the driver's own `linkedDispatch`, which adds to each read of an issue the `blocked_by` links the driver's last event of it carried, since the daemon prepares a todo event of an unrecorded issue from Dispatch's own view of it;
Envoy's listener is the package's `noticeListener`;
GitHub knows each repository's default branch and takes each issue branch the workflow creates;
the two Apps' tokens are placeholders;
and no agent runs: each claim is launched by the package's fake runtime, whose resumes of a claim the `failure` step names are refused with the error the step gives, and the daemon's timers never fire, so a claim the driver does not play stays launching.
T, its gate, its slot and its architect's unfinished launch are seeded through the store, as every daemon test seeds its fixture.
The configuration load, the store and its migrations, the HTTP API, the claim supervision, `openWorkflow`, the JetStream consumers and the outbox lanes are the real ones.
The same driver against main's code at `a45e5b588d0e`, with only this script and its driver copied in, builds and fails at `release`:
C plans on its slot with its planner's claim and no `architect` entry, and the step's wait ends ``timed out waiting for <C> planning on a slot of its own with its own architect's claim``.
`SUB_ARCHITECT_EVIDENCE_DIR` (default a fresh directory under `TMPDIR`, or `/tmp` when it is unset, kept and printed) keeps the transcript, the `nats-server`'s log, the daemon's own, which the driver writes through `LEGION_E2E_DAEMON_LOG`, and the driver's output.

## retro-after-close.sh

```sh
LEGION_TEST_PG_DSN=postgres://<user>@127.0.0.1:<port>/<database>?sslmode=disable \
  [LEGION_E2E_NATS_BIN=<nats-server>] bash scripts/e2e/retro-after-close.sh     # → "retro after close e2e: PASS in <n>s", exit 0
```

dispatch://INFRA-5602's live proof (A1 and A2) that an issue Legion started, closed with no retro in its last run, gets that retro after the close, as a merged issue gets its production check after its merge.
Runs on any Linux host with `go`, `git`, `jj` 0.38 or later (the daemon's boot refuses to start without them), `awk` and `python3` (for [`lib/loopback-dsn.py`](#libloopback-dsnpy)) — no Docker, no cluster, no agent — so a Legion pod, CI and a devbox all run it.
The Go toolchain also builds the Envoy listener (`packages/envoy/cmd/listener`), which the driver runs beside the stand-ins.
`LEGION_TEST_PG_DSN` is required and names the PostgreSQL the daemon migrates and runs on;
the script starts none.
The DSN's host must be loopback: `prerequisites` refuses one that is not with exit 2, before the driver is built and before the broker starts.
The broker is the run's own: the `nats-server` `LEGION_E2E_NATS_BIN` names, or the pinned `v2.15.1` the script installs with `go install` into a GOBIN of its own, started with JetStream on a port the kernel picks for it (`-p -1`, read back from its log) and stopped on any exit.
The four checks below are [`lib/live-daemon-proof.sh`](#liblive-daemon-proofsh)'s, the run `child-adoption.sh` makes too.

| check | what it holds |
| :--- | :--- |
| `prerequisites` | `LEGION_TEST_PG_DSN` is set (the DSN itself is not printed), `go`, `awk` and `python3` are on PATH, the DSN names a loopback host ([`lib/loopback-dsn.sh`](#libloopback-dsnsh)'s `require_loopback_dsn` reads it, and a host that is not `127.0.0.1`, `localhost` or `::1` ends the run with exit 2 before the driver is built), and a `nats-server` is named or installed |
| `broker` | that `nats-server`, with JetStream, listening on 127.0.0.1 and ready |
| `driver` | a test binary of `TestTheRetroRunsAfterTheCloseLive` (`internal/daemon/retro_after_close_live_test.go`, `-tags e2e`) |
| `proof` | the twenty-one steps below, each printing what it drove and what it read back between its own `== <step>` and `ok <step>` or `FAIL <step> at <assertion>` |

The driver boots the whole daemon through `run`, the function `legion start` calls, over that PostgreSQL and that broker, with an admission cap of 12, and seeds four roots at `admitted` with their design gates approved, so that the boot starts each one's first phase:
T, the test root whose children the steps close, R2 and R3, which steps 12 and 13 park and close, and R4, whose child's retro step 23 leaves open past R4's linger.
Every child is recorded by the daemon from its own Dispatch envelopes on the `ENVOY_NOTIFICATIONS` stream, as a person's move to `todo` under its parent (T, P for step 7's PC, or R4 for step 23) or as an architect's release.
Each claim a step plays is registered, readied and answered over the daemon's own routes and worker stream, as a pane's shim and its agent do, and takes the tasks the daemon sends it.
In the walk that takes an issue through its phases, the planner, the implementer and the tester each write a handoff record to the Dispatch stand-in under their own session, complete with a grant their registered session bought, and end their turn;
the reviewer ends its turn without completing and approves the pull request with a review of its own, the review App's, whose Legion footer names the session the reviewer's claim registered and the head, and that review ends the round with no completion;
and T's architect signs the issue off through its own route (`/legion/v1/signoff`), after a turn of its own, with a grant its registered session bought.
An architect releases a child through `POST /legion/v1/waves/release` with a grant its registered session bought, and writes `done` on a child as a Dispatch event whose actor is its session.
A retro's agent that reports its retro completes as "The retro completes" says below, with no handoff record, and ends its turn.
A step reads `GET /legion/v1/state` for each issue's phase and status, the operator's claim listing for a claim's state, session, session file and the task it holds, the prompts each claim's process was given, the launches the fake runtime was asked for (a `Spawn`, or a `Resume` with the kept session file), from the Dispatch stand-in, the retro rows the daemon wrote (their start, end and result) with the plan rating recorded beside each, and every status the daemon set, and, through SQL, the issue's `run_retros` rows, of which a close that owes no retro adds no retro after a close and leaves none open.
Each step runs on its own, so a step that fails does not stop the next, and the run exits non-zero if any step failed.
What a step waits for is bounded at 20 s, but the waits for a linger's end to retire a root's claims (steps 13 and 23), for the daemon to suspend a root architect after a `todo` or a `linger_close` row brought due (steps 21 and 22) and for a tree's cleanup to be reserved (step 23), which are bounded at 60 s, and a step that must see nothing happen (no retro task after a retro, or after a move to backlog) watches `liveSettle` (3 s) for it.
A retro's task is read for its prose: the clause that the issue is closed, that the retro moves it nowhere and the retro skill's steps that move work back do not apply, that a requirement the retro finds unmet goes to the tree's root architect, naming that architect's role topic, and that a requirement another open child of the same parent carries is pending and goes to no one.
"The retro completes" in a step is: the retro's agent completes with `plan_rating` and `plan_reason`, the step reads which claim got the task (the implementer's, the role that works the retro phase), the 200 answer, the rating Dispatch's stand-in records with the retro row, and that row's start and its end `passed`.

| step | driven by | read back as |
| :--- | :--- | :--- |
| `grandchild-closed` (1, A1) | T's architect releases child C; C's planner runs C into `implementing`; C's own architect then files and releases grandchild G, which moves C into `awaiting_children` (a parent starts no phase while a Dispatch child of it is open), its implementer in the middle of its phase, and the implementer pushes a head on C's pull request and stops; C's architect's own write of `done` on G | G's retro agent, a process the daemon launched for it (no implementer of G ever ran), gets one task after the close, holding each clause of R2 and naming T's architect's role topic and not C's; the retro completes; G stays `done` in the state and on the board; with no open child left, C comes back to `implementing` |
| `child-closed` (2, A1) | T's architect's own write of `done` on C, whose implementer is live | the same: one task to C's implementer, the clauses, naming T's architect's role topic and not that of C's own architect, which step 1 registered; a backward move of C with that agent's grant refused `BACKWARD_REFUSED` while the retro runs, the retro completes, C stays `done` |
| `person-closed` (3) | a person's `done` on a second started child (C2) | one task to its retro agent, its retro row started and not ended; the retro is left unreported until `member-open-at-root-close` |
| `backlog-then-closed` (4) | a third child run into `implementing`, so its implementer has launched and holds a session, a person's move to `backlog`, then a person's `done` | no task, launch or retro row while it sits in `backlog`, its implementer suspended by the daemon with its session file kept; after the `done`, one task to that implementer, launched by a `Resume` of the kept session file; the retro completes |
| `retro-had` (5) | a fourth child run through its plan, its retro completing, and then merged (GitHub's merge of its pull request) and closed on its checks | one retro row, `passed`, and over `liveSettle` no task, launch or other row after the close |
| `never-started` (6) | a fifth child, held at `admitted` by a `blocked_by` link to an open issue, closed by a person | no task, launch or row |
| `parent-closed` (7) | a test parent P on the default steps, held at `admitted` by a `blocked_by` link to an open issue of the test while its child PC's first phase starts (a person's `todo` of PC under P); a person's `done` on P while PC runs | one task, to P's implementer, which the fake runtime recorded as a `Spawn`; the retro completes |
| `closed-in-retro` (8) | a sixth child run to its retro, and a person's `done` while that turn runs: the retro's completion is sent, with the grant its agent bought before the close, and its answer recorded first, whatever its code | answered 200 with the rating; from the close to that answer the runtime was asked for no suspend, release, resume or spawn of the claim and its session is the one it had; no second retro task; the row ends `passed` with the rating |
| `merged-early` (9) | a seventh child run to `accepting`, its pull request merged there (GitHub's merge event), then T's architect's sign-off | its retro task, while the issue is open, names T's architect as where an unmet requirement goes and says one another open child carries is pending, and does not say the issue is closed; the retro completes; the child, merged before `merging`, closes on its checks once it reaches `merging`, and no retro task follows |
| `sent-back-then-closed` (17) | another child run to its retro, whose implementer moves the work back to `implementing` (`request_backward_move`), then a person's `done` | the retro's row ends `failed` with no rating; after the close no task, launch or row |
| `retro-task-held-at-close` (18) | another child run to `accepting`, its implementer then in a turn of its own (the driver's agent reports it streaming), T's architect's sign-off, so the retro's task is queued on that claim behind the turn and no turn has taken it, then a person's `done`, then the end of the agent's own turn | the claim holds the retro phase's task unconfirmed when the close comes; after the turn ends that task reaches the agent, its completion with a rating is answered 200 and the row ends `passed` with the rating; no other retro task comes |
| `todo-ends-retro` (14) | another child closed (one task, its row started), the retro left open, the child set back to `todo` under T blocked by an open issue (so it stands at `admitted`), then closed again | the row ends `stopped` with no rating; after the second close no task, launch or row |
| `todo-drops-held-task` (19) | another child run into `implementing`, its implementer then in a turn of its own (the driver's agent reports it streaming), a person's `done`, so the task of its retro after the close waits on that claim behind the turn, then the child set back to `todo` under T blocked by an open issue, then the end of the agent's own turn, and a person's `done` again | the retro row starts and the claim holds the retro's task unconfirmed; after the `todo` the row ends `stopped`; once the agent's own turn ends, over `liveSettle`, no retro task reaches it |
| `member-left-open` (20) | a person's `done` on another started child before T's close | one task to its retro agent, its retro row started and not ended; the retro is left open past T's close, so that it is the last open retro of T's tree once steps 11 and 10 have reported |
| `root-closed` (11, A2) | a person's `done` on T after its first phase, with T's architect live and the Envoy listener on the proof's broker; T's retro agent publishes one finding to T's architect's role topic through the listener (`POST /v1/messages/publish`) | one task to T's retro agent holding the clauses; T's architect suspended by the close with its session file kept; the listener answers 202 kept, reports the `role_message` wake on `notifications.legion.wake`, and the daemon resumes T's architect's claim with that session file (`Resume`); the driver, which plays the resumed session, registers with the listener as the holder of that role (`/v1/interests/subscribe`, `/v1/roles/set`), is delivered the kept finding once and receives the daemon's retro wake task once; T's retro completes |
| `member-open-at-root-close` (10) | step 3's retro, still unreported after T's close | its agent's claim stands (T's close spared it), and its completion is taken and rated though T's tree lingers |
| `todo-ends-lingering-trees-last-retro` (21) | T's architect, which step 11's finding woke, ends its turn; a person labels step 20's child and moves it to `todo` while T lingers, so admission takes it as an orphan and re-admits it into a tree of its own | before the `todo`, T's architect stands idle and the child holds one open retro after its close; its row ends `stopped`; T's architect is then suspended, and T's outbox holds one more `linger_close` row carrying `retrosEnded` (the stop owed the hour after that end) than before |
| `root-closed-in-linger` (12) | R2 run into `implementing` with R2's architect registered, a person's move of R2 to `icebox`, then its `done` inside its linger; R2's retro is the one open retro of its tree, and its agent publishes one finding to R2's architect's role topic through the listener and then reports at once | no task while parked; after the `done` one task to R2's implementer, launched by a `Resume` of its kept session file; the retro completes, its report ending the tree's last open retro; R2's architect, suspended by the park, is still resumed with its session file on the listener's wake, is delivered the kept finding once and receives the daemon's retro wake task once |
| `woken-root-stops` (22) | R2's architect, which step 12's finding woke, ends its turn; the hour after the end of R2's last retro then made to pass, through SQL: the tree's `run_retros.ended_at` and the `retrosEnded` of R2's `linger_close` rows moved 61 minutes back together, and those rows brought due (`next_at` now) | R2's outbox holds a `linger_close` row carrying `retrosEnded`, its `next_at` one hour after that end (to within a second); once it is brought due, the daemon suspends R2's architect |
| `expired-root-closed` (13) | R3 run into `implementing`, a person's move of R3 to `triage`, R3's linger end brought forward (its `issues.linger_until` and its `linger_close` outbox row's `next_at`, through SQL, so T's and R2's lingers keep the default), which retires R3's claims, then a person's `done` | no task while parked; after the `done` one task to R3's implementer, launched by a `Resume` of its kept session file, its tree's lifecycle reopened (its `epoch` raised); the retro completes |
| `past-linger-todo-reserves-cleanup` (23) | R4, its architect registered, gets a started child, which a person's `done` closes with its retro left open; a person's `done` on R4, and R4's own retro completes; R4's linger end brought forward as R3's is; a person labels the child and moves it to `todo`, so admission re-admits it into a tree of its own; then the hour after that end made to pass as in step 22 | R4's architect suspended by the close and retired by the linger's end, while the child still holds one open retro after its close; its row ends `stopped`; R4's outbox holds a `linger_close` row carrying `retrosEnded`; once it is brought due, R4's tree cleanup is reserved (`tree_lifecycles.cleanup_started`) |

The plan numbers its steps 1 to 14, 17 and 18; it has no steps 15 and 16.
Steps 19, 21, 22 and 23 are the tester's live probes of the fixes of review rounds 1 to 4, which the architect made steps of the proof (dispatch://INFRA-5602/comment/7295b258-fdf4-4455-b34e-ec40e0cf84b8), and step 20 is step 21's setup.
The agent that does the retro is the implementer, which `workflow.Engine.retroAgentRole` names.
The steps run in this order: 1 to 9, 17, 18, 14, 19 and 20, then `root-closed` (11) and `member-open-at-root-close` (10), since the close of T is what step 10 completes the retro after, then 21, once T's own retro and step 3's have ended, so that step 20's is the last open retro of T's tree, then 12, then 22, which needs R2's architect that step 12's finding woke, then 13, then 23.
Steps 21 and 23 each end the last open retro after a close of their tree with a `todo`, and a second retro left open on T for step 23 would leave step 21's `todo` ending a retro that is not T's last, so 23 runs on a root of its own, R4, as 12 and 13 run on R2 and R3.
It is 23 that moves, not 21: step 21 needs the root architect that a finding woke inside its tree's linger, which T has from step 11, while step 23 needs no woken architect and brings its tree's linger to its end, as step 13 does R3's.
Steps 4, 12 and 13 each park the issue in one of the three statuses a person may park it in, and a person's `done` closes it from there: `backlog` for step 4's child, `icebox` for R2 and `triage` for R3.
Step 7's parent is held short of its first phase by a `blocked_by` link to an open issue the driver files for it, and the same link holds step 6's child and the re-entered children of steps 14 and 19 at `admitted`.

What the proof stands in for lies outside the change:
the broker is a native `nats-server`;
Dispatch is the board the whole-daemon drivers share (`liveDispatch`, in `internal/daemon/dispatch_board_test.go`), fronted by `linkedDispatch`, which adds the `blocked_by` links of an issue to the reads of it;
GitHub's REST API is `stepRecordsGitHub`, which holds each pull request the driver opens and merges, and every review of a pull request is the reviewer's own approval, the envelope the driver publishes as the review App's (`legion-review[bot]`) with a Legion footer naming the session the reviewer's claim registered and the head;
the daemon's notices go to the package's `noticeListener`, and the one real Envoy is the listener built from `packages/envoy/cmd/listener`, which owns the notification stream and which the root's retro agent publishes its finding through;
and no agent runs: each claim is launched by the package's fake runtime, which provisions each claim's workspace in its own pod, so no host clone is made, and the daemon's timers never fire, so a claim the driver does not play stays launching.
The four roots, their gates, their lifecycles and their architects' unfinished launches are seeded through the store, as every daemon test seeds its fixture.
The configuration load, the store and its migrations, the HTTP API, the claim supervision, `openWorkflow`, the JetStream consumers and the outbox lanes are the real ones.
The driver names no production symbol of this change and reads its state through the Dispatch stand-in, the daemon's routes and PostgreSQL, so it builds on `main` with the two test files the next sentence names.
Against `main`'s code at `ac9e87136eaa`, with only this script, its driver and `internal/daemon/linger_end_test.go` (the `endLinger` the driver calls) copied in and the branch's change of the Dispatch stand-in (`internal/daemon/dispatch_board_test.go`) applied with `git apply`, the proof builds and fails at steps 1, 2, 3, 4, 7, 11, 12, 13, 14, 20 and 23 at the assertion that a retro task came after the close, at step 8 at the answer to the retro's completion (`main` answers it `403 GRANT_REVOKED`: the close retired the claim the grant belonged to), at step 9 at the root architect's role topic in the task, at step 18 at the wait for the task the implementer held at the close (`main` drops it once the issue has left the retro phase), at step 19 at the wait for its retro row's start in Dispatch's step rows (the stand-in holds none), at step 22 at the wait for R2's architect, which step 12's finding was to wake, to stand idle, and at steps 10 and 21, which need what steps 3 and 20 leave, an open retro after a close; steps 5, 6 and 17 pass.
The controls of the fixes of steps 19, 21, 22 and 23 are runs at the heads before those fixes, where each failed; step 20 is step 21's setup and has no fix:
at `e2f9569832e1`, step 19 at the retro task its implementer was given after the `todo` and step 22 at the wait for R2's `linger_close` row carrying `retrosEnded` (dispatch://INFRA-5602/artifact/tester-probe-control-e2f9569832e1-log);
at `9c340502e331`, step 21 at T's architect standing idle after the `todo` (dispatch://INFRA-5602/artifact/tester-probe-control-9c340502e331-log);
and at `0f59918140b7`, step 23 as written, on R4, at R4's tree cleanup not reserved once the close owed the hour after its last retro's end came due (dispatch://INFRA-5602/artifact/control-step23-0f59918140b7-log).
Step 19's assertion that the task its claim holds is the retro's after the close, and step 22's that R2's row is due one hour after the end it names, each fail at `b58898a3e635` with the daemon's `workflow/retro.go` changed to break what it asserts (dispatch://INFRA-5602/artifact/control-steps-19-22-b58898a3e635-log):
step 19 at that assertion when the retro task no longer says the issue is closed, and step 22 at that assertion when the row is queued two hours after the end, or at the end itself with the stop's own wait for the hour taken out.
`RETRO_AFTER_CLOSE_EVIDENCE_DIR` (default a fresh directory under `TMPDIR`, or `/tmp` when it is unset, kept and printed) keeps the transcript, the `nats-server`'s log, the daemon's own, which the driver writes through `LEGION_E2E_DAEMON_LOG`, and the driver's output.

## conflict-no-takeover.sh

```sh
LEGION_TEST_PG_DSN=postgres://<user>@127.0.0.1:<port>/<database>?sslmode=disable \
  [LEGION_E2E_NATS_BIN=<nats-server>] bash scripts/e2e/conflict-no-takeover.sh     # → "conflict no takeover e2e: PASS in <n>s", exit 0
```

This live proof checks that a conflict on a strict base does not interrupt a tester's round or request a merge forward.
`TestConflictDoesNotInterruptActiveRound` also checks loose and unreadable rules.
The daemon reads such a head twice, a minute apart, then records the conflict and tells the tester once.
It asks nobody to merge the base forward, holds nobody, and moves nothing.
Runs on any Linux host with `go`, `git`, `jj` 0.38 or later (the daemon's boot refuses to start without them), `awk` and `python3` (for [`lib/loopback-dsn.py`](#libloopback-dsnpy)) — no Docker, no cluster, no agent — so a Legion pod, CI and a devbox all run it.
`LEGION_TEST_PG_DSN` is required and names the PostgreSQL the daemon migrates and runs on;
the script starts none.
The DSN's host must be loopback: `prerequisites` refuses one that is not with exit 2, before the driver is built and before the broker starts.
The broker is the run's own: the `nats-server` `LEGION_E2E_NATS_BIN` names, or the pinned `v2.15.1` the script installs with `go install` into a GOBIN of its own, started with JetStream on a port the kernel picks for it (`-p -1`, read back from its log) and stopped on any exit.
The proof waits out the minute the daemon waits between a first conflicting read and its second (`internal/workflow`'s `conflictConfirmWait`), which no setting shortens, so a run takes more than a minute.
The four checks below are [`lib/live-daemon-proof.sh`](#liblive-daemon-proofsh)'s, the run `child-adoption.sh` makes too.

| check | what it holds |
| :--- | :--- |
| `prerequisites` | `LEGION_TEST_PG_DSN` is set (the DSN itself is not printed), `go`, `awk` and `python3` are on PATH, the DSN names a loopback host ([`lib/loopback-dsn.sh`](#libloopback-dsnsh)'s `require_loopback_dsn` reads it, and a host that is not `127.0.0.1`, `localhost` or `::1` ends the run with exit 2 before the driver is built), and a `nats-server` is named or installed |
| `broker` | that `nats-server`, with JetStream, listening on 127.0.0.1 and ready |
| `driver` | a test binary of `TestAConflictKeepsThePhaseAndTakesNoTurnOverLive` (`internal/daemon/conflict_no_takeover_live_test.go`, `-tags e2e`) |
| `proof` | the four steps below, each printing what it drove and what it read back between its own `== <name>` and `ok <name>` |

The driver boots the daemon over PostgreSQL and NATS.
It seeds an issue in `implementing` with an open pull request onto `main`, which requires both `ci` and a current head.
No `ci` run is recorded for the issue's head.
The issue holds its admission slot, and the daemon relaunches its implementer.
Facts enter only as production's do:
the push onto `main` as a `notifications.github.…` envelope on the `ENVOY_NOTIFICATIONS` stream;
the daemon's own HTTP routes for each role's registration, readiness, grants and completions, each completion naming a handoff record of its own;
and the daemon's worker stream for each role's turns, which the driver speaks as `legion worker-shim` does (`shimwire` frames: the prompt's response, `agent_start`, `agent_end` and the `prompt_result` behind it).
The daemon's RPC has no abort frame, so the proof holds the stronger fact that leaves:
the role's connection is sent nothing at all while the daemon reads the conflict and acts on it, read by reading that connection for three seconds and finding it silent.

| step | driven by | read back as |
| :--- | :--- | :--- |
| `step1-the-tester-works-the-assignment-its-phase-handed-it` | the seeded implementer's `handoff_complete` at `h1`, naming an `implement` record of its own, then the tester's registration, readiness and turn on the task it is prompted | the issue in `testing`, and the tester's claim `working` on a confirmed delivery of its testing task |
| `step2-the-first-conflicting-read-waits-for-a-second-and-sends-nothing` | a push onto `main`, which requires a current head, while the tester works, with GitHub answering `h1` `CONFLICTING` against it | the daemon logs `workflow: a conflict read waits for a second read` and queues a `conflict_confirm` row without a role message or `merge_forward` row, and the tester keeps its delivery in `testing` with no message on either worker's connection or request to suspend |
| `step3-the-second-read-tells-the-tester-once-and-asks-nobody-to-merge` | the `conflict_confirm` row reading the head again a minute later, with GitHub still answering `CONFLICTING` | `workflow: a confirmed conflict needs no merge yet` for `h1` in `testing` with `ci` required and nothing green, one `record.ConflictNotice` on the tester's role topic and nothing on any other, the record's conflict at `h1` with no merge forward, and the tester still working its delivery with nothing on its connection |
| `step4-the-tester-completes-at-the-head-it-tested-and-reviewing-asks-nothing` | the tester's completion at `h1` from its step 1 turn, naming a `test` record of its own | the issue in `reviewing` with its reviewer launched, the record's conflict at `h1` still without a merge forward, no `checks-red` notice, and nothing on the implementer's, the tester's or the reviewer's role topic |

What the proof stands in for lies outside the rule:
the broker is a native `nats-server`, GitHub is a REST stand-in for the pull request (its `mergeable` as the driver sets it, `main`'s ruleset requiring `ci` and a current head, the branch otherwise unprotected, its reviews and the repository a launch reads, with a GraphQL root that knows no pull request), Dispatch is the board the whole-daemon drivers share (`liveDispatch`, in `internal/daemon/dispatch_board_test.go`), which holds the handoff record each completion names, Envoy's listener is the package's `noticeListener`, which, as the real listener does, names the session a role registered as the holder it stored a message for and refuses a publish to a role no session holds (`refuseUnheldRoles`), with session `ses_architect` holding the issue's architect role, the two Apps' tokens are placeholders, and no agent runs:
every claim is launched by the package's fake runtime, which provisions its own workspace so the daemon clones nothing, and each role the proof acts as is driven over the daemon's own worker stream and HTTP routes.
The issue, its pull request, its slot and the implementer's unfinished claim are seeded through the store.
The configuration, the store and its migrations, the HTTP API, the claim supervision and its worker stream, `openWorkflow`, the JetStream consumers, the merge-state reads and the outbox lanes — the second read's lane and the role message's among them — are the real ones.
The driver keeps the daemon's log in memory as the daemon writes it, and reads the daemon's decisions from the lines it logs for them.
The store is read for what no route shows: the outbox's `conflict_confirm` and `merge_forward` rows, and the pull request's record of its conflict and its merge forward.
`CONFLICT_NO_TAKEOVER_EVIDENCE_DIR` (default a fresh directory under `TMPDIR`, kept and printed) keeps the transcript, the `nats-server`'s log and the daemon's own, which the driver writes through `LEGION_E2E_DAEMON_LOG`.

## conflict-accepting.sh and conflict-retro.sh

```sh
LEGION_TEST_PG_DSN=postgres://<user>@127.0.0.1:<port>/<database>?sslmode=disable \
  bash scripts/e2e/conflict-accepting.sh
LEGION_TEST_PG_DSN=postgres://<user>@127.0.0.1:<port>/<database>?sslmode=disable \
  bash scripts/e2e/conflict-retro.sh
```

These proofs land an outstanding forward merge after the reviewer's approval, in `accepting` and in `retro` respectively.
They use the same prerequisites, loopback database, private broker and external-service stand-ins as [`conflict-merger.sh`](#conflict-mergersh), through `lib/live-daemon-proof.sh`.
Each runs one named test in `internal/daemon/conflict_after_review_live_test.go` with `-tags e2e`.
The driver seeds an implementing issue, then drives the implementer's completion, the tester's pass and the reviewer's task through the daemon.
A push onto the base confirms a conflict in two reads a minute apart while a required check is not green, asking the implementer for a forward merge and telling the reviewer to hold.
The reviewer's approval moves the issue to `accepting` before that merge lands.
The retro proof also drives the architect's sign-off before the landing.

Both assert that the landing keeps the phase, records the merged head, sends nothing to the reviewer's role topic or live connection, and logs no review request.
The earlier delivery of the hold to that reviewer is the observation's positive control.
In `accepting`, a CI settlement tells the architect the merged head before it signs off.
Both then complete retro and read a merger start task that names the merged head and waits for required checks, not a new approval.
Running the same driver on code that still asks for a review at a landing fails at the reviewer-message assertion.

`CONFLICT_ACCEPTING_EVIDENCE_DIR` and `CONFLICT_RETRO_EVIDENCE_DIR` keep each script's transcript, proof output, broker log and daemon log; each defaults to a fresh temporary directory that the script prints.
`LEGION_E2E_NATS_BIN` can name an existing `nats-server`; otherwise the shared harness installs its pinned version.

## conflict-merger.sh

```sh
LEGION_TEST_PG_DSN=postgres://<user>@127.0.0.1:<port>/<database>?sslmode=disable \
  [LEGION_E2E_NATS_BIN=<nats-server>] bash scripts/e2e/conflict-merger.sh     # → "conflict merger e2e: PASS in <n>s", exit 0
```

The live proof that a pull request which conflicts with its base once every step of its task has run is the merger's to resolve (cybermonklabs/legion#4979), on the default steps, whose last step is the acceptance.
In `accepting` as the task's last step and in `retro` the daemon records a confirmed conflict and asks nobody;
the move into `merging` asks the merger, and the issue never goes back to the implementer for it.
Runs on any Linux host with `go`, `git`, `jj` 0.38 or later (the daemon's boot refuses to start without them), `awk` and `python3` (for [`lib/loopback-dsn.py`](#libloopback-dsnpy)) — no Docker, no cluster, no agent — so a Legion pod, CI and a devbox all run it.
`LEGION_TEST_PG_DSN` is required and names the PostgreSQL the daemon migrates and runs on;
the script starts none.
The DSN's host must be loopback: `prerequisites` refuses one that is not with exit 2, before the driver is built and before the broker starts.
The broker is the run's own, as for [`conflict-no-takeover.sh`](#conflict-no-takeoversh).
The proof waits out the minute the daemon waits between a first conflicting read and its second (`internal/workflow`'s `conflictConfirmWait`), which no setting shortens, so a run takes more than a minute.
The four checks below are [`lib/live-daemon-proof.sh`](#liblive-daemon-proofsh)'s, the run `conflict-no-takeover.sh` makes too.

| check | what it holds |
| :--- | :--- |
| `prerequisites` | `LEGION_TEST_PG_DSN` is set (the DSN itself is not printed), `go`, `awk` and `python3` are on PATH, the DSN names a loopback host ([`lib/loopback-dsn.sh`](#libloopback-dsnsh)'s `require_loopback_dsn` reads it, and a host that is not `127.0.0.1`, `localhost` or `::1` ends the run with exit 2 before the driver is built), and a `nats-server` is named or installed |
| `broker` | that `nats-server`, with JetStream, listening on 127.0.0.1 and ready |
| `driver` | a test binary of `TestAConflictPastTheReviewIsTheMergersLive` (`internal/daemon/conflict_merger_live_test.go`, `-tags e2e`) |
| `proof` | the six steps below, each printing what it drove and what it read back between its own `== <name>` and `ok <name>` |

The driver boots the whole daemon through `run`, the function `legion start` calls, over that PostgreSQL and that broker, and seeds one root in `accepting` on an open pull request at `head-accepted`, whose base requires `ci`, which passed there, holding its tree's slot, with its architect's claim mid-launch, which the boot relaunches.
The daemon starts every other role itself: the implementer for `retro` and the merger for `merging`.
Facts enter only as production's do:
the push onto the base that asks the daemon to read every open pull request on it, the merger's push and its synchronize, each naming the implement App as its sender, CI's settlement and GitHub's merge as `notifications.github.…` envelopes on the `ENVOY_NOTIFICATIONS` stream;
the daemon's own HTTP routes for each role's registration, readiness and grants, the architect's sign-off and the implementer's completion of `retro`, which rates the plan;
and the daemon's worker stream for each role's turns, which the driver speaks as `legion worker-shim` does (`shimwire` frames).
A goroutine reads `GET /legion/v1/state` ten times a second over the whole run and keeps each phase the issue shows.
Those reads are samples: a phase shorter than a tenth of a second can fall between two of them, as `retro` can here, since the driver completes it at once.
So the order of the moves is read from the daemon's own `workflow: phase changed` lines, which it logs for each move of its transition table once the move commits.

| step | driven by | read back as |
| :--- | :--- | :--- |
| `step1-a-conflict-in-accepting-is-recorded-and-asks-nobody` | the architect's registration and readiness, then a push onto the base, with GitHub answering `head-accepted` `CONFLICTING` | the daemon confirms the conflict on the second read and sends one informational message to the architect's role topic and nothing on its connection, with no `checks-red` notice or merge request and the issue still in `accepting` |
| `step2-sign-off-and-retro-ask-nothing-and-merging-asks-the-merger` | the architect's `POST /legion/v1/signoff` from a turn of its own; the implementer's registration, readiness and retro task; session `ses_merger` named as the holder of the merger's role on the Envoy stand-in while the merger has no claim, the case the first-launch wait of `deliverHeld` guards; the implementer's completion of `retro` at `head-accepted`, rating the plan; the merger's registration and readiness once it is launched | the issue in `retro`, where the daemon asked no merge forward, the record holds none, the architect took no notice and the implementer's topic took nothing; then the issue in `merging`, `workflow: merge forward asked` naming `merging` and `merge-next`, the merger launched, exactly one message on the merger's role topic, published only once the merger's launch registered its session, the ask `record.MergeForwardMessage` writes to the merger, printed in full, and one `checks-red` notice on the architect's naming `merging` and the merger; the merger's merging task; over three seconds nothing more on any topic, and no merge-forward message logged to the implementer |
| `step3-the-mergers-push-lands-and-asks-no-review` | the merger's push of `head-merged`, its merge of the base, as `legion-implementer[bot]`, and GitHub's synchronize, GitHub answering it mergeable | the landing on the merger's role topic, naming both heads and telling it to merge the new head once the checks that the repository requires pass, with no new review; the record's merge forward asked of the merger, landed at `head-merged`; over three seconds nothing on the merger's connection; the issue still in `merging` |
| `step4-a-red-check-in-merging-reaches-the-merger-and-not-the-implementer` | CI's settlement of `head-merged` with `ci` failed, while the implementer's claim is `idle`, so a message to it would be published | the settled checks on the merger's role topic and on the architect's; over three seconds nothing on the implementer's or any other topic, and no role message logged to the implementer; the issue still in `merging` |
| `step5-githubs-merge-moves-the-issue-to-verifying-and-its-checks-close-it-which-never-entered-implementing` | GitHub's merge of the pull request at `head-merged` | the issue `done` once the read of its checks after the merge closes it (the project runs no production check and the issue has no check to wait for); the moves the daemon logged for it (`workflow: phase changed`), exactly `accepting` to `retro`, `retro` to `merging`, `merging` to `verifying` and `verifying` to `done`; every read of the state over the whole run showed `accepting` first and `done` last, each phase in that order, and never `implementing`; the statuses the daemon wrote to Dispatch, none of them `in_progress`; the merge-forward messages the daemon logged, to the merger and none to the implementer or the reviewer |
| `step6-the-mergers-prompt-as-its-launch-carries-it` | nothing: the role prompt parts the merger's launch names, which the daemon composed at boot | exactly the parts the composer gives a merger, in its order, below the state directory's `prompts/`: `shared/mechanics/headless.md`, `shared/merger.md`, `go/merger.md` and `go/worker-common.md`, each read and none empty, so not the driver's own prompt file `prompts/<token>.md`, which a launch names alone once a seed writes one (`specs.rolePromptPaths`) and which a failure names; and each part's Markdown headings, the lines outside a fenced block that start with `#`, printed beside the messages steps 2 to 4 printed |

What the proof stands in for lies outside the change:
the broker is a native `nats-server`, GitHub is a REST stand-in for the pull request (its `mergeable` as the driver sets it, the base branch's ruleset requiring `ci` and the branch otherwise unprotected, its reviews and the repository a launch reads, with a GraphQL root that knows no pull request), Dispatch is the board the whole-daemon drivers share (`liveDispatch`, in `internal/daemon/dispatch_board_test.go`), which keeps every status the daemon writes, Envoy's listener is the package's `noticeListener`, which, as the real listener does, names the session a role registered as the holder it stored a message for and refuses a publish to a role no session holds (`refuseUnheldRoles`), the two Apps' tokens are placeholders, and no agent runs:
every claim is launched by the package's fake runtime, which provisions its own workspace so the daemon clones nothing, and each role the proof acts as is driven over the daemon's own worker stream and HTTP routes.
The issue, its pull request, its slot, its architect's claim and its reviewer's released claim are seeded through the store, as every daemon test seeds its fixture.
The configuration, the store and its migrations, the HTTP API, the claim supervision and its worker stream, `openWorkflow`, the JetStream consumers, the merge-state reads, the outbox lanes and the prompt bundle are the real ones.
The driver keeps the daemon's log in memory as the daemon writes it, and reads the daemon's decisions from the lines it logs for them.
The store is read for what no route shows: the pull request's record of the conflict and of the merge forward.
`CONFLICT_MERGER_EVIDENCE_DIR` (default a fresh directory under `TMPDIR`, kept and printed) keeps the transcript, the `nats-server`'s log and the daemon's own, which the driver writes through `LEGION_E2E_DAEMON_LOG`.

## behind-entry-fence.sh

```sh
LEGION_TEST_PG_DSN=postgres://<user>@127.0.0.1:<port>/<database>?sslmode=disable \
  [LEGION_E2E_NATS_BIN=<nats-server>] bash scripts/e2e/behind-entry-fence.sh     # → "behind entry fence e2e: PASS in <n>s", exit 0
```

The live proof of the completion route's entry fence on a completion behind its phase entry.
Such a completion is taken when the commit it names is the head the record holds, because the phase was entered again at that head and the work the new entry's task asks for is the work that turn did.
It is refused when it names a head the record has left or no commit at all, and whatever head it names when the entry the phase stands on was raised by a move back, which asks for that phase's work to be done again (`record.PhaseRow.EntryMovedBack`, read by `internal/api/handoff.go`).
No reading of the heads tells that last case from the one that is taken, since a move back sends the work back at the head that is already there, so steps 5 and 8 report the same completion at the same head and differ only in what raised the entry.
Steps 3, 4 and 5 report the same completion behind the same forward entry and differ only in the commit.
Step 6 is what follows a taken one: the completion step 5 took moved the issue to `reviewing` and left the tester's claim serving the entry it was behind on, so the completions that claim sends next meet the fence in a phase the tester no longer works.
The fence answers each `409 HANDOFF_NOT_CURRENT_PHASE` in the engine's own words (`intake.NotCurrentPhase`), never with the `HANDOFF_STALE_ENTRY` text that tells the worker a task is owed to it, since that task is queued for testing and the daemon drops it unsent once the issue has left testing.
Runs on any Linux host with `go`, `git`, `jj` 0.38 or later (the daemon's boot refuses to start without them), `awk` and `python3` (for [`lib/loopback-dsn.py`](#libloopback-dsnpy)) — no Docker, no cluster, no agent — so a Legion pod, CI and a devbox all run it.
`LEGION_TEST_PG_DSN` is required and names the PostgreSQL the daemon migrates and runs on;
the script starts none.
The DSN's host must be loopback: `prerequisites` refuses one that is not with exit 2, before the driver is built and before the broker starts.
The broker is the run's own: the `nats-server` `LEGION_E2E_NATS_BIN` names, or the pinned `v2.15.1` the script installs with `go install` into a GOBIN of its own, started with JetStream on a port the kernel picks for it (`-p -1`, read back from its log) and stopped on any exit.
A measured run of the eight steps took 73 s, 2 s of it the proof itself and the rest building the driver.
The four checks below are [`lib/live-daemon-proof.sh`](#liblive-daemon-proofsh)'s, the run `conflict-no-takeover.sh` and `child-adoption.sh` make too.

| check | what it holds |
| :--- | :--- |
| `prerequisites` | `LEGION_TEST_PG_DSN` is set (the DSN itself is not printed), `go`, `awk` and `python3` are on PATH, the DSN names a loopback host ([`lib/loopback-dsn.sh`](#libloopback-dsnsh)'s `require_loopback_dsn` reads it, and a host that is not `127.0.0.1`, `localhost` or `::1` ends the run with exit 2 before the driver is built), and a `nats-server` is named or installed |
| `broker` | that `nats-server`, with JetStream, listening on 127.0.0.1 and ready |
| `driver` | a test binary of `TestABehindCompletionIsDecidedByItsHeadAndTheMoveThatRaisedTheEntryLive` (`internal/daemon/behind_entry_fence_live_test.go`, `-tags e2e`) |
| `proof` | the eight steps below, each printing what it drove and what it read back between its own `== <name>` and `ok <name>` |

The driver boots the whole daemon through `run`, the function `legion start` calls, over that PostgreSQL and that broker, and seeds one root implementing on an open pull request at `bf1`, holding its tree's slot, with its implementer's claim mid-launch, serving run 1, which the boot relaunches.
Facts enter only as production's do:
the implementer's push and its synchronize as `notifications.github.…` envelopes on the `ENVOY_NOTIFICATIONS` stream;
the daemon's own HTTP routes for each role's registration, readiness, grants, completions and backward moves;
and the daemon's worker stream for each role's turns, which the driver speaks as `legion worker-shim` does (`shimwire` frames).
Testing is entered again by the tester's own backward move to implementing and the implementer's completion, the path the daemon has for it: a CI red moves no issue, and neither does a head that conflicts with its base, which keeps the issue in its phase (dispatch://INFRA-4374).
The daemon sends no role a task that adopts the issue's working copy while another role of the issue is in a turn (`internal/supervise`'s `sendPending`), so the tester ends the turn its first entry's task began before the implementer can be prompted, and reports every later completion from a turn of its own, begun before a later entry's task could reach it.
The move back into testing is the reviewer's own request over `POST /legion/v1/phase/backward`, from `reviewing`, under a grant its registered session minted, because the engine takes a backward move from no role but the one running the issue's phase (`internal/workflow`'s `Engine.backward`, `BACKWARD_REFUSED`).

| step | driven by | read back as |
| :--- | :--- | :--- |
| `the tester works its entry` | the seeded implementer's `handoff_complete` at `bf1`, then the tester's registration, readiness and turn on the task it is prompted | the issue in `testing` on its first testing entry at `bf1`, and the tester's claim `working` on a confirmed delivery of that entry's task |
| `testing is entered again by a forward move` | the tester's `POST /legion/v1/phase/backward` to `implementing` and the end of its turn; the implementer's turn on the task it is then prompted, while the tester begins a turn of its own; the implementer's push of `bf2`, GitHub's synchronize, and its completion there | the tester's row on a second entry, raised by no move back (`phases.entry_moved_back` false), the record at `bf2`, and the tester `working` with no task of that entry delivered |
| `stale head refused` | the tester's completion from its own turn, its verdict on `bf1`, the head its entry tested | refused `409 HANDOFF_STALE_ENTRY`, the refusal naming `bf1` against the head the record holds, `bf2`, with the issue still in `testing` on that entry and the tester's phases row holding no verdict and no commit |
| `behind with no head` | the same completion naming no commit | refused `409 HANDOFF_STALE_ENTRY`, the refusal saying it names no commit while the record holds `bf2`, with nothing recorded in the same way |
| `behind at the head` | the same completion naming `bf2`, the head the record holds | taken `200`, with the issue in `reviewing` and the tester still in its own turn with no later task delivered |
| `after a taken behind completion` | from the same turn of the tester's, with the issue in `reviewing`: the completion of `behind at the head` again, naming the same record, then one naming a newer `test` record, both at `bf2` | each answered `409 HANDOFF_NOT_CURRENT_PHASE`, `the tester does not run phase reviewing of <KEY>; this completion changed nothing`, with no task named as owed; the issue still in `reviewing`, the tester's phases row still holding the completion `behind at the head` took, and no completion of the tester's processed beyond it (`processed_events`) |
| `the reviewer moves the work back` | the end of the tester's turn; the reviewer's registration, readiness and turn on its review task, while the tester begins another turn of its own; then the reviewer's `POST /legion/v1/phase/backward` to `testing`, with nothing pushed | `200`, the issue in `testing` on a third entry, that entry raised by a move back (`phases.entry_moved_back` true), and the record still at `bf2` |
| `behind after a backward move` | the completion of `behind at the head` again, from the tester's own turn, at `bf2` | refused `409 HANDOFF_STALE_ENTRY`, the refusal naming the two heads as the one commit they are and saying the move back is what refused it, with the issue still in `testing` on that entry and the tester's phases row holding no verdict and no commit |

What the proof stands in for lies outside the rule:
the broker is a native `nats-server`, GitHub is a REST stand-in for the one pull request (its head as the implementer last pushed it, mergeable, its reviews and the repository a launch reads, with a GraphQL root that knows no pull request), Dispatch is the board the whole-daemon drivers share (`liveDispatch`, in `internal/daemon/dispatch_board_test.go`), which holds the handoff record each completion names, Envoy's listener is that harness's `noticeListener`, the two Apps' tokens are placeholders, and no agent runs:
every claim is launched by the package's fake runtime, which provisions its own workspace so the daemon clones nothing, and each role the proof acts as is driven over the daemon's own worker stream and HTTP routes.
The issue, its pull request, its slot and the implementer's claim are seeded through the store, as every daemon test seeds its fixture;
no `phases` row is, so every entry the fence reads is raised live, by the starts the completions and the moves back make.
The configuration, the store and its migrations, the HTTP API, the claim supervision and its worker stream, `openWorkflow`, the JetStream consumers and the outbox lanes are the real ones.
The store is read for the tester's own `phases` row, which no route shows whole: the fence's input, whether the entry that row stands on was raised by a move back, and, after each refusal, the verdict and the handoff commit a refused completion must leave unwritten there, or, in `after a taken behind completion`, the completion that row already holds, unchanged.
It is read in that step for the tester's completions the daemon holds as processed too (`processed_events`), which an answer before the fact adds none to.
`BEHIND_ENTRY_FENCE_EVIDENCE_DIR` (default a fresh directory under `TMPDIR`, kept and printed) keeps the transcript, the `nats-server`'s log and the daemon's own, which the driver writes through `LEGION_E2E_DAEMON_LOG`.

## merge-wait-readable.sh

```sh
LEGION_TEST_PG_DSN=postgres://<user>@127.0.0.1:<port>/<database>?sslmode=disable \
  [LEGION_E2E_NATS_BIN=<nats-server>] bash scripts/e2e/merge-wait-readable.sh     # → "merge wait readable e2e: PASS in <n>s", exit 0
```

Runs on any Linux host with `go`, `git`, `jj` 0.38 or later (the daemon's boot refuses to start without them), `awk` and `python3` (for [`lib/loopback-dsn.py`](#libloopback-dsnpy)) — no Docker, no cluster, no agent — so a Legion pod, CI and a devbox all run it.
`LEGION_TEST_PG_DSN` is required and names the PostgreSQL the daemon migrates and runs on;
the script starts none.
The DSN's host must be loopback: `prerequisites` refuses one that is not with exit 2, before the driver is built and before the broker starts.
The broker is the run's own, as for [`conflict-no-takeover.sh`](#conflict-no-takeoversh).
A run takes about half a minute.
The four checks below are [`lib/live-daemon-proof.sh`](#liblive-daemon-proofsh)'s, the run `conflict-no-takeover.sh` and `child-adoption.sh` make too.

| check | what it holds |
| :--- | :--- |
| `prerequisites` | `LEGION_TEST_PG_DSN` is set (the DSN itself is not printed), `go`, `awk` and `python3` are on PATH, the DSN names a loopback host ([`lib/loopback-dsn.sh`](#libloopback-dsnsh)'s `require_loopback_dsn` reads it, and a host that is not `127.0.0.1`, `localhost` or `::1` ends the run with exit 2 before the driver is built), and a `nats-server` is named or installed |
| `broker` | that `nats-server`, with JetStream, listening on 127.0.0.1 and ready |
| `driver` | a test binary of `TestTheMergeWaitSaysWhatAReviewRoundWaitsOnFromGitHubLive` (`internal/daemon/merge_wait_readable_live_test.go`, `-tags e2e`) |
| `proof` | the six steps below, each printing what it drove and what it read back between its own `== <name>` and `ok <name>` |

The driver boots the whole daemon through `run`, the function `legion start` calls, over that PostgreSQL and that broker, and seeds three roots in reviewing, each holding its tree's slot:
one on an open pull request GitHub answers `blocked` for, which is the issue the six steps drive;
one on an open pull request whose reviewer requests changes in step 5;
and one whose pull request the record holds closed, its reviewer's approval standing at the head it was closed at.
Facts enter only as production's do, as `notifications.github.…` envelopes on the `ENVOY_NOTIFICATIONS` stream:
CI's settlements, the reviews, the branch push, the synchronize, and the pushes onto the base that ask the daemon to read every open pull request recorded there again (`basePush`, `mergeStateOwed`), which is how a step asks for a read of GitHub without changing anything the round is judged by.
Every assertion is a read of `GET /legion/v1/state`:
of the `mergeWait` object it decodes to for what the wait says, and of the body's own keys for what the daemon leaves off, since a key written empty and a key left off decode to one Go value and only one of them is what the daemon writes.

| step | driven by | read back as |
| :--- | :--- | :--- |
| `merge-wait-appears` | CI's settlement of the head's own `lint` and `unit`, both concluded, then the reviewer's `APPROVE` of that head, which GitHub answers `blocked` for | the issue's `mergeWait`: `waitsOn` the approved head, `mergeState` `blocked`, a `stateReadAt`, `headUpdatedAt` GitHub's clock for the pull request, `checkRuns` the head's own 2, and `toldHead` and `toldState` once the architect has been told the round is stuck, with that one notice on its topic |
| `a-confirming-read-moves-the-stamp` | CI's settlement of the same head again, its `lint` and `unit` re-run and concluded the same way, which asks the daemon to read GitHub for the round again while GitHub answers the same `blocked` about the same head, the base unmoved under it and nothing the round is judged by changed | `stateReadAt` strictly later than before and standing on a read the GitHub stand-in answered after that earlier stamp was sampled, with `mergeState`, `waitsOn`, `checkRuns` and both told marks unmoved, and the architect still told once — the step the proof exists for, since a daemon whose confirming read applied nothing would leave the stamp where it stood (dispatch://INFRA-3027) |
| `a-changing-read` | the proof's first push onto the base, GitHub now answering that head `behind` | `mergeState` and `stateReadAt` both moved, on the same head, with `toldState` `behind`: a new state at the same head is a new finding |
| `a-push-moves-the-head` | the implementer's push, GitHub's synchronize to the new head while GitHub answers nothing at all for it, then CI's settlement of one `unit` run there and the reviewer's `APPROVE` of that head | no `mergeWait` key at all between the push and the approval, since a push above the approved head ends the approval; then `waitsOn` the new head, `headUpdatedAt` the synchronize's own clock, `checkRuns` the new head's 1 where the old head's was 2, no `stateReadAt` and no `mergeState` while GitHub answers nothing, both told marks gone with the decision the new approval replaced, and the stamp appearing on the first read GitHub answers |
| `the-negative-control` | the second issue's reviewer requesting changes, which ends its round | out of one state body: the driven issue carries `mergeWait`, the issue whose round ended carries no such key, and neither does the issue whose pull request the record holds closed, though its reviewer's approval stands at that head — the object is for an open pull request alone |
| `the-wait-ends` | one more push onto the base, GitHub now answering the head `clean` | the issue in `accepting` with no `mergeWait` key and its pull request reading `mergeState` `clean`: the approval that stood ends the round |

A settlement does not end this wait, which is why the last step is a read and not a settlement:
on a head GitHub answers `blocked` for, the settlement that concludes the head's checks moves the round from waiting for a first answer to stuck, and both of those are waiting.
The round stops waiting only when GitHub answers `clean`, `unstable` or `has_hooks` (`record.MergeState.Mergeable`).

What the proof stands in for lies outside the rule:
the broker is a native `nats-server`, GitHub is a REST stand-in for the pull requests the proof drives, whose answer for a head — `mergeable`, `mergeable_state`, `head.sha`, `base.ref` and `updated_at` — the steps set between them and which step 4 makes answer nothing at all, Dispatch is the board the whole-daemon drivers share (`liveDispatch`, in `internal/daemon/dispatch_board_test.go`), Envoy's listener is the package's `noticeListener`, and the two Apps' tokens are placeholders — which is where the review App's login comes from too, `legion-review[bot]`, the login of every review the proof publishes.
No agent runs:
the package's fake runtime launches whatever claim a move starts, provisioning its own workspace so the daemon clones nothing, and the proof acts as no role.
The three issues, their pull requests and their slots are seeded through the store, as every daemon test seeds its fixture, and so is the closed issue's reviewer decision, which no review of the proof's writes.
So is the reviewer's claim of each of the two issues whose reviews the proof publishes, suspended as the release of an idle pod leaves it, with its session `ses-reviewer` kept, which the boot does not resume: every review's footer names that session, so each is the reviewer's own (`byReviewer` in `internal/workflow/review.go`), and without the claim each would wait, deciding nothing, since no session would be recorded.
The configuration, the store and its migrations, the HTTP API, the JetStream consumers, the review round and its stuck notice, the merge-state ladder and the state build are the real ones.
No route and no table is read but `GET /legion/v1/state` and the `processed_events` row each envelope's own transaction writes, which is what a step waits on before it reads.
`MERGE_WAIT_READABLE_EVIDENCE_DIR` (default a fresh directory under `TMPDIR`, kept and printed) keeps the transcript, the `nats-server`'s log and the daemon's own, which the driver writes through `LEGION_E2E_DAEMON_LOG`.

## phase-entry-converge.sh

```sh
LEGION_TEST_PG_DSN=postgres://<user>@127.0.0.1:<port>/<database>?sslmode=disable \
  [LEGION_E2E_NATS_BIN=<nats-server>] bash scripts/e2e/phase-entry-converge.sh     # → "phase entry converge e2e: PASS in <n>s", exit 0
```

dispatch://INFRA-2800's live proof that the work of a phase entry reaches the worker that entry names (its R3, R4, R5, R6 and R9).
Runs on any Linux host with `go`, `git`, `jj` 0.38 or later (the daemon's boot refuses to start without them), `awk` and `python3` (for [`lib/loopback-dsn.py`](#libloopback-dsnpy)) — no Docker, no cluster, no agent — so a Legion pod, CI and a devbox all run it.
`LEGION_TEST_PG_DSN` is required and names the PostgreSQL the daemon migrates and runs on;
the script starts none.
The DSN's host must be loopback: `prerequisites` refuses one that is not with exit 2, before the driver is built and before the broker starts.
The broker is the run's own: the `nats-server` `LEGION_E2E_NATS_BIN` names, or the pinned `v2.15.1` the script installs with `go install` into a GOBIN of its own, started with JetStream on a port the kernel picks for it (`-p -1`, read back from its log) and stopped on any exit.
The proof itself waits out one paced launch, one outbox retry backoff and one entry sweep.
The four checks below are [`lib/live-daemon-proof.sh`](#liblive-daemon-proofsh)'s, the run `conflict-no-takeover.sh` and `child-adoption.sh` make too.

| check | what it holds |
| :--- | :--- |
| `prerequisites` | `LEGION_TEST_PG_DSN` is set (the DSN itself is not printed), `go`, `awk` and `python3` are on PATH, the DSN names a loopback host ([`lib/loopback-dsn.sh`](#libloopback-dsnsh)'s `require_loopback_dsn` reads it, and a host that is not `127.0.0.1`, `localhost` or `::1` ends the run with exit 2 before the driver is built), and a `nats-server` is named or installed |
| `broker` | that `nats-server`, with JetStream, listening on 127.0.0.1 and ready |
| `driver` | a test binary of `TestAPhaseEntryConvergesOnARunningDaemonLive` (`internal/daemon/phase_entry_converge_live_test.go`, `-tags e2e`) |
| `proof` | the five steps below, each printing what it drove and what it read back between its own `== <name>` and `ok <name>` |

The driver boots the whole daemon through `run`, the function `legion start` calls, over that PostgreSQL and that broker, and seeds one root implementing on an open pull request at its first head, holding its tree's slot, with its implementer's claim mid-launch, which the boot relaunches.
No `phases` row is seeded: every entry the proof reads is raised live, by the transitions its completions and its backward moves make.
Facts enter only as production's do:
the implementer's push and GitHub's synchronize of the pull request, as `notifications.github.…` envelopes on the `ENVOY_NOTIFICATIONS` stream;
the daemon's own HTTP routes for each role's registration, readiness, grants, completions and backward moves;
and the daemon's worker stream for each role's turns, which the driver speaks as `legion worker-shim` does.
The daemon is held to six wakes a minute in bursts of one (`convergeWakeRate`, `convergeWakeBurst`), so the boot's relaunch spends the burst and the next role's launch waits ten seconds, which is the wait run one's first check reads.
The daemon sends no role a task that adopts the issue's working copy while another role of the issue is in a turn (`internal/supervise`'s `sendPending`), so the implementer, which goes on in the turn its first completion was made from, keeps the task of entry 1 on the tester's claim once the launch has run, and the tester makes its backward move from a turn of its own.
The engine takes a backward move from no role but the one running the issue's phase (`internal/workflow`'s `Engine.backward`, `BACKWARD_REFUSED`), so the move back of run one is the tester's, in `testing`, and the move back of run two is the reviewer's, in `reviewing`, each over `POST /legion/v1/phase/backward`.
The entry sweep's period is a Go constant with a test override the driver sets (`convergeEntrySweep`, two seconds), since the minute the shipped binary keeps (`entrySweepInterval`) would be most of the run;
nothing else of the sweep is changed.

| step | driven by | read back as |
| :--- | :--- | :--- |
| `run1-the-testers-start-waits-for-the-launch-the-pace-holds` | the seeded implementer's `handoff_complete` at the first head, from a turn of its own that it goes on in, which hands testing to the tester and queues its claim entry 1's task while the pace holds its launch | the tester's launch still waiting (`GET /legion/v1/state`'s `wakesWaiting`), no process started for it, and its claim holding the task of entry 1, the state reading `phaseEntry` 1 and `givenEntry` 1 |
| `run1-the-phase-changes-twice-while-the-testers-claim-holds-the-task-of-entry-1` | the pace letting the launch run and the tester's registration and readiness; then the tester's `POST /legion/v1/phase/backward` to `implementing` from a turn of its own, and the implementer's push of a second head, GitHub's synchronize and its completion there, still in its first turn | the tester sent nothing over three seconds, its claim holding the task of entry 1 unsent; the implementer's new entry's task held on its claim; then the tester's phases row on entry 2 with that entry's own task, the claim still holding the task of entry 1, the state reading `phaseEntry` 2 and `givenEntry` 1, and the one start row of entry 2 waiting behind the task the claim holds |
| `run1-the-held-task-is-refused-and-the-entry-the-phase-is-on-is-worked` | the end of the tester's turn, then of the implementer's; the tester's turn on the task it is sent and its completion for that work; then the turn's end and its completion of the task that follows | the tester sent the delivery of entry 1 its claim held, the implementer's task of the phase the issue left dropped unsent, and the state reading `phaseEntry` 2 and `givenEntry` 1; that completion refused `409 HANDOFF_STALE_ENTRY`, naming both entries and leaving the issue in `testing`; then a task of its own for entry 2 on the same connection, the state reading 2 and 2, and the completion of that work taken, with the issue in `reviewing` |
| `run2-a-start-row-deleted-before-any-lane-ran-it-loses-no-work` | the driver holding the advisory lock a lane takes before it claims a lifecycle row of the issue (`record.Postgres.ClaimRow`) and driving the reviewer's `POST /legion/v1/phase/backward` to `implementing` from its review task's turn, which raises the implementer's entry and writes that entry's start row; then deleting that row, letting the lock go, and nothing at all | the daemon's own entry sweep sending that entry's task, with the reviewer's reason behind its `Reason:` label, to the implementer's live connection, with no fact of the project arriving after the delete |
| `the-state-carries-the-phase-entry-and-the-entry-the-role-was-given` | one `GET /legion/v1/state` | the issue carrying `phaseEntry` and `givenEntry`, the two numbers a reader tells a role holding its work from one the daemon has still to reach by |

What the proof stands in for lies outside the rule:
the broker is a native `nats-server`, GitHub is `liveGitHub` (in `internal/daemon/live_issue_proof_test.go`), a REST stand-in for the one pull request the proof drives, which answers that pull request's state, head, base and `mergeable`, the last mergeable throughout, its reviews as none and any repository with `main` as its default branch, and serves no branch rule at all, Dispatch is the board the whole-daemon drivers share (`liveDispatch`, in `internal/daemon/dispatch_board_test.go`), which holds the handoff record each completion names and takes the reason each backward move posts, the two Apps' tokens are placeholders, and no agent runs:
every claim is launched by the package's fake runtime, which provisions its own workspace so the daemon clones nothing, and each role the proof acts as is driven over the daemon's own worker stream and HTTP routes.
The issue, its pull request, its slot and the implementer's claim are seeded through the store, as every daemon test seeds its fixture.
The configuration, the store and its migrations, the HTTP API, the claim supervision and its worker stream, `openWorkflow`, the JetStream consumers, the outbox lanes and the entry sweep are the real ones.
`PHASE_ENTRY_CONVERGE_EVIDENCE_DIR` (default a fresh directory under `TMPDIR`, kept and printed) keeps the transcript, the `nats-server`'s log, the daemon's own, which the driver writes through `LEGION_E2E_DAEMON_LOG`, and the driver's `proof.log`.

## provider-error-retry.sh

```sh
LEGION_OMP_PATH=/opt/omp/bin/omp \
  LEGION_TEST_PG_DSN=postgres://<user>@127.0.0.1:<port>/<database>?sslmode=disable \
  [LEGION_E2E_NATS_BIN=<nats-server>] bash scripts/e2e/provider-error-retry.sh     # → "provider error retry e2e: PASS in <n>s", exit 0
```

dispatch://INFRA-956's live proof that a turn ending in a provider error keeps the worker's task (its R2) and that the operator restarts the claims such turns leave (its R3), with real agents rather than a fake runtime.
It runs on any Linux host with `go`, `git`, `jj` 0.38 or later (the daemon's boot refuses to start without them), `awk`, `tar`, `bun` (after `bun install` at the checkout's root) and `python3` (for [`lib/loopback-dsn.py`](#libloopback-dsnpy)) — no Docker, no cluster, no kube context and no tmux, so a Legion pod, a devbox and `e2e.yaml`'s hosted runner all run it.
`LEGION_OMP_PATH` is required and names the Oh My Pi every pane runs, an absolute executable:
the proof launches real agents and guesses no build, and in a Legion worker pod that binary is the fleet's build rather than the branch's fetch, which the driver prints.
`LEGION_TEST_PG_DSN` is required and names the PostgreSQL the daemon migrates and runs on;
the script starts none, so CI's service, a devbox container and a pod's own embedded PostgreSQL all satisfy it on a loopback address.
The DSN's host must be loopback: `prerequisites` refuses one that is not with exit 2, before the driver is built and before the broker starts.
The broker is the run's own, as for [`conflict-no-takeover.sh`](#conflict-no-takeoversh).
A whole run took 317 s measured in a Legion worker pod (omp/18.16.0), the driver 300 s of it:
the ladder's first three gaps are waited out where they are real, 30 s, 60 s and 120 s of wall clock between the daemon's sends, while its fourth and fifth are driven on the daemon's own clock (`ladderClock`, which shortens those two durations and no others), since waiting them out would add twelve minutes and measure the same ladder twice.
The four checks below are [`lib/live-daemon-proof.sh`](#liblive-daemon-proofsh)'s, the run `conflict-no-takeover.sh` and `child-adoption.sh` make too.

| check | what it holds |
| :--- | :--- |
| `prerequisites` | `LEGION_TEST_PG_DSN` is set (the DSN itself is not printed), `go`, `awk` and `python3` are on PATH, the DSN names a loopback host ([`lib/loopback-dsn.sh`](#libloopback-dsnsh)'s `require_loopback_dsn` reads it, and a host that is not `127.0.0.1`, `localhost` or `::1` ends the run with exit 2 before the driver is built), and a `nats-server` is named or installed; the script itself refuses a missing or non-executable `LEGION_OMP_PATH` before this |
| `broker` | that `nats-server`, with JetStream, listening on 127.0.0.1 and ready |
| `driver` | a test binary of `TestAProviderErrorKeepsTheTaskAndTheOperatorRetriesWhatItLeavesLive` (`internal/daemon/provider_error_retry_live_test.go`, `-tags e2e`) |
| `proof` | the five steps below, each printing what it drove and what it read back between its own `== <name>` and `ok <name>` |

The driver boots the whole daemon through `run`, the function `legion start` calls, over that PostgreSQL and that broker, and seeds three issues of one tree, each standing in the phase of its one worker: a planner, an implementer and a tester.
Each of those workers is seeded mid-launch with the task its phase's start left pending on its claim, because admission starts the phase of a slotted worker that holds no task (`internal/admit/admit.go`'s `resumeSlottedWorkers`), which would otherwise hand the claim its phase's resume task before the driver gave it anything and have every deliver refused `a delivery is already pending`.
The planner's is the task step 1 measures, and the ladder keeps it unconfirmed, which is what keeps the repair off that claim while step 5 leaves it stopped; the other two are warm-up tasks their stand-ins answer before the step that drives them arms them for refusals.
Each worker is a real `omp --mode rpc` under the real `legion worker-shim`, started by the package's own local runtime (`internal/daemon/localruntime_live_test.go`), which makes a pane a child process group rather than a tmux window, with this checkout's `@sjawhar/pi-envoy` and `@sjawhar/pi-legion` in an Oh My Pi profile of the run's own.
The agents register, report ready, take their tasks and report each turn's result over the daemon's own HTTP routes and worker stream, as they do in production.
What stands in is the model endpoint and nothing else: three HTTP stand-ins of the driver's own, one per pane.
`overloaded` answers every request 529 with `retry-after: 3600`, which is over Oh My Pi's own cap for a retry delay, so one send is one request and the host's retries hide none of the ladder's gaps;
`filtered` streams text and then ends an OpenAI chat completion `finish_reason: content_filter`, which Oh My Pi reports with no HTTP status at all, and that role's chain names one model, so no fallback is left;
`malformed` answers every request 400 with an `invalid_request_error` body, which Oh My Pi reports with status 400 — a client error that is none of 401, 403, 408 and 429.
Those two answer a turn that ends until the step that drives them arms them, which is how their claims answer the warm-up task the seed left pending; `overloaded` is armed from the start, because the task its claim holds at boot is the ladder step 1 measures.
Each pane's Oh My Pi overlay sets `retry.enabled: false`, so the host walks no chain of its own and every failed turn reaches the daemon.

| step | driven by | read back as |
| :--- | :--- | :--- |
| `step1-a-529-keeps-the-task-and-walks-the-30-60-120-ladder` | nothing: the task the planner's claim has held since the daemon booted, whose stand-in answers 529 | the daemon's own first send of it, read off the delivery's read mark, then its five re-sends of that same task to that same session, each at its own armed wait (30 s, 60 s and 120 s of wall clock, then the two driven ones), the claim neither failed nor empty-handed, the issue not held, and the stand-in asked once per send for a request carrying the task itself |
| `step2-the-sixth-turn-in-a-row-tells-the-controller` | nothing: the sixth turn of that run | exactly one `provider-errors` notice on the project's controller's role topic (`notifications.role.legion-<project>-controller`), naming the run of six turns, with the issue still in its phase — the notice ends no run, and no attempt limit holds the issue |
| `step3-a-content-filter-carries-no-status-and-the-task-goes-again` | one task delivered to the implementer once it has answered the warm-up task its seed left pending, with its stand-in then armed to end every turn with a content filter | the turn reported with no HTTP status at all, the task sent again after 30 s, the claim still holding it, the issue still `implementing` and its architect told nothing |
| `step4-an-error-that-cannot-clear-fails-the-claim-and-holds-the-issue` | one task delivered to the tester once it has answered its own warm-up task, with its stand-in then armed to answer 400 | the turn reported with status 400, the claim failed and the issue held for its architect |
| `step5-the-operator-stops-retries-and-reads-the-claims` | `legion claims stop`, then `legion claims retry --fresh-session`, then `legion claims list`, and the same retry of the claim step 4 failed, each the built `legion` against that daemon | the stopped planner retired, its retry running in a session that is not the one it recorded, the task its ladder kept sent to that fresh session, and the failed tester's claim running again |

What the proof stands in for lies outside the rule:
the broker is a native `nats-server`, GitHub is the REST stand-in the whole-daemon drivers share, Dispatch is their board (`liveDispatch`, in `internal/daemon/dispatch_board_test.go`), Envoy's listener is the package's `noticeListener`, the two Apps' tokens are placeholders, and each pane's provider is a stand-in.
The issues, their claims, their slots and the task each worker's start left pending are seeded through the store, as every daemon test seeds its fixture.
The configuration, the store and its migrations, the HTTP API, the claim supervision with its worker stream and its timers, `openWorkflow`, the JetStream consumers and the outbox lanes are the real ones, and so are the agents.
`PROVIDER_ERROR_RETRY_EVIDENCE_DIR` (default a fresh directory under `TMPDIR`, or `/tmp` when it is unset, kept and printed) keeps the transcript, the `nats-server`'s log, the daemon's own and the driver's output;
the run's work directory, the driver binary among it, is under `TMPDIR` too, since a pod's own disk is small and its `TMPDIR` names the issue's volume.

## claim-compaction.sh

```sh
LEGION_OMP_PATH=/opt/omp/bin/omp \
  LEGION_TEST_PG_DSN=postgres://<user>@127.0.0.1:<port>/<database>?sslmode=disable \
  [LEGION_E2E_NATS_BIN=<nats-server>] bash scripts/e2e/claim-compaction.sh     # → "claim compaction e2e: PASS in <n>s", exit 0
```

dispatch://INFRA-956's live proof of the two operations an operator and a project's controller have over a claim whose provider keeps refusing its session (its R3): the compaction `legion claims compact` and the controller's `compact` run, and the fresh session `legion claims retry --fresh-session` and the controller's `fresh_session` run.
Each is driven through both of its doors, with real agents rather than a fake runtime.
It is a script of its own rather than more steps of [`provider-error-retry.sh`](#provider-error-retrysh), which proves the ladder those operations rescue a claim from:
the two runs would otherwise share a wall clock, and this one starts four panes and waits out a compaction its endpoint holds.
It runs on any Linux host with `go`, `git`, `jj` 0.38 or later (the daemon's boot refuses to start without them), `awk`, `tar`, `bun` (after `bun install` at the checkout's root) and `python3` (for [`lib/loopback-dsn.py`](#libloopback-dsnpy)) — no Docker, no cluster, no kube context, no Claude Code and no tmux, so a Legion pod, a devbox and `e2e.yaml`'s hosted runner all run it.
`LEGION_OMP_PATH` and `LEGION_TEST_PG_DSN` are required and mean what they mean for [`provider-error-retry.sh`](#provider-error-retrysh), the DSN's host must be loopback as it must there, and the broker is the run's own.
Two runs of the proof took 134 s and 135 s on a devbox (Oh My Pi 18.18.6-sami.20261123-024918) with a warm Go build cache, and a cold cache adds the driver's own build:
four panes start Oh My Pi once each and the five fresh sessions of steps 7 and 8 start one more each, each of the three phase workers answers the task its phase's start left pending on its claim, and the one wait is step 5's held handoff — Oh My Pi writes the handoff document in one request, the stand-in holds it for 35 s, and that compaction answers after about 35 s.
Nothing else waits on a clock bar step 8, which releases each of its two holds just after a pass of the runtime's own two-second observation sweep: the provider-error ladder's own gaps are the sibling proof's subject, and this one never waits a rung out, since a newer task takes the place of the one a wait stands for.
The four checks below are [`lib/live-daemon-proof.sh`](#liblive-daemon-proofsh)'s.

| check | what it holds |
| :--- | :--- |
| `prerequisites` | `LEGION_TEST_PG_DSN` is set (the DSN itself is not printed), `go`, `awk` and `python3` are on PATH, the DSN names a loopback host ([`lib/loopback-dsn.sh`](#libloopback-dsnsh)'s `require_loopback_dsn` reads it, and a host that is not `127.0.0.1`, `localhost` or `::1` ends the run with exit 2 before the driver is built), and a `nats-server` is named or installed; the script itself refuses a missing or non-executable `LEGION_OMP_PATH` before this |
| `broker` | that `nats-server`, with JetStream, listening on 127.0.0.1 and ready |
| `driver` | a test binary of `TestTheOperatorAndTheControllerCompactAClaimsSessionAndStartItFreshLive` (`internal/daemon/claim_compaction_live_test.go`, `-tags e2e`) |
| `proof` | the eight steps below, each printing what it drove and what it read back between its own `== <name>` and `ok <name>` |

The driver boots the whole daemon through `run`, the function `legion start` calls, and seeds four issues, each its own tree: a planner's, an implementer's, a root architect's and a tester's, each with its worker mid-launch, plus a `reviewer` claim stopped and never launched.
Each of the three phase workers is seeded holding the task its phase's start left pending on its claim, and the root architect's issue stands in `accepting`, the phase whose role is the architect and in which no phase worker runs.
Both are for the repair admission makes of a slotted worker that holds no task (`internal/admit/admit.go`'s `resumeSlottedWorkers`): without the first it would hand each claim its phase's resume task before the driver gave it anything, and every deliver would be refused `a delivery is already pending`; without the second it would read the phase worker the root's phase names, find no claim for it at all, and start one.
Each worker is a real `omp --mode rpc` under the real `legion worker-shim`, started by the package's own local runtime (`internal/daemon/localruntime_live_test.go`), with this checkout's `@sjawhar/pi-envoy` and `@sjawhar/pi-legion` in an Oh My Pi profile of the run's own.
The controller is registered as `legion controller start` registers the operator's own, and its registration secret mints the controller grant every call at that door carries, one per operation, as its plugin mints them.

What stands in is the model endpoint and nothing else: four Anthropic Messages stand-ins of the driver's own, one per pane, each answering a turn's request and a handoff's request apart — the handoff told from the turn by the first line of the handoff prompt Oh My Pi appends as the request's last user message (`packages/agent/src/compaction/prompts/handoff-document.md` at the pinned tag).
A stand-in answers a `compact`'s summary request, told by the summarization system prompt it goes under, as it answers a handoff, so a daemon that sent `compact` would be caught by the method of the entry the session committed rather than by an endpoint that refused to answer.
A step sets each stand-in's two behaviours before it drives the claim: a turn answered, answered 529 with a `retry-after` over Oh My Pi's own cap (so one of the daemon's sends is one request), answered 400, or held open; and a handoff answered, held, or answered 400.
A refused handoff is a client error rather than a 5xx because Oh My Pi retries a 5xx until the daemon's own ten-minute bound runs out.

Every pane runs the overlays a deployment renders, in the order the runtime composes them:
the operator's own (`runtime.tmux.pi_config_files`, or the pod environment's `PI_CONFIG_FILES`), then the claim's own (`role_config_files`), and nothing of Legion's after them.
The operator's overlay carries two keys — `retry.enabled: false`, so the host walks no fallback chain and every failed turn reaches the daemon, and `compaction.keepRecentTokens: 1`, because Oh My Pi keeps that many tokens of the newest turns verbatim after the compaction entry, and a session of a few turns has no turn before that cut point at the shipped 20,000.
The claim's own overlay names for every model role the one model its stand-in serves.
Step 1 reads both back out of the pane's own Oh My Pi under the pane's own overlays rather than against a literal of the driver's, so a changed default fails the proof.

| step | driven by | read back as |
| :--- | :--- | :--- |
| `step1-the-panes-run-the-deployments-overlays-and-a-short-session-can-be-compacted` | `omp config get` and `omp models --json` under a pane's own home, profile and `PI_CONFIG_FILES` | `compaction.keepRecentTokens` the operator overlay's 1, and the claim's one model among the models the pane's Oh My Pi serves |
| `step2-the-operator-compacts-a-phase-worker-the-ladder-holds` | `legion claims compact --claim <token>`, the built binary against that daemon, at an idle planner a 529 left on the ladder's first rung | `compacted; whatever task the claim owed has gone again`; the daemon's own line that the operator asked; the claim in the session and the transcript it had; that transcript's compaction entry a text document of method `handoff`; and the owed task's next turn after the compaction ended, once by the daemon's count of the turns it ran, with the ladder's wait having sent nothing in between |
| `step3-the-controller-compacts-and-the-run-of-errors-is-told-a-second-time` | six refused turns at the implementer, then `POST /legion/v1/claims/compact` with a controller grant naming the issue and the role, then six more | one `provider-errors` notice on the project's controller's role topic (`notifications.role.legion-<project>-controller`), the daemon's own line that the controller asked, the run of provider-error turns back to zero with the owed task sent again, and a second notice after the six that follow — which only a compaction that ran allows |
| `step4-a-root-architect-that-owes-no-task-is-sent-nothing-and-says-already-compacted` | the operator's compaction of an idle root architect, then the controller's of the same session | the first compacted and the architect still owing nothing and running no turn for three seconds after either; the second answered 200 with `compacted: false` and Oh My Pi's own `Nothing to hand off (already compacted)` |
| `step5-a-held-summary-outlasts-the-rpc-timeout-and-refuses-a-fresh-session` | `legion claims compact` at a tester whose stand-in holds every handoff answer for 35 s | the caller's real answer after about 35 s, past `worker_rpc_timeout_seconds` and past 30 s; a `fresh_session` asked for during it refused `CLAIM_IN_A_TURN` through both doors and a second compaction refused in its own words; the ladder's own 30 s rung come due inside the compaction having sent nothing; and the owed task gone at the compaction's end, once |
| `step6-every-refusal-gets-its-own-message-through-both-doors` | a handoff the endpoint refuses every time, a worker in a turn, a role `worker_backends` runs on Claude Code, role `controller`, and a suspended, a stopped and a failed worker | the refused handoff reported 200 `compacted: false` with Oh My Pi's own `Handoff generation failed`, the owed task sent again and no run reset; and `CLAIM_IN_A_TURN`, `CLAIM_NOT_ON_OMP`, `INVALID_ROLE` and `CLAIM_NOT_RUNNING` each word for word through both doors |
| `step7-a-fresh-session-starts-each-worker-anew-with-what-its-issue-owes-it` | `legion claims retry --claim <token> --fresh-session` at the stopped planner, asked again while the daemon refuses it — admission's slot repair passes over a stopped worker, so the retry is what starts it, and the operation reaches no claim whose launch is in flight — then the controller's `fresh_session` at the root architect | each relaunched with no session to resume and running in a session that is not the one it recorded; the planner sent a task of its issue's current phase; the architect's new launch told its tree's catch-up; and the daemon's own line naming which door asked for each |
| `step8-a-fresh-session-starts-a-worker-whose-process-is-gone` | the planner and the root architect, each in a turn its stand-in holds open, their panes' whole process groups killed with the driver's runtime holding its own reports of the claim back, then `legion claims retry --claim <token> --fresh-session` for the planner and the controller's `fresh_session` for the architect | each refused `CLAIM_IN_A_TURN` through both doors while its process is alive and in that turn; the daemon's read of the killed process answering uncertain, no death of the claim judged, and the claim still stored `working` over it; then 200, a new pane in a session that is not the one it recorded, and the task of the dead turn back marked interrupted — the planner's the task of its issue's current phase, and the architect's new launch told its tree's catch-up |

Step 8's window is one no pane can be asked to produce: a process died and no report of that death ever reached the daemon, which is what a lifecycle refusal or a daemon restart leaves, and what makes a claim stand stored `working` over nothing.
A daemon that hears of the death repairs the worker itself — the worker stream's connection closes, it probes the process, finds it gone and relaunches it — so the step holds the driver's runtime back over that one claim while it kills the pane: every report of the claim is dropped, and every read of its process answers `uncertain`, the verdict that is no statement about a process at all, which the daemon records nothing of and asks again at its probe interval.
The process itself really dies, by `SIGKILL` to the whole process group, and the hold ends before the request, so what finds that process gone is the read the recovery makes at the request and nothing else.
The hold ends just after a pass of the runtime's own observation sweep, which is what leaves the request a whole sweep interval to be the next thing that reads the process.

What the proof stands in for lies outside the rule:
the broker is a native `nats-server`, GitHub is the REST stand-in the whole-daemon drivers share, Dispatch is their board (`liveDispatch`, in `internal/daemon/dispatch_board_test.go`), Envoy's listener is the package's `noticeListener`, the two Apps' tokens are placeholders, and each pane's provider is a stand-in.
The issues, their claims, their slots and the task each phase worker's start left pending are seeded through the store, as every daemon test seeds its fixture.
One more thing is the fixture's: the role `worker_backends` runs on Claude Code is put on that backend once the daemon is up rather than before it, because boot resolves Claude Code's binary, its bun and its plugin directory for every backend the configuration names and this pod has no Claude Code to resolve, while the refusal under test reads the backend map and nothing else.
The configuration, the store and its migrations, the HTTP API, the claim supervision with its worker stream and its timers, `openWorkflow`, the JetStream consumers and the outbox lanes are the real ones, and so are the agents.
`CLAIM_COMPACTION_EVIDENCE_DIR` (default a fresh directory under `TMPDIR`, or `/tmp` when it is unset, kept and printed) keeps the transcript, the `nats-server`'s log, the daemon's own and the driver's output;
the run's work directory, the driver binary among it, is under `TMPDIR` too.

## role-prompt-rule.sh

```sh
LEGION_OMP_PATH=/opt/omp/bin/omp \
  LEGION_TEST_PG_DSN=postgres://<user>@127.0.0.1:<port>/<database>?sslmode=disable \
  [LEGION_E2E_NATS_BIN=<nats-server>] bash scripts/e2e/role-prompt-rule.sh     # → "role prompt rule e2e: PASS in <n>s", exit 0
```

The live proof that a role process is launched with the role prompt the daemon composed for its role, and so with every rule that prompt carries: among them the pod memory rule every phase worker and every architect is given, the planner's own rule that its completion reports work already done, and the sub-architect's own part, which a child's architect is given in place of a root architect's.
It holds no word of any prompt.
It holds each role's composition: the parts of the composer's snapshot that `prompts.Composer.Compose` gives the role, in its order, named by their paths below the state directory's `prompts/`, where `prompts.New` writes `shared/` from the role prompts the daemon embeds and `go/` from the daemon's own parts at boot.
It reads the bytes of those parts from the snapshot once the panes run, so a changed sentence or heading of a part passes it, and a part left out of a role's composition, or one added to it, fails it for that role.
A marker planted in the snapshot would need a write between the boot's `prompts.New` and the launch's read of the parts, and this rig has no such moment: `New` rewrites every snapshot file that does not hold its embedded bytes, and the boot relaunches the three seeded claims at once.
A child's architect's addressing names the architect above it (`addressingFragment`, in `internal/daemon/specs.go`), and the proof holds that clause, which is the daemon's own Go text and no prompt part's.
The unit tests of `internal/prompts` compose each role's parts, but none of them starts a process, so none says a role process was ever launched with them, and that is what this proof is for.
It runs on any Linux host with `go`, `git`, `jj` 0.38 or later (the daemon's boot refuses to start without them), `awk`, `tar`, `bun` (after `bun install` at the checkout's root) and `python3` (for [`lib/loopback-dsn.py`](#libloopback-dsnpy)) — no Docker, no cluster, no kube context, no Claude Code, no tmux and no model route — so a Legion pod, a devbox and `e2e.yaml`'s hosted runner all run it.
On the hosted runner `.github/actions/install-omp` installs the Oh My Pi `.omp-pin` names, and the job names it to the script as `LEGION_OMP_PATH`.
`LEGION_OMP_PATH` and `LEGION_TEST_PG_DSN` are required and mean what they mean for [`claim-compaction.sh`](#claim-compactionsh), the DSN's host must be loopback as it must there, and the broker is the run's own.
Two runs of this proof, with its three panes, took 76 s and 70 s in a Legion worker pod (omp/18.16.0), the driver 59 s and 48 s of them, and the three panes were ready 19 s and 16 s into its first step.
A first run in such a pod took 179 s, with the Go build cache cold and the pinned `nats-server` installed by the run itself.
All three runs were made when the proof had a fifth step, since removed, which read files and waited on nothing.
Each of these figures is from a Legion worker pod, which runs under gVisor.
The proof waits on no clock of its own: its one wait is the panes starting Oh My Pi, loading the two plugins and reporting ready, and the command line it reads is on each process from the moment that process began.
The four checks below are [`lib/live-daemon-proof.sh`](#liblive-daemon-proofsh)'s.

| check | what it holds |
| :--- | :--- |
| `prerequisites` | what [`claim-compaction.sh`](#claim-compactionsh)'s holds, in the same words and with the same refusals |
| `broker` | that `nats-server`, with JetStream, listening on 127.0.0.1 and ready |
| `driver` | a test binary of `TestEveryRoleIsLaunchedWithTheRulesItsOwnPromptCarriesLive` (`internal/daemon/role_prompt_rule_live_test.go`, `-tags e2e`) |
| `proof` | the four steps below, each printing what it read between its own `== <name>` and `ok <name>` |

The driver boots the whole daemon through `run`, the function `legion start` calls, and seeds one tree with one child, so that the daemon starts three real panes of three different kinds: the tree's root architect, the planner of the same issue, which stands in `planning`, and the architect of the child, which stands in `planning` on a slot of its own.
Each pane is a real `omp --mode rpc` under the real `legion worker-shim`, started by the package's own local runtime (`internal/daemon/localruntime_live_test.go`), with this checkout's `@sjawhar/pi-envoy` and `@sjawhar/pi-legion` in an Oh My Pi profile of the run's own.
Each architect's claim is seeded holding no task, as a child architect's start leaves none and so does the start of a root past `admitted` that no hand-over carried and on which nothing was decided, and the planner's holds the task its phase's start left pending, which is what keeps admission's repair of a slotted worker off it (`internal/admit/admit.go`'s `resumeSlottedWorkers`).
The child has no planner's claim and no phases row, so that repair owes it nothing and starts no fourth pane.
This proof writes no role prompt file below the state directory, which is the one thing its seed does differently from its two siblings':
such a file is an operator's own prompt and a launch that finds one gives the pane that file and nothing else (`specs.rolePromptPaths`), so writing one would leave the composed role prompts out of every process this proof reads.

| step | driven by | read back as |
| :--- | :--- | :--- |
| `step1-every-role-of-the-tree-runs-a-pane-whose-own-argv-carries-a-system-prompt` | the three claims waited for until their panes register and report ready, then, for each, the child of the `legion worker-shim` at the pid that claim's locator carries whose argv[0] is `LEGION_OMP_PATH`, and that Oh My Pi's own `/proc/<pid>/cmdline` | one `--append-system-prompt` word in each, the path of its prompt file, with the Oh My Pi pid, its shim's pid and the bytes that file holds |
| `step2-the-planner-was-launched-with-the-prompt-composed-for-the-planner` | the planner's own prompt file, the composer's snapshot, and the planner's launch | from byte 0, the bytes of `shared/core/common.md`, `shared/core/planner.md`, `shared/mechanics/headless.md`, `shared/planner.md`, `go/planner.md` and `go/worker-common.md`, one after the other, the last with its trailing newlines dropped, each with the bytes it stands at; then a blank line and the addressing the planner's launch carried, and nothing after it, since that launch names no deployment or variant instructions, which this rig gives no launch and which end the step by name |
| `step3-the-root-architect-was-launched-with-the-prompt-composed-for-a-root-architect` | the root architect's own prompt file, the composer's snapshot, and the root architect's launch | the same of `shared/architect-root.md`, `go/architect-root.md` and `go/architect-common.md`, and the addressing the root architect's launch carried, and nothing after it |
| `step4-the-childs-architect-was-launched-with-the-prompt-composed-for-a-sub-architect-under-the-root-architect` | the child's architect's own prompt file, the composer's snapshot, and the child's architect's launch | the same of `shared/architect.md`, `go/architect.md` and `go/architect-common.md`, and the addressing the child's architect's launch carried, and nothing after it; in that addressing the clause ``the architect above you is `notifications.role.<the root architect's claim>` ``, with the byte it stands at |

The command line and the file it names are where this proof reads each prompt, and the composer's snapshot is where it reads what that prompt must be.
Only the kernel's copy of Oh My Pi's own argv says which file a role was launched with; the shim's argv does not, since a shim that dropped or rewrote the prompt would still carry it.
A part that is not where its role's composition puts it ends the proof naming the role, its Oh My Pi pid, the part, the byte it was looked for at, where its bytes stand instead and the parts the launch named, which is what a negative control's run reads.
Bytes after the addressing end it naming the role, its Oh My Pi pid, the byte the addressing ends at and how many bytes follow it, with the first of them.
What the proof stands in for lies outside the rule, and is what [`claim-compaction.sh`](#claim-compactionsh) stands in for: the broker is a native `nats-server`, GitHub is the REST stand-in the whole-daemon drivers share, Dispatch is their board, Envoy's listener is the package's `noticeListener`, the two Apps' tokens are placeholders, and each pane's provider is a stand-in of the driver's own, which answers every turn alike.
`ROLE_PROMPT_RULE_EVIDENCE_DIR` (default a fresh directory under `TMPDIR`, or `/tmp` when it is unset, kept and printed) keeps the transcript, the `nats-server`'s log, the daemon's own and the driver's output;
the run's work directory, the driver binary among it, is under `TMPDIR` too.

## codegraph-text.sh

```sh
bash scripts/e2e/codegraph-text.sh --tree /path/to/node_modules/@bopstack/pi-codegraph
bash scripts/e2e/codegraph-text.sh --installed
```

This live proof checks the text that the CodeGraph plugin sends to a real Oh My Pi session and its `deep-worker` subagent.
It checks the plugin's guidelines alongside the parent's role prompt, the tool definition each agent sees, and the output of the real plugin and CodeGraph CLI.
Both agents must see the launcher's warm-up rule, and no checked text may tell them to maintain the index.
The parent queries a three-file scratch project after one indexed file changes, checks that the queries report the change or return the current source, and checks that the force guards refuse calls without advertising example calls.

Run it in a Legion issue pod or on a host laid out like the worker image, with `LEGION_OMP_PATH` naming the pinned Oh My Pi, the checkout's Bun dependencies installed, and the image's CodeGraph CLI at `/opt/codegraph/bin/codegraph`.
`--tree` links an installed `@bopstack/pi-codegraph` directory into a scratch copy of the `legion` profile.
`--installed` copies the deployed plugin registration and uses its existing link to the installed plugin; it does not link a tree from the checkout.
The driver writes its profile, workspace, index and file-backed sessions under `$TMPDIR`, which must be set to an absolute directory outside `/tmp`, `HOME`, the repository checkout and `LEGION_WORKSPACE`.
It keeps the pod's settings overlays and appends one that routes both agents to a loopback stand-in, so no model key or live session database is needed.

Each check prints `ok` or `fail`, naming what it read and any offending line.
The exit status is 0 if all checks pass, 1 if setup or a check fails, and 2 for bad arguments.
Pass `--keep` to keep the scratch directory and its `requests.json` transcript; the driver prints the path.

## late-completion.sh

```sh
LEGION_OMP_PATH=/opt/omp/bin/omp \
  LEGION_TEST_PG_DSN=postgres://<user>@127.0.0.1:<port>/<database>?sslmode=disable \
  [LEGION_E2E_NATS_BIN=<nats-server>] bash scripts/e2e/late-completion.sh     # → "late completion e2e: PASS in <n>s", exit 0
```

dispatch://INFRA-3146's live proof that a completion the `legion` tool sends after the issue moved on is answered for the phase the role left: the Verification check `c-late-completion-real-tool`.
A finished implementer that completes again while the issue is in `testing`, with the tester's commit as the commit the issue's shared workspace stands on, is answered by the daemon and not by the tool's push checks, which a phase the role left runs none of: `409 HANDOFF_NOT_CURRENT_PHASE` in one request, naming its own implement record.
A finished tester that completes again, naming its own test record, is refused the same in one request, and a reviewer whose own approval moved the issue to `accepting` before it completed has its completion taken, naming its own review record.
Unit tests already hold each half: `packages/pi-shared/src/handoff-record.test.ts` the record the tool's `findHandoffReport` reads once the issue has moved on, and `internal/api/handoff_test.go` and `internal/workflow/handoff_test.go` what the route and the engine answer such a completion.
None of them runs the tool a pane loads against the daemon a pane talks to, and that is what this proof is for.
It runs on any Linux host with `go`, `awk`, `tar`, `jj`, `git`, `bun` (after `bun install` at the checkout's root) and `python3` (for [`lib/loopback-dsn.py`](#libloopback-dsnpy)) — no Docker, no cluster, no kube context, no Claude Code, no GitHub and no tmux, so a Legion pod, a devbox and `e2e.yaml`'s hosted runner all run it.
`LEGION_OMP_PATH` is required and means what it means for [`claim-compaction.sh`](#claim-compactionsh).
`LEGION_TEST_PG_DSN` is required, its host must be loopback, and, as for [`handoff-records.sh`](#handoff-recordssh), the driver also creates Dispatch's own database on that server, so the DSN's role must be allowed to create databases and the server must offer `pgvector`.
The broker is the run's own.
A whole run took 134 s measured in a Legion worker pod (omp/18.16.0) with a warm Go build cache: 50 s building the driver and 78 s of proof, of which building Dispatch was 12 s and the six steps 23 s, the first of them waiting for the implementer's pane to start; the 9f1d4789 negative control's run below took 141 s the same way.
The proof waits on no clock of its own beyond the 3 s it watches after each completion for a second request.
The four checks are [`lib/live-daemon-proof.sh`](#liblive-daemon-proofsh)'s;
before them the script refuses a host with no `bun`, no `jj`, no `git` or no `node_modules`, and exports `LEGION_E2E_REPO_ROOT`, the checkout the driver builds Dispatch from.

| check | what it holds |
| :--- | :--- |
| `prerequisites` | what [`claim-compaction.sh`](#claim-compactionsh)'s holds, in the same words and with the same refusals |
| `broker` | that `nats-server`, with JetStream, listening on 127.0.0.1 and ready |
| `driver` | a test binary of `TestLateCompletionsThroughTheRealLegionToolLive` (`internal/daemon/late_completion_live_test.go`, `-tags e2e`) |
| `proof` | the six steps below, each printing what it drove and what it read back between its own `== <name>` and `ok <name>` |

The driver boots the whole daemon through `run`, the function `legion start` calls, over the real Dispatch server this checkout builds, run as [`handoff-records.sh`](#handoff-recordssh) runs it, on a database of its own, with `dispatch_url` at it.
Each pane is a real `omp --mode rpc` under the real `legion worker-shim`, started by the package's own local runtime (`internal/daemon/localruntime_live_test.go`) with this checkout's `@sjawhar/pi-envoy` and `@sjawhar/pi-legion` in an Oh My Pi profile of the run's own, and told the same Dispatch as `DISPATCH_URL` and `DISPATCH_TOKEN_FILE`, as the tmux runtime tells a pane its daemon's Dispatch.
Each pane's model is a stand-in of the driver's own that answers the turn a step arms with one `tool_use` block calling the `legion` tool with `{op: "handoff_complete", ...}`, in the events the plugins' own pane harness scripts for one (`packages/pi-shared/test/omp-harness.ts`, `messageStream`), so the request the daemon answers is the one the shipped plugin builds: its record lookup in Dispatch, its grant and its post.
The call names the tool as the request offers it, which Oh My Pi spells `_legion` to an Anthropic Messages endpoint on the build measured.
The tool's answer comes back to the stand-in as the next request's tool result, which the step records, and the stand-in answers it with a line starting `WAITING`, so the phase-stall reminder adds no turn of its own.
Every handoff record is written to Dispatch's own route as the pane's own Oh My Pi session, the session its claim registered, with a body naming the pull request's head under `head`.
For each completion the daemon writes one line, `api: handoff completion answered`, naming the record and the commit the call carried and the status and code it was answered with, and the proof reads every answer from that line and from the tool's result.
The seed is one issue in `implementing` on an open pull request at the implementer's pushed head, which GitHub's stand-in answers mergeable and clean, its implementer's claim mid-launch holding the task its phase's start left pending;
the tester and the reviewer are the claims the implementer's completion and the tester's pass make the daemon start, which the engine requires of a late completion (workflow's `leftItsPhase`).
The panes' working directory is the issue's one jj workspace, which every role of the issue shares, as in a pod.
Its `@-` is first the implementer's commit, on `legion/<issue>` of an origin of the run's own (a bare git repository), with `legion/<issue>@origin` at that commit, which the implementer's completion in `implementing` is held to;
that commit is the pull request's head, which every record names.
The origin takes the branch with a fetch of its own from the workspace, and the workspace then fetches the origin, which leaves both where a push leaves them and runs no pre-push hook: a run's own origin under `TMPDIR` publishes nothing for a pod's leak guard (`/opt/legion/bin/git`) to read.
Step 2 then puts the tester's commit on top of it, pushed nowhere.

| step | driven by | read back as |
| :--- | :--- | :--- |
| `step1-the-implementer-pane-completes-implementing-through-the-real-tool-at-its-pushed-head` | the implementer's pane takes its implementing task, its turn held at the stand-in while the driver writes the implementer's `implement` record as that pane's session, naming the workspace's `@-`; then the turn calls `handoff_complete` | the tool answers `{}`; the daemon's line is `status=200` naming that record at that head; the issue in `testing` with the record on the implementer's phases row |
| `step2-the-finished-implementer-calls-handoff-complete-again-over-the-testers-commit-in-the-shared-workspace` | the driver commits the tester's notes in the shared workspace, on top of the implementer's head and pushed nowhere; then `legion claims deliver` gives the finished implementer an operator's task, whose turn calls `handoff_complete` again | the workspace's `@-` the tester's commit, its parent the implementer's head, and `legion/<issue>@origin` still that head; the tool's answer and every line the daemon wrote for the implementer's claim from the delivery to 3 s after the tool answered, recorded for step 6; the issue still in `testing` |
| `step3-the-tester-pane-completes-testing-through-the-real-tool-naming-its-own-test-record` | the tester the implementer's completion started takes its testing task, its turn held at the stand-in while the driver writes the tester's `test` record as that pane's session; then the turn calls `handoff_complete` with verdict `pass` | the tool answers `{}`; the daemon's line is `status=200` naming that record and the head; the issue in `reviewing` with the record on the tester's phases row |
| `step4-the-finished-tester-calls-handoff-complete-again-and-one-request-reaches-the-daemon` | `legion claims deliver` gives the finished tester an operator's task, whose turn calls `handoff_complete` again with verdict `pass` | the tool's answer and the daemon's line for it, recorded for step 6; exactly one line for the tester's claim from the delivery to 3 s after the tool answered, so the plugin's retry, which runs only while the daemon gives no answer, sent nothing more |
| `step5-the-reviewer-pane-completes-after-its-own-approval-moved-the-issue-to-accepting` | the reviewer the pass started takes its reviewing task, which names the test record, and its turn is held while the driver writes its `review` record as its session and publishes the review App's approval of the head, its Legion footer naming that session and head, as Envoy relays a GitHub review; once the issue is in `accepting` the turn calls `handoff_complete` | the issue in `accepting` before the call; the tool's answer and the daemon's one line for it, recorded for step 6; the issue still in `accepting` after it |
| `step6-each-repeat-is-refused-not-current-phase-in-one-request-and-the-late-completion-is-taken-naming-the-review-record` | the three answers steps 2, 4 and 5 recorded, and `GET /legion/v1/state` | each repeat in one request, `409 HANDOFF_NOT_CURRENT_PHASE` naming the role's own record at the head that record names, the code in the tool's answer, the implementer's at its own head and not the tester's commit its workspace stands on; the late completion `200` naming the reviewer's own review record, which the state shows as the reviewer's `handoffRecord` |

Steps 2, 4 and 5 judge no answer, and step 6 names every answer that is not this branch's in one failure, so a negative control's run reads every answer.
With `packages/pi-shared/src/handoff-record.ts` at `9f1d4789`, whose tool holds every implementer completion to the commit its workspace stands on, steps 1 to 5 pass and step 6 fails on the implementer's repeat alone, which the tool refuses itself, naming the push of the tester's commit and the rewrite of its record:
``the commit this workspace stands on, 045db71a44fd33a31415458fd9df56337ada41b0, is not on legion/LC490B78-1@origin: push it with `jj bookmark set legion/LC490B78-1 -r @- && jj git push --bookmark legion/LC490B78-1`; the handoff's `head` must name that pushed commit, and the newest implement handoff of LC490B78-1 (version 1) names cec03e71d2a48b1858a9710cab8964b60e4e953d, so when that is another commit, write the handoff again with `head` set to 045db71a44fd33a31415458fd9df56337ada41b0 (`dispatch handoff-write --issue LC490B78-1 --phase implement --body-file <file>`); then complete again``.
That call never reaches the daemon: step 2 reads no line for the implementer's claim, and the daemon's only `role=implementer` line of the run is step 1's `status=200`.
Before steps 1 and 2 were in the proof, the run with `packages/pi-shared/src/handoff-record.ts` at `14a2ca93` and the completion route's choice of the phase and its record in `internal/api/handoff.go` at `14a2ca93`, the log line kept, passed the tester's and the reviewer's steps and failed the judging step on both their answers:
the tool names no record of the phase the role left and sends the commit `jj` reads for `@-` instead, and both calls are refused `400 HANDOFF_RECORD_REQUIRED`, one request each:
`api: handoff completion answered issue=LC7F99C1-1 role=tester handoffId="" handoffVersion=0 commit="0000000000000000000000000000000000000000" status=400 code="HANDOFF_RECORD_REQUIRED"`, and the same for `role=reviewer`, with the reviewer's `handoffRecord` absent from the state.
What the proof stands in for lies outside the completion: the broker is a native `nats-server`, GitHub is the REST stand-in the issue proofs share (`liveGitHub`, in `internal/daemon/live_issue_proof_test.go`), which this driver starts for the one pull request (no reviews, mergeable, its merge state `clean`, and listed open on the issue's branch for the implementer's completion to read), the origin is a bare git repository of the run's own, the review is the GitHub envelope Envoy relays, Envoy's listener is the package's `noticeListener`, the two Apps' tokens are placeholders, and each pane's provider is a stand-in of the driver's own.
`LATE_COMPLETION_EVIDENCE_DIR` (default a fresh directory under `TMPDIR`, or `/tmp` when it is unset, kept and printed) keeps the transcript, the `nats-server`'s log, the daemon's own, Dispatch's (`dispatch.log`), each pane's (`panes/`) and the driver's output;
the run's work directory, the driver binary among it, is under `TMPDIR` too.

## role-holders-real-sessions.sh

```sh
LEGION_OMP_PATH=/opt/omp/bin/omp \
  LEGION_TEST_PG_DSN=postgres://<user>@127.0.0.1:<port>/<database>?sslmode=disable \
  RH_MODE=<"" | owed | r4 | landed | stale> bash scripts/e2e/role-holders-real-sessions.sh [DRIVER]     # → "role holders real sessions e2e: PASS in <n>s", exit 0
```

The live proof of dispatch://INFRA-3994's `v-holders-published` with real role sessions: after each start of a role and each end of a claim, Dispatch's set of an issue's role sessions (`GET /api/v1/issues/<key>/role-holders`) names each session that holds a role, and no other.
Each step compares that set with what the daemon's own operator listing says is live for the issue at that moment, and every failed comparison prints `CHECK FAILED:`; the run ends non-zero naming every one.

Every role session is a real `omp --mode rpc` under the real `legion worker-shim`, started by the package's local runtime (`internal/daemon/localruntime_live_test.go`), with this checkout's `@sjawhar/pi-envoy` and `@sjawhar/pi-legion` in an Oh My Pi profile of the run's own.
The plugin registers each session and reports it ready over the daemon's own routes, as in production.
A suspension, a stop and a fresh-session retry end the real process; a resume starts Oh My Pi again over the session it kept; a daemon restart leaves the processes running, and their shims dial the new daemon, which serves on the same port.
Dispatch is the real server this checkout builds, run as for [`handoff-records.sh`](#handoff-recordssh).

What stands in: each pane's model endpoint, one HTTP stand-in per claim, which answers each turn with one `WAITING` line, and for two steps a call of the `legion` tool or a refusal; Envoy's listener as a pane sees it (`newPaneListener`); GitHub's REST API; and, in the modes other than `""`, a proxy between the daemon and Dispatch that can hold or refuse a role-holder PUT.
The model endpoint has no part in registering, readying, suspending, stopping or restarting a claim.
The start of each seeded claim is held at the runtime until the step that drives it opens it (`rhrGatedRuntime`), as a Sandbox launch waits out its pod; the process that starts then is the real one, and it registers and readies by itself.
Mode `landed`'s same-session relaunch holds its claim's start again, for the resume, and opens it once it has read the set the held start leaves.

`RH_MODE` picks the run:

| mode | what it drives |
| :--- | :--- |
| `""` | the start of a role (a tester and an implementer; a reviewer the daemon starts itself once the real tester's own `legion` tool completes testing with a pass; a planner whose first ready the store refuses with 503 and whose own plugin's retry is taken; a planner that readies while Dispatch is down; fifty planners whose starts open at once), the end of a claim (an operator suspend, an operator stop, and a suspend and resume), and a restart after an end whose queue the store refused, an end whose claim then reads as last changed eight days ago, and an end whose row was queued while Dispatch was down |
| `owed` | an end whose write the daemon owes, for a suspend and for a stop: another transaction holds the claim's row until the request has answered, which must be the 500 of a write that ran out its deadline, with the daemon's memory holding the end and the row not; then, with no new request, the claim's next decision must make the write and Dispatch must list the session no more |
| `r4` | a restart with the end's PUT held in flight at the proxy, a stop whose outbox insert the store refuses, and a restart after the publish rows were deleted, which only the boot's own pass publishes |
| `landed` | a walk of one issue's roles: an end whose first write the store refused, for a suspend and for a stop; a relaunch in a fresh session; a same-session relaunch; and a claim that fails because its model refuses every turn with an `invalid_request_error` |
| `stale` | a stop whose outbox insert the store refuses (500), the same stop asked again with the insert allowed, and then a restart: the store must hold the claim retired after the second stop, and after the restart the daemon must list it in no live state and Dispatch must list its session no more |

The check's two negative controls are one-file `-overlay` builds of the daemon package, handed to the script as `DRIVER`:
a daemon whose boot queues no publication (`queueRoleHoldersPublish` in `internal/daemon/workflow.go` returns at once) must fail mode `r4` on the deleted row, and a daemon whose end never queues a publication (`putClaim` in `internal/store/claims.go` queues none for a claim leaving its role) must fail mode `owed` on both repaired ends.

The driver builds `legion` and Dispatch from the checkout when it starts, and a build of either that fails ends the driver with the compiler's output in `proof.log`; without `DRIVER`, the run compiles the driver from the checkout before that, and the compiler's output goes to `transcript.log`.

`ROLE_HOLDERS_REAL_SESSIONS_EVIDENCE_DIR` (default a fresh directory under `TMPDIR`) keeps the transcript, the `nats-server`'s log, the daemon's own, Dispatch's (`dispatch.log`), each pane's (`panes/`) and the driver's output.
The run around the driver is [`lib/live-daemon-proof.sh`](#liblive-daemon-proofsh)'s.
Mode `""` runs 59 Oh My Pi processes, so it runs on a devbox or a pod with the memory for them, and not on a GitHub-hosted runner.

## busy-relaunch-delivery.sh

```sh
LEGION_OMP_PATH=/opt/omp/bin/omp \
  LEGION_TEST_PG_DSN=postgres://<user>@127.0.0.1:<port>/<database>?sslmode=disable \
  [LEGION_E2E_NATS_BIN=<nats-server>] bash scripts/e2e/busy-relaunch-delivery.sh     # → "busy relaunch delivery e2e: PASS in <n>s", exit 0
LEGION_OMP_PATH=/opt/omp/bin/omp LEGION_TEST_PG_DSN=… \
  bash scripts/e2e/busy-relaunch-delivery.sh --base-commit <rev>     # → "busy relaunch delivery negative control: PASS in <n>s", exit 0
```

dispatch://INFRA-3276's live proof of its R4 and its R3 on the binary that has them, with real agents rather than a fake runtime.
R4: a worker in a turn is sent its task once and again only after that turn, the turn that serves a task settles it, and a newer task takes its place.
R3: a relaunched process reads what the relaunch ended — its turn, its subagents and its background jobs — in the first prompt it is sent, an architect, a root's or a child's, reads it in its catch-up too, and the claim row records it.
It runs on any Linux host with `go`, `git`, `jj` 0.38 or later (the daemon's boot refuses to start without them), `awk`, `tar`, `bun` (after `bun install` at the checkout's root) and `python3` (for [`lib/loopback-dsn.py`](#libloopback-dsnpy)) — no Docker, no cluster, no kube context, no Claude Code and no tmux, so a Legion pod and a devbox both run it.
`LEGION_OMP_PATH` and `LEGION_TEST_PG_DSN` are required and mean what they mean for [`provider-error-retry.sh`](#provider-error-retrysh), the DSN's host must be loopback as it must there, and the broker is the run's own.
A whole run took 262 s and 271 s on two runs measured in a Legion worker pod (omp/18.16.0) with a warm Go build cache, the driver 214 s and 212 s of them, and the first build of the driver 102 s:
five panes start Oh My Pi and four relaunches start it again, and the waits are two held recalls of 20 s, a 20 s background job and those four relaunches of about five seconds each.
The four checks below are [`lib/live-daemon-proof.sh`](#liblive-daemon-proofsh)'s.

| check | what it holds |
| :--- | :--- |
| `prerequisites` | what [`claim-compaction.sh`](#claim-compactionsh)'s holds, in the same words and with the same refusals |
| `broker` | that `nats-server`, with JetStream, listening on 127.0.0.1 and ready |
| `driver` | a test binary of `TestABusyAgentIsSentItsTaskOnceAndARelaunchSaysWhatItEndedLive` (`internal/daemon/busy_relaunch_live_test.go`, `-tags e2e`) |
| `proof` | the seven steps below, each printing what it drove and what it read back between its own `== <name>` and `ok <name>`, or `FAIL <name> at <assertion>` |

The driver boots the whole daemon through `run`, the function `legion start` calls, and seeds five issues, each its own tree: an implementer's, a tester's, a planner's, a root architect's in `accepting` and a second implementer's, each with its worker mid-launch.
Each phase worker is seeded holding the task its phase's start left pending, and answers it before the first step, for the reason [`claim-compaction.sh`](#claim-compactionsh)'s seed gives: admission's repair of a slotted worker holding no task.
Each pane is a real `omp --mode rpc` under the real `legion worker-shim`, started by the package's own local runtime (`internal/daemon/localruntime_live_test.go`), with this checkout's `@sjawhar/pi-envoy` and `@sjawhar/pi-legion` in an Oh My Pi profile of the run's own.
The Envoy listener a pane registers with answers its registration with a consumer of the session's own, as every stand-in listener of the plugins does (`packages/envoy-client/test/subscribe-answer.ts`):
since cybermonklabs/legion#2603 a session receives only what its own consumer holds, and a pane whose registration is answered no `delivery` ends its claim boot and is launched again until the deaths fail the claim.
Each step runs as a subtest of its own, on a claim no earlier step left working, so a step that fails ends there and the next one runs.

What stands in is the model endpoint and one pane's memory backend.
Each pane talks to a model stand-in of the driver's own, which answers every turn alike unless a step scripts a request: a `tool_use` answer, ported from the plugins' own pane harness (`packages/pi-shared/test/omp-harness.ts`), so a turn starts a `task` subagent of the `deep-worker` agent or an `async` bash job; or a request held open until the step lets it go or the process that asked dies, so a late turn runs while the step reads the claim, a turn of the agent's own runs while a task waits, and a subagent is alive when its process is killed.
The implementer of the first issue also runs Oh My Pi's memory backend at a Hindsight stand-in, through one more overlay: `memory.backend: hindsight`, `hindsight.apiUrl` at the stand-in, `hindsight.mentalModelsEnabled` and `hindsight.autoRetain` off, so the recall before each prompt's turn is the one call it is asked, and `hindsight.recallCooldownMs: 0`, below.
At the pin Oh My Pi acknowledges a prompt at its admission and waits on that recall before the turn's `agent_start`, with the session counted as streaming the whole time, so a recall held 20 s is the measured wait between the acknowledgement and the turn: past the daemon's own five-second wait for the turn and under the client's own 30 s bound on a recall.
The stand-in answers every recall 503.
Read by a run made for this proof on 18.16.0-sami.20261105-032528, the pin then, which has no pause after a failed recall: a recall answered 200 is committed to the session and the next prompt starts its turn at once, while one answered 503 commits nothing and the next prompt recalls again, which is what lets a later step hold one again.
The pinned build pauses automatic recall after a failed one, for `hindsight.recallCooldownMs` (60,000 ms by default, doubled for each further failure in a row up to 30 minutes, and kept in the process's memory: `hindsight/recall-wait.ts` and `hindsight/settings.ts` at the pinned tag), and `0` turns that pause off.
So the overlay sets it to `0`: each prompt after a 503 recalls again, as on the pin that read was made on.
No run of this proof has been made on the pinned build.

| step | driven by | read back as |
| :--- | :--- | :--- |
| `busy-late-turn` | a task delivered to the implementer, with its prompt's recall held 20 s and its late turn's model request held | the recall held and answered after 20 s; the daemon's own five-second wait charged inside it; no prompt result of the claim dropped at the fence (`stale-result`); one busy answer at most; `legion claims list --json` reading the task confirmed while the late turn ran; one turn carrying the task; and the claim holding nothing after it |
| `busy-own-turn` | a task to the tester whose turn starts `sleep 20; echo …` as an `async` bash job and ends, then the turn the job's result starts, held at its model request, and a task delivered into it | the task answered busy once at most, and sent once, after that turn of Oh My Pi's own ended |
| `newer-task` | a second held recall and late turn at the implementer, and `legion claims deliver`, the built binary, while that turn's request is held | the deliver taken (`accepted`), and the newer task sent once, after the late turn ended |
| `idle-control` | a task delivered to the planner in no turn | its turn begun before the daemon's five-second wait ran out, with no busy answer and no prompt charged |
| `relaunch-subagent-worker` | a task to the planner whose turn starts a `task` subagent, held, and ends; once the claim row's activity report names `subagent`, SIGKILL to the pane's process group | the relaunched process's first prompt naming the death and the subagent (`sentence`), and the claim row's `ended_work` recording the death, no turn and the kind `subagent` (`claim-row`) |
| `relaunch-subagent-architect` | the same at the root architect, then a second subagent and a task whose turn is held, and a second SIGKILL | each time the first prompt naming the death and the subagent (`sentence`), the second also the interrupted turn, the task, and that the daemon has no report of that turn, so its subagents and background jobs are gone, since Oh My Pi made its newest report, which names the subagent, before that turn began; the catch-up the daemon publishes at the new process's ready opening with the sentence (`catch-up`); and the claim row recording it, the second time with no report of the turn (`claim-row`) |
| `relaunch-task` | a task to the second implementer whose turn starts `sleep 600` as an `async` bash job and goes on, held; once the report names `async-job`, SIGKILL | the claim row recording the death, the task's turn and the kind `async-job` (`claim-row`), and the task sent again behind the sentence naming the interrupted turn, the death and the background job (`sentence`) |

`busy-own-turn` holds the turn of the agent's own at its model request rather than at a recall, because at the pin a turn a job's result starts runs no recall — a run of the pin made for this proof saw that turn start with no recall asked, where every prompt before it asked one — and its `agent_start` reaches the daemon at once, so the daemon sees the turn begin and sends the waiting task nothing until its end: the step reads one busy answer at most there, for a send that reached the agent before that `agent_start` did.
`--base-commit <rev>` takes the tree of that commit with `git archive` into a directory of the run's own under `TMPDIR`, lays this checkout's driver file over it, gives it node_modules of its own with `bun install --frozen-lockfile`, and makes the same four checks there in a subshell whose root is that tree, so the daemon, the `legion` and both plugins the driver builds are the base's.
The driver names no Go symbol the base lacks: it reads the claim row's `ended_work` through SQL and the relaunch sentence as literals, so over a base whose schema has no such column the read itself fails `claim-row`.
That run must fail, and the script's `negative-control` check reads its `proof.log` for five steps each failing at the assertion it names — `busy-late-turn` at `stale-result`, `newer-task` at `accepted`, `relaunch-subagent-worker` and `relaunch-subagent-architect` at `sentence`, and `relaunch-task` at `claim-row` — and prints what `busy-own-turn` and `idle-control` did there as it came.
An empty `<rev>` is refused with exit 2; the DSN is read with the same loopback guard before the tree is taken, and a refusal of the base run (exit 2) is the script's own exit 2; and a `proof.log` an earlier run left in the evidence directory is removed before the base run, so only that run's steps are read.

What the proof stands in for lies outside the rule, and is what [`claim-compaction.sh`](#claim-compactionsh) stands in for: the broker is a native `nats-server`, GitHub is the REST stand-in the whole-daemon drivers share, Dispatch is their board, Envoy's listener is the package's `noticeListener` for what the daemon publishes and a consumer-answering stand-in for what a pane registers, the two Apps' tokens are placeholders, and each pane's provider and the one memory backend are stand-ins of the driver's own.
The issues, their claims, their slots and the task each phase worker's start left pending are seeded through the store, as every daemon test seeds its fixture.
The configuration, the store and its migrations, the HTTP API, the claim supervision with its worker stream and its timers, `openWorkflow`, the JetStream consumers and the outbox lanes are the real ones, and so are the agents and their deaths.
`BUSY_RELAUNCH_DELIVERY_EVIDENCE_DIR` (default a fresh directory under `TMPDIR`, or `/tmp` when it is unset, kept and printed) keeps the transcript, the `nats-server`'s log, the daemon's own, each pane's output and the driver's output, and with `--base-commit` the base run's and the negative control's own transcript;
the run's work directory, the driver binary among it, is under `TMPDIR` too.

## live-rig-smoke.sh

```sh
LEGION_OMP_PATH=/opt/omp/bin/omp \
  LEGION_TEST_PG_DSN=postgres://<user>@127.0.0.1:<port>/<database>?sslmode=disable \
  [LEGION_E2E_MODEL_KEY_FILE=<file>] [LEGION_E2E_NATS_BIN=<nats-server>] bash scripts/e2e/live-rig-smoke.sh     # → "live rig smoke e2e: PASS in <n>s (evidence: <dir>)", exit 0
```

The live proof of the rig the daemon's live proofs run on ([`RIG.md`](../../packages/daemon/internal/daemon/RIG.md)): that each part the rig says it runs is the part that runs, and that the parts work together, one step each, before any proof reads anything through them.
It runs on any Linux host with `go`, `git`, `jj` 0.38 or later (the daemon's boot refuses to start without them), `awk`, `tar`, `python3` and `bun` (after `bun install --frozen-lockfile` at the checkout's root) — no Docker, no cluster, no kube context and no tmux, so a Legion pod and `e2e.yaml`'s hosted runner both run it.
In an issue pod it runs from a clone of the head under `$TMPDIR`, never from the shared workspace, whose files the issue's other roles change, and against the pod's own test PostgreSQL, never the database the file `OMP_SESSION_SQL_DSN_FILE` names:

```sh
d=$(mktemp -d "$TMPDIR/rig.XXXXXX") && git clone -q "$LEGION_WORKSPACE" "$d/legion" && git -C "$d/legion" checkout -q --detach <head>
cd "$d/legion" && bun install --frozen-lockfile
LEGION_TEST_PG_DSN="$LEGION_TEST_PG_DSN" LEGION_OMP_PATH="$LEGION_OMP_PATH" \
  LEGION_E2E_MODEL_KEY_FILE=/var/run/model-gateway-key/key bash scripts/e2e/live-rig-smoke.sh
```

With `LEGION_E2E_MODEL_KEY_FILE` the panes call the model gateway at the pod's own `ANTHROPIC_BASE_URL`, and without it the same command runs every pane on the driver's stand-in.
The hosted runner runs it on the stand-in, and this starts one run of its row at a branch's head:

```sh
gh workflow run e2e.yaml -R cybermonklabs/legion --ref <branch> -f script=live-rig-smoke
```

The nightly run makes it on `main` too, since its row sets no `dispatch_only`.
Its first hosted run passed in 414 s, in a job of 8 minutes, with both pinned commits fetched from the public repository; in an issue pod, on the stand-in, the driver took 217 s.

Its inputs:

- `LEGION_TEST_PG_DSN`, required: the PostgreSQL the daemon migrates and runs on, on a loopback host, refused with exit 2 otherwise; the script starts none and prints none of it.

- `LEGION_OMP_PATH`, required: the Oh My Pi every pane runs, an executable.

- `LEGION_E2E_MODEL_KEY_FILE` or `LEGION_E2E_MODEL_KEY_COMMAND`, optional: with neither, every pane's turns go to the driver's own scripted stand-in, which needs no key and no base URL.
  With one, a file that holds the key or an Oh My Pi `!command` that prints it, they go to the model gateway at `LEGION_E2E_MODEL_BASE_URL` (an issue pod's `ANTHROPIC_BASE_URL` when it is unset), model `LEGION_E2E_MODEL` (the driver's default when it is unset).
  `model.txt` in the evidence names the model the run took.

- `LEGION_E2E_NATS_BIN`, optional: the nats-server to run; when it is unset, the run installs [`lib/live-daemon-proof.sh`](#liblive-daemon-proofsh)'s pin with `go install`.

- `LIVE_RIG_SMOKE_EVIDENCE_DIR`, optional: the evidence directory, kept and printed, by default a fresh one under `TMPDIR` (or `/tmp` when it is unset).

- `LIVE_RIG_TEST_TIMEOUT`, optional: the driver's `-test.timeout`, `90m` when it is unset.

The run fetches the two pinned commits from the checkout's git when it holds them, else from the public repository with no credential, into a git repository of its own, and writes nothing to the checkout's git.
The five checks below are [`lib/live-rig.sh`](#liblive-rigsh)'s.

| check | what it holds |
| :--- | :--- |
| `prerequisites` | `LEGION_TEST_PG_DSN` on a loopback host, the tools on PATH, the checkout's `node_modules`, an executable `LEGION_OMP_PATH`, a `nats-server` named or installed, and the model the run takes, `either` for this script: the gateway when a key is named, else the stand-in |
| `pinned-listener` | the listener of `testenvoy.PinnedRevision` built as its image builds it, and the grants of `testenvoy.PinnedGrantsRevision` read into `grants.json` |
| `driver` | a test binary of `TestTheRigBootsAndItsPartsWorkTogetherLive` (`internal/daemon/rig_smoke_live_test.go`, `-tags e2e`) |
| `proof` | the eleven steps below, each printing what it read between its own `== <step>` and `ok <step> (<s>s)`; a step that fails prints `FAIL <step> at <assertion> (<s>s)`, naming the assertion `fails` gave, or `FAIL <step> at none of its named assertions (a wait or a read of its own) (<s>s)` where a read of the rig's, the runtime's, the daemon's or the nats-server's failed it (`step` in `rig_live_test.go` prints that text), and the next step still runs |
| `teardown` | after the driver exits, whatever its status, no process carries the run's mark |

The driver boots the whole daemon through `run`, the function `legion start` calls, on the rig [`RIG.md`](../../packages/daemon/internal/daemon/RIG.md) describes.
It seeds one implementer claim of an issue in `implementing`, mid-launch, with the task `Reply with the one word READY and nothing else. Call no tool.` pending on it, which a model answers in one turn.
It sets `controller: daemon` with a wake every 30 seconds, so the daemon launches the project's controller through the rig's runtime itself and sends it a `tick`.
It starts the scratch Dispatch, and takes either model (`rigModelEither`).

| step | read back as |
| :--- | :--- |
| `the-listener-is-the-pinned-release-with-productions-session-age` | the listener's `/healthz` reads `healthy` with `session_max_age` `2h0m0s`; the binary's Go build information names `testenvoy.PinnedRevision` with `vcs.modified=false`; and a NATS connection of the listener's user carries `legion@<PinnedRevision>` in its name; the note names the release and both commits |
| `the-session-registers-and-holds-its-role` | within 3 minutes the implementer claim's session has a row of the listener's own session list (`GET /v1/sessions?include=unresponsive`), `live` and seen since the daemon's boot, where a list the listener does not answer counts as no row, and `GET /v1/roles/<token>` names that session the role's live holder; the note quotes the row |
| `each-part-is-on-nats-as-its-own-user` | `/connz` with its users: within 3 minutes each session the daemon holds, the implementer claim's and the controller's, has its own connection (`omp-<session> …`) as `members`, every other pane's connection is `members`, and the listener, the daemon and the scratch Dispatch each its own user; a client that presents no credential is refused a publish to `notifications.role.legion-rig-probe` as a permissions violation; the note names each session's connection and `nats-server --version` |
| `the-daemon-reads-the-claim-ready-through-the-real-shim` | the claim `ready` or `idle` with its session; its launch ran `legion worker-shim`; the relay carried a connection of that launch whose `hello` the daemon answered with a `hello_ack`; on the stand-in, the stand-in answered a turn of the task, and on the gateway no stand-in runs and the transcript's reply names the gateway's provider and model; the note names `omp --version` |
| `a-role-message-reaches-the-transcript-once` | a publish to `notifications.role.<token>` through the front with the daemon's own Envoy token, of `{"kind": "rig-smoke", "claim": <token>, "reason": <marker>}`: exactly one Envoy card of the session's transcript holds the marker, still one 60 s later, and the listener stored it once for the role's holder with that claim and reason (`roleNotices`), which the evidence keeps as `stored-role-message.json` |
| `the-scratch-dispatch-publishes-on-the-rigs-nats` | an event of an issue the scratch Dispatch creates is stored under `notifications.dispatch.issue.<key>.>` within 2 minutes |
| `the-daemon-restarts-on-its-port-and-the-shim-binds-again` | after the daemon stops and boots again on its own API port, a connection of the launch's boot token opened after the stop has a `hello_ack`, the claim is `ready` or `idle`, and the daemon's own connection to the shim answers `GetState` |
| `the-front-blocks-and-lets-through-a-sessions-registrations` | the front refuses a registration of the session within 3 minutes of the block, and once it lets them through the listener's `last_seen` for the session passes that moment within 3 minutes |
| `the-controller-runs-in-its-own-window-and-holds-its-role` | the controller's launch is in window `controller`, from `<state>/controller`; its claim's session holds the controller's role, `live`, and the step holds that one session through its reads: within 3 minutes the daemon records that session for the claim and it has a row of the listener's own session list, `live` and seen since the daemon's latest boot, which the note quotes; the listener stored the first `tick` once for that session (`noticesFor`); and within 10 minutes one Envoy card of that session's transcript names that tick's event id, where a claim that names another session by then fails the step at `tick-delivery` |
| `the-teardown-reader-names-the-rigs-processes` | `marked_processes`, run through bash from the driver, names the listener, the nats-server, and each pane's shim and its Oh My Pi, each found apart from that read |
| `a-killed-process-group-leaves-no-process` | within 10 s of `killGroup` on the implementer's current launch, `marked_processes` names neither its shim nor its Oh My Pi, each held to its pid and start time; it reads nothing of how the daemon answers the death |

Two negative controls each make a run that must fail where the part it leaves out is read.
`--leave-out listener` has the driver start no listener and point the front at a socket it holds and never answers (`LEGION_E2E_RIG_LEAVE_OUT=listener`): the run fails at the first step, printing `FAIL the-listener-is-the-pinned-release-with-productions-session-age at listener-health`, and at the second, printing `FAIL the-session-registers-and-holds-its-role at registration` with the session or the claim it waited for, and every step after them still runs.
`--leave-out grants` has `pinned-listener` remove any `grants.json` an earlier run left in the evidence directory before the build, as every run does, write none, and name its path to the driver all the same: the run fails in `proof` before any step, and the driver's line names the grants file, which cannot be read, and `LEGION_E2E_RIG_GRANTS`.
The grants run's last line is `live rig smoke e2e: FAIL at proof after <n>s (evidence: <dir>)`, and so is the listener run's once the driver ends of itself, after every later step has run, each to its own end: some fail at their bound, some fail or pass at once.
Where `LIVE_RIG_TEST_TIMEOUT` cuts the driver short, the run ends `live rig smoke e2e: FAIL at teardown after <n>s (evidence: <dir>)` when processes the driver left are still running 10 s after it exited (a driver that `-test.timeout` ends runs none of its cleanups), which the teardown names and ends; with none left, it ends `live rig smoke e2e: FAIL at proof after <n>s (evidence: <dir>)`.
Any other argument is refused with exit 2.

What the proof stands in for lies outside the rig:
GitHub is the REST stand-in the whole-daemon drivers share, the daemon's own Dispatch is their board (`liveDispatch`), and the two Apps' tokens are placeholders; on the stand-in, so is each pane's model.
The daemon, its store, the shims, the Oh My Pi sessions with their plugins, the listener, the nats-server with its grants, and the scratch Dispatch are the real ones.
`LIVE_RIG_SMOKE_EVIDENCE_DIR` keeps what [`lib/live-rig.sh`](#liblive-rigsh) lists, with the fifth step's stored message as `stored-role-message.json`;
the run's work directory, the listener and the driver among it, is under `TMPDIR` too, since a pod's own disk is small and its `TMPDIR` names the issue's volume.

## handoff-records.sh

```sh
LEGION_TEST_PG_DSN=postgres://<user>@127.0.0.1:<port>/<database>?sslmode=disable \
  [LEGION_E2E_NATS_BIN=<nats-server>] bash scripts/e2e/handoff-records.sh     # → "handoff records e2e: PASS in <n>s", exit 0
```

sjawhar/legion#2354's live proof that a phase's handoff is a record on its Dispatch issue (its A3, A6, A10 and the daemon's half of A7, and `HANDOFF_NOT_NEW`), which the integration issue after it runs again on main (A11).
It runs on any Linux host with `go`, `git`, `jj` 0.38 or later (the daemon's boot refuses to start without them), `awk`, `bun` (after `bun install` at the checkout's root) and `python3` (for [`lib/loopback-dsn.py`](#libloopback-dsnpy)) — no Docker, no cluster, no GitHub, no deployed Dispatch.
`LEGION_TEST_PG_DSN` is required and names the PostgreSQL the daemon migrates and runs on;
the driver also creates Dispatch's own database on the same server and drops it on exit, so the DSN's role must be allowed to create and drop databases, and the server must offer the `pgvector` extension Dispatch's migrations create.
That server must be this machine's: the DSN's host must be loopback, and `prerequisites` refuses one that is not with exit 2, before the driver is built and before the broker starts.
The script starts no database.
The broker is the run's own, as for [`child-adoption.sh`](#child-adoptionsh).
A run takes two to four minutes, most of it building Dispatch and the driver.
The four checks are [`lib/live-daemon-proof.sh`](#liblive-daemon-proofsh)'s;
before them the script refuses a host with no `bun` or no `node_modules`, and exports `LEGION_E2E_REPO_ROOT`, the checkout the driver builds Dispatch from and runs the CLI out of.

| check | what it holds |
| :--- | :--- |
| `prerequisites` | `LEGION_TEST_PG_DSN` is set (the DSN itself is not printed), `go`, `awk` and `python3` are on PATH, the DSN names a loopback host ([`lib/loopback-dsn.sh`](#libloopback-dsnsh)'s `require_loopback_dsn` reads it, and a host that is not `127.0.0.1`, `localhost` or `::1` ends the run with exit 2 before the driver is built), and a `nats-server` is named or installed |
| `broker` | that `nats-server`, with JetStream, listening on 127.0.0.1 and ready |
| `driver` | a test binary of `TestHandoffRecordsLive` (`internal/daemon/handoff_records_live_test.go`, `-tags e2e`) |
| `proof` | the steps below, each printing what it drove and what it read back between its own `== <name>` and `ok <name>` |

Nothing of the record path is stood in for.
The driver builds `packages/envoy`'s `cmd/dispatch` and runs it as `packages/dispatch/e2e/run-server.sh` does:
`DISPATCH_AGENT_TOKEN` (a token of the run's own, which the daemon's `dispatch_token_file` and the CLI's `DISPATCH_TOKEN` carry), NATS off (`DISPATCH_NATS_DISABLED=1`), the trusted identity header the setup writes through, no `DISPATCH_*`, `ENVOY_*` or `NATS_*` variable of the caller's shell, and a database `dispatch_handoff_records_<random>` of its own.
On it the driver creates a project of the run's own (`HR<6 hex>`, since a Dispatch project key is at most ten characters and the daemon's project is its Dispatch project), sets `acme/widgets` as its default repository, and creates seven issues.
It boots the whole daemon through `run`, the function `legion start` calls, with `dispatch_url` at that server, so its every Dispatch read and write
— the issue list, status writes and messages, and the read of the record a completion names — goes to the real routes.
Four of the issues are seeded in the daemon's store, each the root of its own tree with its slot:
two in `planning`, one in `testing` and one `implementing` on open pull requests, each phase's worker a launch a previous daemon began, which the boot relaunches serving run 1.
Each worker is brought to ready over the daemon's worker stream as its pane's shim brings it (answering the daemon's negotiation, state probes and prompts, each prompt starting a turn the step ends after its completion), registered under a session the step names, and completes with a grant minted for it over `POST /legion/v1/handoff/complete`.
Every handoff is written and read with the real `dispatch` CLI (`bun packages/envoy-client/bin/dispatch.ts`) as that session (`DISPATCH_HOST=omp`, `DISPATCH_SESSION_ID`, `DISPATCH_URL`, `DISPATCH_TOKEN`), with a home, configuration file (absent) and session state of the run's own.
The `completion head` step's reports are the real `findHandoffReport` itself, run under bun by `completion-head.ts` through the pane's own call — `paneHandoffReport` on the session's envoy.json by the pane's rule (`sessionConfigFile("omp", …)`), as pi-legion's extension makes it — so each report reads its record from this run's Dispatch over HTTP with that session's own credential, and the program prints the completion that call would send as one line of JSON.

| step | driven by | read back as |
| :--- | :--- | :--- |
| `a6-a-40kb-handoff-reads-back-byte-identical-two-writes-are-versions-1-and-2` | two `handoff-write`s of 41 KB bodies (JSON objects with a proof list, non-ASCII text and literal escapes a re-encoding would change, ending in a newline) on the fifth issue, which no daemon holds | versions 1 and 2; `handoff-read` (the newest) and `handoff-read --version 1` print one metadata line, then each body byte for byte (sha256 printed) |
| `a6-control-a-body-one-byte-over-the-cap-is-refused` | `handoff-write` of a 262145-byte body, then the same body posted raw with the agent's bearer | the CLI exits non-zero carrying Dispatch's 413 `CAP_EXCEEDED`, which names 1 byte over the 262144-byte limit, since the server owns every bound and the CLI checks no length of its own; the raw post answers 413 `CAP_EXCEEDED`; the issue still lists versions 2 and 1 |
| `a3-a-record-another-session-wrote-is-refused-at-completion` | a `plan` record written under another session; the planner's completion naming it | 403 `HANDOFF_SESSION_MISMATCH` naming both sessions; for three seconds the issue stays in `planning` |
| `a3-control-the-planners-own-record-moves-the-issue-to-implementing` | the planner's own `handoff-write` and the same completion naming that record | 200 and the issue in `implementing` |
| `a7-a-record-the-daemons-session-wrote-is-refused-the-tester-writes-it-again-and-the-reviewer-is-told-it` | a `test` record posted to Dispatch's own handoff route with the daemon's session `legion-daemon:<PROJECT>` as its actor, the author of the records the issues carry from before handoffs moved to Dispatch (the `dispatch` CLI is this proof's worker side and refuses a session id with a colon in it); the tester's completion naming that record; the tester's `handoff-read` and `handoff-write` of the body it read; its completion naming the rewrite with verdict `pass` | Dispatch holds the record as version 1 under that session, the body byte for byte; the completion is refused 403 `HANDOFF_SESSION_MISMATCH` naming that session and the tester's, the issue still in `testing`; the rewrite is version 2 under the tester's session with the same body; the pass moves the issue to `reviewing`, and the reviewer the daemon starts is prompted with a task naming `Handoff: test version 2 (dispatch handoff-read --issue <KEY> --phase test --version 2)`, which its own `handoff-read --version 2` reads as the tester's |
| `handoff-not-new-the-implementers-round-1-record-is-refused-in-round-2` | the implementer's round-1 record and completion; the tester the daemon starts, prompted with its task, failing the round with its own record; the implementer's round-2 completion naming its round-1 record; then a new record and its completion | `testing`, then `implementing` again with the implementer prompted its round-2 task; 409 `HANDOFF_NOT_NEW` naming the round-1 record with the issue still `implementing`; the control 200 and `testing` |
| `completion head` | three `handoff-write`s on an issue of the step's own, one per phase word, each body naming a head of the run's own (40 lower-case hexadecimal characters derived from the run's issue key and that word); `completion-head.ts` under bun for the tester, the planner and the reviewer, each reading the record of its own phase; then the same three on a second issue whose records name no head | each role's printed completion carries that role's own phase's head as `commit`, beside that record's id and version; the control's three print `handoffId` and `handoffVersion` alone, with no `commit` in them at all |
| `a10-control-with-dispatch-up-the-first-write-succeeds` | the planner's first `handoff-write` with Dispatch up | version 1 |
| `a10-with-dispatch-stopped-the-write-fails-and-the-completion-is-refused` | the Dispatch process stopped (SIGINT); the planner's `handoff-write`; its completion naming the version 1 that exists | the CLI exits non-zero naming the failed connection (`Unable to connect`); 502 `DISPATCH_READ_FAILED` naming the refused dial; the issue still `planning` |
| `a10-dispatch-restarted-the-retried-write-and-the-completion-land` | Dispatch started again on the same database and port; the same `handoff-write`; its completion | version 2; 200 and `implementing`; `GET /api/v1/issues/<KEY>/handoffs`, the list Conversation reads, holds version 2 by the planner's session newest, then version 1 |

What the proof stands in for lies outside the records:
the broker is a native `nats-server`; GitHub is one REST stand-in, the daemon's (each repository with default branch `main`, nothing else);
the Apps' tokens are placeholders; Envoy's listener is the package's `noticeListener`;
and no agent runs: each claim is launched by the package's fake runtime, which provisions its own workspace.
The issues, pull requests, slots and the claims the boot relaunches are seeded through the store, as every daemon test seeds its fixture.
`HANDOFF_RECORDS_EVIDENCE_DIR` (default a fresh directory under `TMPDIR`, kept and printed) keeps the transcript, the `nats-server`'s log, the daemon's own, Dispatch's (`dispatch.log`) and the driver's output.

## left-session-claims.sh

```sh
LEGION_TEST_PG_DSN=postgres://<user>@127.0.0.1:<port>/<database>?sslmode=disable \
  [LEGION_E2E_NATS_BIN=<nats-server>] bash scripts/e2e/left-session-claims.sh     # → "left session claims e2e: PASS in <n>s", exit 0
LEGION_TEST_PG_DSN=… \
  bash scripts/e2e/left-session-claims.sh --base-commit <rev>     # → "left session claims negative control: PASS in <n>s", exit 0
```

dispatch://INFRA-3144's check `c-live-proof` (its R1, R2 and R5): the daemon releases the Dispatch claim of a session it has left behind, a move out of the workflow releases the claim of its tree's session, and a release that leaves a claim on purpose says why in the issue's record.
It runs on any Linux host with `go`, `git`, `jj` 0.38 or later (the daemon's boot refuses to start without them), `awk`, `bun` (after `bun install` at the checkout's root) and `python3` (for [`lib/loopback-dsn.py`](#libloopback-dsnpy)), and `tar` for the negative control — no Docker, no cluster, no GitHub, no deployed Dispatch.
`LEGION_TEST_PG_DSN` is required and means what it means for [`handoff-records.sh`](#handoff-recordssh): the driver also creates Dispatch's own database on that server and drops it on exit, so the DSN's role must be allowed to create and drop databases and the server must offer `pgvector`, and its host must be loopback.
The script starts no database, and the broker is the run's own, as for [`child-adoption.sh`](#child-adoptionsh).
Most of a run is building Dispatch, the listener and the driver.
The four checks are [`lib/live-daemon-proof.sh`](#liblive-daemon-proofsh)'s;
before them the script refuses a host with no `bun` or no `node_modules` (`require_dispatch_cli`), and exports `LEGION_E2E_REPO_ROOT`, the checkout the driver builds Dispatch and the listener from and runs the CLI out of.

| check | what it holds |
| :--- | :--- |
| `prerequisites` | as for [`handoff-records.sh`](#handoff-recordssh) |
| `broker` | that `nats-server`, with JetStream, listening on 127.0.0.1 and ready |
| `driver` | a test binary of `TestLeftSessionClaimsLive` (`internal/daemon/left_session_claims_live_test.go`, `-tags e2e`) |
| `proof` | the three steps below, each printing what it drove and what it read back between its own `== <name>` and `ok <name>`, or `FAIL <name> at <assertion>` |

The rig is the person-handover proofs' (`internal/daemon/person_handover_scratch_dispatch_test.go`), as [`register-gate-basis.sh`](#register-gate-basissh) runs it, with `newPersonHandoverRigOn` at the script's broker and checkout:
the real Dispatch server `packages/envoy` builds, with the agent token the daemon's `dispatch_token_file` carries, the trusted identity header a person's act goes through, its events on the broker and a database of its own;
and the daemon in the driver's process, booted through `run` with `dispatch_url` at that server, reading those events, on a database of its own, with a cap of three and the design gate off, so a root's architect's own registration of its design opens its tree and starts its planning.
Dispatch judges a session's claim by that session's record in the Envoy registry, which it reads from the listener by id, and refuses to judge one whose listener does not answer (`claimBlockedBy` and `fetchHolderLiveness` in `packages/envoy/internal/dispatch/api/issue_claim.go`).
So the driver starts the Envoy listener `packages/envoy` builds on the same broker first (`startSessionsListener`, as [`approved-version-news.sh`](#approved-version-newssh)'s part two starts it), and starts Dispatch with `ENVOY_URL` at it.
A session comes up as a pane's plugins bring it up: registered with the daemon (`POST /legion/v1/claims/register`) under a session the step names, then with the listener (`POST /v1/interests/subscribe`, asking for its own consumer), which then reads it `live`.
Its process ends with that registration: `DELETE /v1/sessions/<id>`, which a plugin sends at its stop and the daemon's clean stop sends for a role whose process it found gone, after which `GET /v1/registry/<id>?include=unresponsive`, the read Dispatch makes, answers 404, and Dispatch reads the session gone.
Each claim of a session is the real `dispatch` CLI (`bun packages/envoy-client/bin/dispatch.ts`) run as that session, as [`handoff-records.sh`](#handoff-recordssh) runs it;
a person's claim and each move are Dispatch's own routes under the trusted identity header, the person `smoke`;
the controller's `fresh_session` is `POST /legion/v1/claims/fresh-session` under a controller grant minted with the operator's bearer.
Each step runs as a subtest of its own, so a step that fails ends there, printing the assertion it failed at, and the next one runs.

| step | driven by | read back as |
| :--- | :--- | :--- |
| `a-fresh-session-releases-the-left-session` | a session creates a root with the `legion` label, the person sets it todo, the daemon admits it and launches its architect, which comes up as session S1 and registers the root's primary document, so the root plans; S1 claims the root with `dispatch claim`; S1's registration on the listener ends; the controller's `fresh_session` on the root's architect; the daemon launches it again and it comes up as session S2, which claims nothing | the claim records S2; Dispatch's events of the root hold an `issue.released` whose actor is the daemon's own session `legion-daemon:<PROJECT>` and whose previous claim is S1's (`released`), waited for two minutes at most; `dispatch read --issue <root>` prints `Claimed by: nobody` (`claimed-by-nobody`) |
| `a-move-releases-its-trees-claim` | a second root brought to planning the same way, its architect on session S3, which claims it; S3's registration ends; the person moves the root to `backlog` and leaves it there, and the daemon records it out of the workflow | the same `issue.released`, by the daemon's session of S3's claim (`released`); `Claimed by: nobody` (`claimed-by-nobody`); `GET /legion/v1/issues/<key>/record` names no `claimLeft` (`no-claim-left`); Dispatch still shows the root in `backlog` (`left-in-backlog`) |
| `a-persons-claim-stays-with-its-reason` | a third root brought to planning the same way; the person claims it (`POST /api/v1/issues/<key>/claim`) and moves it to `backlog` | the record names `claimLeft` with holder `user:smoke`, reason `person` and an `at` between the move and the read, read as plain JSON, as a role's `read_record` hands it on (`claim-left`), waited for two minutes at most; for three seconds after that Dispatch shows the person's claim, its events hold no `issue.released`, and `dispatch read` prints `Claimed by: smoke since <at>` (`claim-stays`); stating `Legion-Plugin-Contract` at the number this build gives the `claim-left` entry, read at run time from `api.NumberedEntries` as `legion version --contracts` prints it, the record names `claimLeft` (`served-at-the-entry`), and stating the number just below it, it names none (`none-below-the-entry`) |

What the proof stands in for lies outside the release:
GitHub is one REST stand-in (`blockersGitHub`), the Apps' tokens are placeholders, and the package's fake runtime launches every claim, so no agent runs.
The daemon's own Envoy address is the rig's default, not the run's listener, so its notices and clean stops are no part of what Dispatch reads here.

`--base-commit <rev>` is the change's negative control, run by hand from a full checkout: it takes `<rev>` from this repository's own history, which a shallow CI checkout carries none of, so `e2e.yaml`'s hosted job runs the proof without it.
It takes the tree of that commit with `git archive` into a directory of the run's own under `TMPDIR`, lays this checkout's driver file over it, gives it node_modules of its own with `bun install --frozen-lockfile`, and makes the same four checks there in a subshell whose root is that tree, so the daemon, the driver, Dispatch, the listener and the CLI are the base's.
The driver names no Go symbol the base lacks: it reads `claimLeft` from the record route as plain JSON and the `claim-left` entry's number at run time, so it builds over the base.
That run must fail, and the script's `negative-control` check reads its `proof.log` for `a-fresh-session-releases-the-left-session` failing at `released` and `a-persons-claim-stays-with-its-reason` at `claim-left`, and prints what `a-move-releases-its-trees-claim` did there as it came.
An empty `<rev>` is refused with exit 2; the DSN is read with the same loopback guard before the tree is taken, and a refusal of the base run (exit 2) is the script's own exit 2; and a `proof.log` an earlier run left in the evidence directory is removed before the base run, so only that run's steps are read.
`LEFT_SESSION_CLAIMS_EVIDENCE_DIR` (default a fresh directory under `TMPDIR`, kept and printed) keeps the transcript, the `nats-server`'s log, the daemon's own (`daemon.log`, its JSON log at debug), Dispatch's (`dispatch.log`), the listener's (`listener.log`) and the driver's output, and with `--base-commit` the base run's and the negative control's own transcript.

## register-gate-basis.sh

```sh
LEGION_TEST_PG_DSN=postgres://<user>@127.0.0.1:<port>/<database>?sslmode=disable \
  [LEGION_E2E_NATS_BIN=<nats-server>] [REGISTER_GATE_BASIS_ACROSS_PROJECTS=1 REGISTER_GATE_BASIS_LINK=sql] \
  bash scripts/e2e/register-gate-basis.sh     # → "register gate basis e2e: PASS in <n>s", exit 0

# Across projects through Dispatch's own parent route, on this checkout's Dispatch, which takes a
# parent of another project (register-gate-basis-across-projects.sh, the run CI makes, sets both).
# With REGISTER_GATE_BASIS_DISPATCH_ROOT at a Dispatch from before that change, it fails at `world`.
LEGION_TEST_PG_DSN=postgres://<user>@127.0.0.1:<port>/<database>?sslmode=disable \
  [LEGION_E2E_NATS_BIN=<nats-server>] REGISTER_GATE_BASIS_ACROSS_PROJECTS=1 REGISTER_GATE_BASIS_LINK=route \
  bash scripts/e2e/register-gate-basis.sh     # → "register gate basis e2e: PASS in <n>s", exit 0
```

dispatch://INFRA-3320's check k8: a root architect's own `legion` tool makes the registration that R1 takes, which opens the root's design-gate step on an ancestor's approval.
It runs on any Linux host with `go`, `awk`, `bun` (after `bun install` at the checkout's root) and `python3` (for [`lib/loopback-dsn.py`](#libloopback-dsnpy)) — no Docker, no cluster, no GitHub, no deployed Dispatch.
`LEGION_TEST_PG_DSN` is required and names the PostgreSQL the daemon migrates and runs on;
the driver also creates Dispatch's own database on the same server and drops it on exit, so the DSN's role must be allowed to create and drop databases, and the server must offer the `pgvector` extension Dispatch's migrations create.
That server must be this machine's: the DSN's host must be loopback, and `prerequisites` refuses one that is not with exit 2, before the driver is built and before the broker starts.
The script starts no database.
The broker is the run's own, as for [`child-adoption.sh`](#child-adoptionsh);
a `LEGION_TEST_NATS_URL` in the caller's environment is not read.
A run takes one to five minutes, most of it building the driver and Dispatch.
The four checks are [`lib/live-daemon-proof.sh`](#liblive-daemon-proofsh)'s;
before them the script refuses a host with no `bun`, no `node_modules` at the checkout's root or at the root of the tool's checkout, no driver file in the tool's checkout, a `REGISTER_GATE_BASIS_TOOL_ROOT` or `REGISTER_GATE_BASIS_DISPATCH_ROOT` that is not a directory, or no `packages/envoy/go.mod` in the Dispatch checkout, with exit 1;
and a `REGISTER_GATE_BASIS_ACROSS_PROJECTS` that is neither `1` nor empty, and a `REGISTER_GATE_BASIS_LINK` that is neither `route` nor `sql`, or `sql` without `REGISTER_GATE_BASIS_ACROSS_PROJECTS=1`, with exit 2.
It exports `LEGION_E2E_REPO_ROOT`, this checkout, `LEGION_E2E_DISPATCH_ROOT`, the checkout the driver builds Dispatch from and runs it in (`REGISTER_GATE_BASIS_DISPATCH_ROOT`, this checkout by default; a relative path is read from the directory the script runs in; it needs no `bun install`), `LEGION_E2E_TOOL_ROOT`, the checkout whose tool it runs (`REGISTER_GATE_BASIS_TOOL_ROOT`, this checkout by default), for `REGISTER_GATE_BASIS_ACROSS_PROJECTS=1`, `LEGION_E2E_ACROSS_PROJECTS=1`, the run across two projects, and, for `REGISTER_GATE_BASIS_LINK=sql`, `LEGION_E2E_PARENT_LINK=sql`, which writes each parent of another project in the scratch Dispatch's database.
When the first `bun` on `PATH` is a script or mise itself, as on a devbox, the script puts the directory of the real `bun` that `mise which bun` names first on `PATH`, which the driver hands the tool's `bun`: under the run's own `HOME` a mise shim finds the operator's mise config untrusted and exits 1 before `bun` starts.
A real `bun`, such as CI's, is left alone.

| check | what it holds |
| :--- | :--- |
| `prerequisites` | `LEGION_TEST_PG_DSN` is set (the DSN itself is not printed), `go`, `awk` and `python3` are on PATH, the DSN names a loopback host ([`lib/loopback-dsn.sh`](#libloopback-dsnsh)'s `require_loopback_dsn` reads it, and a host that is not `127.0.0.1`, `localhost` or `::1` ends the run with exit 2 before the driver is built), and a `nats-server` is named or installed |
| `broker` | that `nats-server`, with JetStream, listening on 127.0.0.1 and ready |
| `driver` | a test binary of `TestRegisterGateBasisToolLive` (`internal/daemon/register_gate_basis_live_test.go`, `-tags e2e`) |
| `proof` | the steps below, each printing what it drove and what it read back between its own `== <name>` and `ok <name>` |

The rig is the person-handover proofs' (`internal/daemon/person_handover_scratch_dispatch_test.go`), which `newPersonHandoverRigOn` points at the script's broker and the Dispatch checkout, or, across projects, `newProjectRigOn` with project `LEGION`:
the real Dispatch server the Dispatch checkout's `packages/envoy` builds, with the agent token the daemon's `dispatch_token_file` carries, the trusted identity header a person's act goes through, its events on the broker and a database of its own;
and the daemon in the driver's process, booted through `run` with `dispatch_url` at that server, reading those events, on a database of its own.
The tool is `packages/pi-legion`'s `createLegionTool`, which [`packages/pi-legion/test/register-gate-basis-driver.ts`](../../packages/pi-legion/test/register-gate-basis-driver.ts) builds under bun for each call:
the plugin's own daemon client (`createLegionDaemonClient`) at the daemon's API, envoy-client's `DispatchClient` at the scratch Dispatch with the agent bearer a pane's `DISPATCH_TOKEN` carries, and the claim the daemon registered for the root's architect — its session, secret, claim token and generation, handed on stdin — from which the tool mints each grant in its own process, as a pane's tool does.
Each client records every request it sends, and the driver prints the tool's answer and those requests as one JSON object.
Bun runs with `PATH` and a home and temporary directory of the run's own, and nothing else of the caller's environment.

Each step prints what it proves as its first line.

| step | driven by | read back as |
| :--- | :--- | :--- |
| `world` | a session creates R with the `legion` label, the person sets it todo, and the daemon admits it and launches its architect, whose session the rig registers as the plugin's boot does; a session creates P with the label and a primary document marking `p1` to `p3`, and the person sets P in progress, approves its latest version and sets it as R's parent; R's Verification document gets one check serving `p2` | R recorded with a slot, its spec step `unregistered`, no gate fact |
| `registration` | the tool's `register_gate` with `issue` R, `artifactId` `spec`, `version` 1, `step` `spec`, `basis` `dispatch://<P>/spec`, `basisVersion` the version the person approved, and a `reason` | a success; the daemon was sent `POST /legion/v1/grants` and `POST /legion/v1/gates/register` and nothing else, and Dispatch a read of P, where the reference is looked up; `GET /legion/v1/state` shows R in `planning` with its spec step `open_on_basis` on P's primary document at that version, approved by `user:smoke`; R's architect has one `design-approved` notice naming P's document as the basis, and R one message starting `Design gate opened on an ancestor's approval.`; R's gate row holds the basis, with the tool's reason and the architect's session; one gate fact |
| `refusal` | a session inserts an ask block (`wave`) into R's spec, Dispatch opens its ask, and the tool makes the same call at the version that holds the block | the tool's refusal, `legion register_gate was not called: spec.md (version <n>) has 1 open ask block`, naming block `wave` and its ask, with no request sent to the daemon; R's record (phase, status, generation, view fact, Dispatch sequence), its gate rows, its gate facts and R's Dispatch issue as they were before the call |

With `REGISTER_GATE_BASIS_ACROSS_PROJECTS=1` the daemon is project `LEGION`'s, with a cap of three, and its controller ticks only when the driver hands it a moment (`overrides.controllerTicks`).
The roots R, R2 and R3 are issues of `LEGION`, and P, P2 and P3, the issues they rest on, are issues of a second project of the same Dispatch, `OTHR`, which no daemon runs.
In `world` the person sets P as R's parent through Dispatch's own route, `PATCH /api/v1/issues/<R>` with `parent`; a Dispatch that takes no parent of another project answers `400 PARENT_INPUT` `parent must be in the same project`, and the run fails there.
With `REGISTER_GATE_BASIS_LINK=sql` each of the three links, R under P, R2 under P2 and R3 under P3, is instead a write of the root's `parent_key` straight into the scratch Dispatch's database (`linkAcross` of `internal/daemon/basis_gate_scratch_dispatch_test.go`, which the daemon's own tests of a parent of another project write it with).
That write makes no event, so the daemon reads each link only from Dispatch itself, at the registration and at the controller tick, and the run passes on a Dispatch that refuses the link on every route.
It proves less than the run through the route:
no event of a parent in another project reaches the daemon, so the daemon's handling of such an event (a root moved under a parent of another project) is not exercised, and is held by the daemon's own tests instead (`TestARootMovedUnderAParentOfAnotherProjectKeepsWhatAMoveToNoParentKeeps`);
of its five steps, only `pending` separates this daemon from the one before its cross-project change, as that section's negative control shows;
and `accepted` writes P3's `retro` with the client call `sign_off` makes (`SetAcceptanceStatus`), not through P3's own daemon's `sign_off`, since no daemon of `OTHR` runs; `sign_off`'s own write and its refusals are held by the daemon's tests (`TestRegistrationIsRefusedOnceAnotherProjectsDaemonAcceptsTheAncestor`, `TestSignOffAndCloseRootRefuseAChildOfAnotherProjectFiledAfterTheTick`).
In `registration` the message on R names P on its line `- The ancestor is <P>.`, as `scripts/dispatch/cross-project-basis-census.ts` reads it.
Two steps follow `refusal`:

| step | driven by | read back as |
| :--- | :--- | :--- |
| `pending` | a session creates P2 in `OTHR` with the label and a primary document marking `q1` and `q2`, and opens its approval request; R2, labelled and admitted, is set under P2, and its one check serves `q1`; the tool registers R2 on `dispatch://<P2>/spec` at version 1, the version the request asks about; the person approves P2, and a session retitles R2; the driver then hands the daemon one controller tick | the registration a success after one grant and one registration; R2's spec step `pending_on_basis` on P2's request, its gate row's basis pending, one gate fact; after the approval and the retitle, applied, the step still pending and no tick applied; after the tick, R2 in `planning` with its step `open_on_basis` on P2's approved version, one `design-approved` notice naming it, and one message naming P2 as the ancestor |
| `accepted` | a session creates P3 in `OTHR` with the label and a primary document marking `u1` and `u2`; the person sets it in progress and approves its latest version; its status is then written `retro` as P3's daemon's `sign_off` writes it (`SetAcceptanceStatus`, with `refuse_open_foreign_children`); R3, labelled and admitted, is set under P3, and its one check serves `u1`; the tool registers R3 on P3's approved version | the tool's error, `POST /legion/v1/gates/register failed with 409 BASIS_ACCEPTED`, naming P3 retro in Dispatch, after one grant and one registration sent to the daemon; no gate row and no gate fact of R3, its spec step `unregistered` |

What the proof stands in for lies outside the registration:
GitHub is one REST stand-in (`blockersGitHub`), the Apps' tokens are placeholders, the package's fake runtime launches the architect, and Envoy's listener answers nothing, so every notice stays in the daemon's outbox to be read.
`REGISTER_GATE_BASIS_EVIDENCE_DIR` (default a fresh directory under `TMPDIR`, kept and printed) keeps the transcript, the `nats-server`'s log, the daemon's own (`daemon.log`, its JSON log at debug, written when the driver ends), Dispatch's (`dispatch.log`), the driver's output, and the scratch Dispatch's whole event log, `dispatch-events.jsonl`.
The driver writes that log once the daemon has stopped and before Dispatch stops, from every page of `GET /api/v1/events/log`, one event to a line exactly as the route serves it; an empty log is a failure of the run.
`bun scripts/dispatch/cross-project-basis-census.ts --events-file <evidence>/dispatch-events.jsonl --project LEGION --project OTHR --json` reads it; on the run across projects it lists the two openings the run made, `registration`'s on R and `pending`'s on R2.

The negative control is the tool of the commit the branch starts from, whose `register_gate` takes no basis.
It runs as the same script, with `REGISTER_GATE_BASIS_TOOL_ROOT` at a copy of that commit holding this checkout's driver file:

```sh
base=$(mktemp -d "$TMPDIR/k8-base.XXXXXX")
git archive "$(jj log --no-graph -r 'fork_point(@ | main@origin)' -T commit_id)" | tar -x -C "$base"
cp packages/pi-legion/test/register-gate-basis-driver.ts "$base/packages/pi-legion/test/"
(cd "$base" && bun install)
LEGION_TEST_PG_DSN=postgres://<user>@127.0.0.1:<port>/<database>?sslmode=disable \
  REGISTER_GATE_BASIS_TOOL_ROOT="$base" bash scripts/e2e/register-gate-basis.sh     # → "register gate basis e2e: FAIL at proof after <n>s", exit 1
```

Dispatch, the daemon and the world are this checkout's in both runs, and only the tool differs.
The run fails at the registration step, and `proof.log` holds that tool's own refusal, `register_gate does not accept field "basis"; register_gate does not accept field "basisVersion"; register_gate does not accept field "reason"; it takes issue, artifactId, version, step`, with no request sent to the daemon or to Dispatch.

Across projects, the negative control is a Dispatch that takes no parent of another project: the same run, with `REGISTER_GATE_BASIS_DISPATCH_ROOT` at a checkout of the commit before the change that lets a parent be in another project.

```sh
dispatch_base=$(mktemp -d "$TMPDIR/dispatch-base.XXXXXX")
git archive <commit> | tar -x -C "$dispatch_base"
LEGION_TEST_PG_DSN=postgres://<user>@127.0.0.1:<port>/<database>?sslmode=disable \
  REGISTER_GATE_BASIS_ACROSS_PROJECTS=1 REGISTER_GATE_BASIS_DISPATCH_ROOT="$dispatch_base" \
  bash scripts/e2e/register-gate-basis.sh     # → "register gate basis e2e: FAIL at proof after <n>s", exit 1
```

The daemon, the tool and the world are this checkout's in both runs, and only Dispatch differs.
The run fails at `world`, and `proof.log` holds Dispatch's answer to R's link under P: `= 400 {"code":"PARENT_INPUT","error":"parent must be in the same project"}`.

With `REGISTER_GATE_BASIS_LINK=sql` the Dispatch is no longer what the run proves, so its negative control is the daemon of the commit before the daemon's cross-project change.
It runs as the same script from a copy of this checkout whose `packages/daemon` is that commit's, with this checkout's driver (`internal/daemon/register_gate_basis_live_test.go`), its rig (`internal/daemon/person_handover_scratch_dispatch_test.go`) and `linkAcross` copied in, and the two seams the driver drives that the older daemon lacks ported unchanged: `overrides.controllerTicks` with its branch in `workflowRuntime.tickController`, and `dispatch.HTTPClient.SetAcceptanceStatus`, which the driver writes P3's acceptance with and which no code of that daemon calls.
Dispatch and the tool stay this checkout's (`REGISTER_GATE_BASIS_TOOL_ROOT` at this checkout).
The run passes `world`, `registration` and `refusal`, and fails at `pending`: the daemon applies the one controller tick after the person's approval (its log holds `workflow: the status repair ran` with `trigger` `tick`) and R2's step still waits, so `proof.log` ends that step with `Legion did not <R2> to start planning on the approval of <P2>`.

## register-gate-basis-across-projects.sh

```sh
LEGION_TEST_PG_DSN=postgres://<user>@127.0.0.1:<port>/<database>?sslmode=disable \
  [LEGION_E2E_NATS_BIN=<nats-server>] bash scripts/e2e/register-gate-basis-across-projects.sh     # → "register gate basis e2e: PASS in <n>s", exit 0
```

[`register-gate-basis.sh`](#register-gate-basissh) with `REGISTER_GATE_BASIS_ACROSS_PROJECTS=1` and `REGISTER_GATE_BASIS_LINK=route`, set whatever the caller's environment holds, and nothing else:
the steps, the checks, the evidence and the negative control are that section's.
It proves the cross-project gate end to end on the Dispatch this checkout builds, which takes a parent of another project through its own route, so `e2e.yaml` runs it on a hosted runner, from its row of `.github/e2e-scripts.json`.
On a Dispatch from before that change the run fails at `world`.

## parent-waits.sh

```sh
LEGION_TEST_PG_DSN=postgres://<user>@127.0.0.1:<port>/<database>?sslmode=disable \
  [LEGION_E2E_NATS_BIN=<nats-server>] bash scripts/e2e/parent-waits.sh     # → "parent waits e2e: PASS in <n>s", exit 0
```

dispatch://INFRA-3320's check k14: a parent starts no phase while a Dispatch child of it is open (R9), its worker and its architect are told (R10), it waits holding no slot (R11), and once no open child is left it comes back as the step its return takes (`record.ReturnStep`: the start it held, or for a held testing, reviewing or accepting the first step of its walk after the implementer's), on a task that names each child that merged during the wait and asks for no forward merge (R12).
Runs on any Linux host with `go`, `awk` and `python3` (for [`lib/loopback-dsn.py`](#libloopback-dsnpy)) — no Docker, no cluster, no agent, no GitHub — so a Legion pod, CI and a devbox all run it.
`LEGION_TEST_PG_DSN` is required and names the PostgreSQL the daemon migrates and runs on;
the script starts none.
The DSN's host must be loopback: `prerequisites` refuses one that is not with exit 2, before the driver is built and before the broker starts.
The broker is the run's own, as for [`child-adoption.sh`](#child-adoptionsh).
A measured run in a pod took 64 s, 48 s of it building the driver and 9 s the proof itself.
The four checks below are [`lib/live-daemon-proof.sh`](#liblive-daemon-proofsh)'s, the run `conflict-no-takeover.sh` and `child-adoption.sh` make too.

| check | what it holds |
| :--- | :--- |
| `prerequisites` | `LEGION_TEST_PG_DSN` is set (the DSN itself is not printed), `go`, `awk` and `python3` are on PATH, the DSN names a loopback host ([`lib/loopback-dsn.sh`](#libloopback-dsnsh)'s `require_loopback_dsn` reads it, and a host that is not `127.0.0.1`, `localhost` or `::1` ends the run with exit 2 before the driver is built), and a `nats-server` is named or installed |
| `broker` | that `nats-server`, with JetStream, listening on 127.0.0.1 and ready |
| `driver` | a test binary of `TestParentWaitsLive` (`internal/daemon/parent_waits_live_test.go`, `-tags e2e`) |
| `proof` | the four steps below, each printing what it drove and what it read back between its own `== <name>` and `ok <name>` |

The driver boots the whole daemon through `run`, the function `legion start` calls, over that PostgreSQL and that broker, and seeds one root R implementing on an open pull request at `pw1` with base `main`, holding its tree's slot, its design gate approved, its implementer's claim mid-launch, serving run 1, and its architect's claim mid-launch, both of which the boot relaunches.
R's implementer has no phases row, so its implementing phase stands under way with no start written and not delivered: the case where the admission pass stops a worker in the middle of its phase.
The child C is on the Dispatch stand-in alone, unlabelled in backlog under R, as an architect files a child it has not released;
the stand-in lists no issue at boot, so the daemon has no record and no mirror row of C until its release.
Facts enter only as production's do:
C's moves as `notifications.dispatch.issue.…` envelopes on the `ENVOY_NOTIFICATIONS` stream, and the opening and the merge of C's pull request as `notifications.github.….pr.<n>` envelopes on the same stream;
the daemon's own HTTP routes for each role's registration, readiness and grants, the architect's `release_children` and the implementer's completion;
and the daemon's worker stream for the implementer's turns, which the driver speaks as `legion worker-shim` does (`shimwire` frames).
Each step prints `GET /legion/v1/state`'s `admission` member as the route served it, and R's and C's phase, status, tree, slot, implementer and phase entries, which is the answer the step was judged on.

| step | driven by | read back as |
| :--- | :--- | :--- |
| `step1-a-root-in-implementing-holds-a-slot-and-its-implementer-is-registered` | the architect's and the implementer's registration and readiness on the launches the boot made, and the implementer's `agent_start` of a turn of its own | R in `implementing` with a slot and in `admission.active`, its implementer `working` on its registered session, its architect on its own, nothing in `admission.blocked`, and no record of C |
| `step2-a-released-child-moves-the-root-to-awaiting-children-and-its-worker-and-architect-are-told` | the architect's `POST /legion/v1/waves/release` of C, then Dispatch's echo of the release's write (status todo under R, actor `legion-daemon:<project>`, the next sequence) | 200, and the Dispatch stand-in took the release's status write of C to todo; one message on `notifications.role.<R's implementer's claim>` saying the daemon ended its implementing phase, that R is in `awaiting_children`, that a completion of implementing is refused `HANDOFF_NOT_CURRENT_PHASE` and that the next task comes once the children are finished, naming `C (todo)`, printed in full; R in `awaiting_children`, status `in_progress`, with no slot, in `admission.blocked` waiting on C and in neither `admission.active` nor `admission.waiting`, and C recorded in R's tree; one `awaiting-children` notice on R's architect topic saying R holds the start of implementing, naming `C (todo)`; over three seconds no second message and no second notice, and the implementer's claim still `working` its turn |
| `step3-the-implementers-completion-of-the-ended-phase-is-refused` | from that turn, the implementer's own implement record and its `POST /legion/v1/handoff/complete` naming it at `pw1`; then its `agent_end` | `409 HANDOFF_NOT_CURRENT_PHASE` in the engine's words; over three seconds R stays in `awaiting_children` with no slot |
| `step4-the-childs-merge-and-done-take-the-root-back-to-implementing-naming-the-child` | GitHub's events of the opening of C's pull request and of its merge into `main`, then Dispatch's event of a person's move of C to done | C's pull request recorded open, then merged; C at `done`; R in `implementing` with a slot, out of `admission.blocked`, its implementer given the phase entry the return raised; the implementer's connection is sent its start, the task R held, ending with `These Dispatch children of R merged during the wait: C (pull request #<n>).` and asking for no merge of the default branch, printed in full |

What the proof stands in for lies outside the change:
the broker is a native `nats-server`, Dispatch is the board the whole-daemon drivers share (`liveDispatch`, in `internal/daemon/dispatch_board_test.go`), Envoy's listener is the package's `noticeListener`, GitHub is the harness's REST stand-in for R's pull request (`liveGitHub`, in `internal/daemon/live_issue_proof_test.go`) grown by the default branch's ref and the create of the issue branch C's first phase asks for, the two Apps' tokens are placeholders, and no agent runs:
every claim is launched by the package's fake runtime, which provisions its own workspace so the daemon clones nothing, and each role the proof acts as is driven over the daemon's own worker stream and HTTP routes.
R, its pull request, its slot, its design gate and the two claims the boot relaunches are seeded through the store, as every daemon test seeds its fixture;
C is recorded by the daemon from its own release and envelope.
The configuration, the store and its migrations, the HTTP API, the claim supervision and its worker stream, `openWorkflow`, the JetStream consumers, the admission pass and the outbox lanes — the role-message lane among them — are the real ones.
`PARENT_WAITS_EVIDENCE_DIR` (default a fresh directory under `TMPDIR`, kept and printed) keeps the transcript, the `nats-server`'s log, the daemon's own, which the driver writes through `LEGION_E2E_DAEMON_LOG`, and the driver's output.

The negative control is `record.ChildOpen` (`internal/record/children_first.go`) made to answer false for every child:
the run fails at step 2, `timed out waiting for a message on <R>'s implementer's role topic notifications.role.<R's implementer's claim> after the release of <C>`, and prints `parent waits e2e: FAIL at proof after <n>s`, exit 1.

## approved-version-news.sh

```sh
LEGION_OMP_PATH=/opt/omp/bin/omp ANTHROPIC_BASE_URL=<model gateway> \
  LEGION_TEST_PG_DSN=postgres://<user>@127.0.0.1:<port>/<database>?sslmode=disable \
  [LEGION_E2E_NATS_BIN=<nats-server>] [APPROVED_VERSION_NEWS_MODEL=<model>] \
  [APPROVED_VERSION_NEWS_MODEL_KEY_FILE=<file>] [APPROVED_VERSION_NEWS_GATEWAY_AUDIENCE=<gateway audience>] \
  [APPROVED_VERSION_NEWS_STEP=a4|off|answers] [APPROVED_VERSION_NEWS_ARM=head|base] [APPROVED_VERSION_NEWS_RUNS=<n>] \
  bash scripts/e2e/approved-version-news.sh [--part one|both] [--control | --base-commit <rev>]
# → "approved version news e2e: PASS in <n>s (assertions: <counted>/<expected>; part two: a4 head 3/3 (head only: the base arm passed 10 of 10 at 578c6abb, main meets R4 since #4203); off head 3/3, base <p>/<n> (…); answers head 3/3 (head only: the base arm passed 10 of 10 at 578c6abb, the daemon's news task states the rule in both arms); model calls: <n>)", exit 0
```

dispatch://INFRA-175's live proof, its check `c-live`: one approval request covers a root's spec and its Verification document, one approval opens both, a new version of either closes the gate, and an approved new version reaches the worker holding each affected issue's phase, naming what changed, without the daemon moving an issue or stopping a turn.
It is one script in two parts.
Part one is a driver with no agent, and proves what the daemon sends.
Part two is real Oh My Pi sessions, and proves what the prompts make an agent do with a new version, which no driver can stand in for.
A run of both parts is the default and the `c-live` command.
A run that sets `APPROVED_VERSION_NEWS_STEP`, `APPROVED_VERSION_NEWS_ARM` or `APPROVED_VERSION_NEWS_RUNS` is a measurement, not `c-live`, and its last line reads `MEASURED`, never `PASS` (part two, below).
`--part one` runs part one alone, and its last line says that part two did not run (`approved version news e2e: PASS in <n>s (assertions: <counted>/<expected>; part one alone, part two did not run)`).

It runs on any Linux host with `go`, `git`, `jj` 0.38 or later (the daemon's boot refuses to start without them), `tar`, `awk`, `bun` and `python3` (for [`lib/loopback-dsn.py`](#libloopback-dsnpy)) — no Docker, no cluster, no GitHub, no deployed Dispatch.
`LEGION_TEST_PG_DSN` is required and names a PostgreSQL on this machine:
the drivers create their databases there, Dispatch's and one for each daemon run, and drop them on exit.
The DSN's role must be allowed to create and drop databases.
The server must offer the `pgvector` extension that Dispatch's migrations create.
The `arguments` check refuses a DSN that is unset or whose host is not loopback with exit 2, before anything is built or extracted.
Part two also needs `LEGION_OMP_PATH` (an executable), `ANTHROPIC_BASE_URL` (the model gateway) and a model key, each refused with exit 2 when it is missing; part one needs none of them.
The model key is the key in the file `APPROVED_VERSION_NEWS_MODEL_KEY_FILE` names (default `/var/run/model-gateway-key/key`, where a Legion role pod mounts the gateway's key).
Where that file holds no key, `APPROVED_VERSION_NEWS_GATEWAY_AUDIENCE` names the audience the cluster model gateway takes a pod's identity token for, and part two runs on the pod's own Google identity token for that audience in its place:
a Kubernetes Job of the cluster's `builds` namespace that carries the deployment's gateway label (`<deployment domain>/model-gateway: "true"`) holds no key, and signs in to the cluster model gateway with that token.
The GKE metadata server mints the token, which lasts an hour, and `curl` fetches it.
The `gateway-token` check mints it into a key file of the run's own scratch, mode 600, before anything is built, and a refresher in the background mints it again whenever the token in that file has 40 minutes left (`gateway_keep_seconds`), until the script ends;
a mint that fails is said in the transcript and tried again 30 s later.
The driver's counting proxy reads the key file at each model request of part two and adds the key to the request it forwards, so a request made late carries the token minted last.
Each pane holds only a placeholder, so a session that prints its environment shows no key.
No key and no token is printed.
Part one's broker is the run's own, as for [`child-adoption.sh`](#child-adoptionsh).
A measured run of part one in a Legion worker pod took 146 s, 74 s of it the driver and most of the rest building the driver and Dispatch.
A measured run of both parts took 2774 s.
Part two's eighteen runs took 103 s to 178 s each, 2645 s in all, and made 248 model calls.
The negative control took 276 s, and two minutes of that was the bounded wait that its failure ends.
The run around each driver is [`lib/live-daemon-proof.sh`](#liblive-daemon-proofsh)'s four checks.
The script makes that run in a subshell of its own, so that it can read the run's outcome and the driver's output.
The script prints the last line itself, through [`lib/run-verdict.sh`](#librun-verdictsh).
That line reads PASS, the control's verdict or `MEASURED` only for a run that reached one of the script's two ends, each of which calls `run_end`: the exit of a run of part one alone, or the script's last statement.
A run a signal ended reads `FAIL at <check>`, naming the check it stopped in, since bash runs the exit trap with status 0 then, and keeps the signal's status;
an `exit 0` before either end reads FAIL and exits 1.
A refusal inside the lib, exit 2, is the script's exit 2 too.

| check | what it holds |
| :--- | :--- |
| `arguments` | `--part` is `one` or `both`; `--control` and `--base-commit` run part one alone, and `--part both` with either is refused; `LEGION_TEST_PG_DSN` is set and loopback; the base, when a run uses it, is the commit of this checkout `--base-commit` names, or else the parent of the first commit in `HEAD`'s history that adds a news mark, which the clone holds (`news_base`), and a part-two driver file that names no news mark, or that assigns one in a form the script does not read, fails the run with exit 1; part two's inputs are there when part two runs, its model key among them: a key file that holds a key, or else an audience of the pod's identity token in `APPROVED_VERSION_NEWS_GATEWAY_AUDIENCE`, of letters, digits and `._~:/-` alone, with `curl` on `PATH` to mint it, which fails the run with exit 1 otherwise; none of `APPROVED_VERSION_NEWS_STEP`, `APPROVED_VERSION_NEWS_ARM` and `APPROVED_VERSION_NEWS_RUNS` is set for a run of part one alone; anything else is refused with exit 2; and the jj the daemon runs, `LEGION_JJ_PATH` where it is set and the `jj` on `PATH` otherwise, is 0.38 or later, read from `jj --version` as the daemon's boot reads it, which fails the run with exit 1 otherwise (`check_jj`, [`lib/live-daemon-proof.sh`](#liblive-daemon-proofsh)'s) |
| `gateway-token` | when part two runs on the pod's identity token: the metadata server minted a JWT for the audience whose `exp` claim leaves it more than 40 minutes (`gateway_keep_seconds`), written to a key file of the run's own scratch under `TMPDIR`, mode 600, which is removed on any exit; a first mint that fails fails the run with exit 1, before anything is built; the check starts the refresher, which mints the next token when the one in the file has 40 minutes left and tries again 30 s after a mint that fails, until the script's exit stops it (`mint_gateway_token`, `refresh_gateway_token`); [`lib/approved-version-news-runs.test.ts`](lib/approved-version-news-runs.test.ts) drives the script's run of both parts over a stand-in `curl` that answers the metadata server with JWTs whose `exp` claim it sets, beside a run on a key file and a run with neither a key nor an audience |
| `plan` | when part two runs, before part one: part two's driver, built from this checkout with `-tags e2e` (`build_daemon_driver`), the one build both parts then run, prints its plan under `-part-two-plan` and makes no run, with no `LEGION_TEST_PG_DSN`, so it makes no database (`driver_plan`): a `plan step <word> <name> <arm>…` line for each step, in order, and `plan runs <n>`; it is read once with no pick, the plan of a full run, and, for a run that picks, once more with the run's pick; a pick the driver refuses (`plan refused: …`, a value that names no step, no arm or no count) is refused with exit 2, in the driver's words; a driver that prints no plan, or a plan of no step, a step of no arm or of an arm other than `head` and `base`, or no count, fails the run; `head_only` holds the measurement that retired each base arm, which the driver does not know, and the plan of a full run must agree with it (`check_plan`): a step the plan makes in the head arm alone that `head_only` holds no measurement for, a step it makes in both arms that `head_only` holds one for, and an entry of `head_only` for a step the plan does not make each fail the run, naming the step |
| `base-tree` | with `--control` or `--base-commit` alone: the base extracted with `git archive <rev> \| tar -x` into a scratch tree under `TMPDIR`, removed on any exit, with this checkout's part-one driver copied into it (its three files: the test, its steps and its seed), and a test file of the control's own for each seam the driver calls that the base lacks (`control_compat`), each named in the transcript |
| `prerequisites`, `broker`, `driver`, `proof` | [`lib/live-daemon-proof.sh`](#liblive-daemon-proofsh)'s, for part one over the build tree, which is this checkout or that scratch tree, and for part two over this checkout: in a run of both parts, `driver` notes the binary the `plan` check built and builds nothing, so the run builds the driver once; in a run of part one alone, the control's included, it builds the package's `-tags e2e` test binary from the build tree; and `proof` runs `TestAnApprovedVersionReachesItsHolderLive` (`internal/daemon/approved_version_news_live_test.go`) or `TestRealSessionsTellAndAnswerANewVersionLive` (`internal/daemon/approved_version_news_sessions_live_test.go`, under a deadline of 9 minutes for each run the driver's plan of this run makes and 20 more, 128 minutes for the twelve runs of a whole part two, which makes no base run of `a4` or `answers`; `part_two_deadline`) |
| `assertions` | each step of part one printed its `ok` line and as many `   assert <step>: …` lines as the script's `part_one_checks` says it makes, 53 in all; the count is made before the run's status is read, so the last line of a failed run names it too |
| `control` | with `--control` or `--base-commit` alone, in place of `assertions`: part one failed, its driver ran, its first `FAIL` line names `a2-the-reviewer-is-told-the-changed-sections`, that step's five setup checks held before it, and the line holds the one-approval check's own words, `waited … for a task queued for the reviewer of <key> behind its open turn; last seen: …` (`control_failure`); a pass, a failure before the driver ran (the build of the base tree among them), a killed or timed-out driver, a `FAIL` line naming another step, a failure inside A2's setup, and a failure at that check in other words, such as the line the driver prints when its harness fails because the base daemon died, are each `no control`; [`lib/approved-version-news-verdicts.test.ts`](lib/approved-version-news-verdicts.test.ts) (`bun test scripts/e2e/lib`) runs this decision, `control_verdict`, over driver output of each kind |
| `key-leak` | once part two ran: nothing of the model key occurs in the evidence directory, counted with `grep` reading what it looks for from a pipe or a file, so only the count is printed: a key file's first 8 characters, or, for a key file's key that is a JWT, its header, the part before its first dot (`key_leaks`, [`lib/live-daemon-proof.sh`](#liblive-daemon-proofsh)'s), or, for the identity token, the header of each token the run minted, which names the key Google signed it with and opens every token signed with that key, since a JWT's first 8 characters are those of every JWT whose header names its algorithm first; a key file it can no longer read, or that holds nothing, fails the check, naming the file |
| `part-two` | passed by a run of part one alone, which says part two did not run; otherwise, for each step the driver's plan of this run makes and each arm it makes that step in, `<step> <arm>: <p> of <n> runs that reached the assertion passed`, counted from the driver's `run <step> <arm> <n>: PASS` and `FAIL:` lines against the plan's count of runs, with each `SETUP:` or `HARNESS:` run named and not counted; every head run reached its assertion and passed, and a head run that did not fails the check, which names that run's line; the base arm bites for a step where a base run failed at its assertion, and a base arm that passed every run that reached its assertion is `no control` for that step, which the last line says and which fails nothing, as is a step whose base arm the pick leaves out; `a4` and `answers`, which a run that picks no arm makes in the head arm alone, each read `<word> head <p>/<n> (head only: …)` with the measurement that retired its base arm (its entry of `head_only`, `head_only_why`); a setup failure never makes the control bite; a run that sets any of the three variables that pick part two's runs reads `MEASURED` in place of PASS, and its part of the last line opens `a partial run picked by <each variable it set>`, then names each step and arm of a full run's plan the pick leaves out and its count of runs of each arm where it is not a full run's (`pick_said`) (`part_two_step`, `check_plan` and `part_two_deadline`, which [`lib/approved-version-news-verdicts.test.ts`](lib/approved-version-news-verdicts.test.ts) runs over driver output and plans of each kind, a full run's `a4` and `answers` and a pick of one arm among them; [`lib/approved-version-news-runs.test.ts`](lib/approved-version-news-runs.test.ts) drives the script's run of both parts over stand-ins, a full run, picks of `ARM=base`, `STEP=a4` and `RUNS=1`, a pick whose head run fails, and plans that add a step, give `a4` its base arm back or refuse the pick) |

### Part one

Nothing of the approval path is stood in for.
The driver builds `packages/envoy`'s `cmd/dispatch` and runs it on a database of its own.
Its events go to the run's `nats-server` (`NATS_URLS`), and it takes the trusted identity header and the agent token the daemon presents.
This is the form `startScratchDispatchWithNATS` starts.
The driver starts it through the options that helper wraps, so that Dispatch runs in the checkout the script names and writes `dispatch.log` beside the daemon's log.
The person `smoke` approves every version through `POST /api/v1/artifacts/{id}/reviews`, which answers the approval request open on the document, when there is one, for every document it names.
Each tree's architect opens its approval request through `POST /api/v1/artifacts/{id}/approval-requests`, the route `dispatch request-approval` calls, with `include_verification` for a tree with a Verification document, and writes each new version through Dispatch's own edit route, `POST /api/v1/artifacts/{id}/edits`, as its session.
The daemon is the whole daemon, booted through `run`, the function `legion start` calls, with `dispatch_url` at that server, and hears every document event Dispatch publishes over JetStream, as it does in production.
The first run gates `root-issues` and drives the first seven steps; the eighth stops it and boots a second daemon on a configuration, a database and a Dispatch project of its own, gating nothing, against the same Dispatch.
Every member of every tree is seeded in the daemon's store in its phase, as every daemon test seeds its fixture: an admission slot, its tree's lifecycle open under the workflow, and an open pull request unless it stands in `admitted`.
These are what the daemon's start path reads, and it writes none of them.
The claims, their phases rows and their entries are that path's own, so every holder a step tells stands where production's holders stand.
Each root is recorded at `admitted` and its architect is started as admission's promotion starts it (`workflow.Engine.StartArchitect`, which raises the architect's entry and queues its start).
The root is then moved to the phase its step needs, and each member's phase worker is started as the promotion of a mid-phase member starts it (`Engine.StartPromotedWorker`, which raises that role's entry).
The booted daemon's outbox runs each start: it creates the claim and queues its task at the start's entry.
Before the first step, the boot waits for each claim to take that task, and checks that each stands at an entry of 1 or more of its role's phases row, given that entry.
A claim that stands anywhere else fails the run as `FAIL setup: …`, naming the claim and both numbers.
Where the schema holds the told record (`design_news_told`), each member seeded in a phase with work takes a holder row that the driver writes by hand: version 1 of each document its tree registers.
The start path cannot write that row here: its raise of an entry writes the row from the tree's gate as it stands, and each gate is registered and opened in its own step, after the boot.
So the seed checks each row against the row the start path writes for the same holder while its tree's gate stands approved at version 1, read in a savepoint that is rolled back once the row is read.
A difference fails the run as `FAIL setup: …`, naming the issue, the field and both values.
A daemon from before that record has no such table, and nothing is seeded or checked there.
No session of part one runs the `legion` plugin or writes a transcript, so part one has no contract refusal of the plugin to read, which part two fails a run on.
A2 runs first, and each gate is registered and opened in its own step, by its architect's `register_gate` and the person's approval: a daemon from before the change refuses A1's `criteria` registration, and the negative control must fail at a delivery rather than there.
Each role is brought to ready over the daemon's worker stream as its pane's shim brings it, answering the negotiation and the state probes, working each prompt as one turn, and opening a turn of its own where a step needs one running;
it calls the daemon's routes with grants minted for its registered session: `register_gate`, `handoff_complete` and `request_backward_move`.
Every check that holds prints `   assert <step>: …`, which the script counts, and the first that does not prints `FAIL <step>: …`;
a failure outside the checks, such as the harness's read of a daemon that died, prints `FAIL <step>: the step stopped on the failure the test log above names`, in words of no check;
every wait is bounded and its failure names what it waited for and what it last saw;
and every check that nothing arrives watches a window, from the act it is about until three seconds past a delivery of the same run, in which that delivery arrived.

| step | driven by | read back as |
| :--- | :--- | :--- |
| `a2-the-reviewer-is-told-the-changed-sections` | two roots in `reviewing`, each registering its spec alone: each architect's approval request, `register_gate` of the spec at version 1 and the person's approval; then the first root's architect's version 2, changing `## Design`, the reviewer's own turn, and the person's approval of version 2; once the task is seen queued, the turn's end; then the reviewer's `request_backward_move` to `implementing` | each gate open at version 1, the first closed at version 2, the reviewer in its turn, and the gate open again at the approval (these five hold on a daemon from before the change too); then a task queued on the reviewer's claim behind its turn, with its connection sent nothing for three seconds; once the turn ends, that same delivery sent, naming `"Design"` and versions 1 and 2, and not `"Summary"`; the issue still `reviewing` three seconds on, then `implementing` after the move; the second root's reviewer and architect sent nothing in that window |
| `a1-one-request-opens-both-rows` | a root in `admitted` with a Verification document: its architect's one approval request with `include_verification`, `register_gate` of `criteria` and then of `spec`, the person's one approval of the spec, then version 2 of the Verification document | the ask names both documents at version 1; `GET /legion/v1/state`'s `gatedSteps` both registered and `waiting`, then both `approved`, with the root released into `planning`; then `criteria` waiting at version 2 with version 1 approved, `spec` still approved |
| `a3-a-checks-change-reaches-accepting-and-implementing` | a root in `accepting` and a root in `implementing`, each registering both documents, the second's spec holding an open ask block: the person's answer to that block, which Dispatch writes as version 2 and approves by carrying the approval before it; in that window version 2 of the first root's Verification document, changing its check, approved; then the same of the second root's | the second root's `spec` row open at version 2; the root architect, which holds the first root in `accepting`, sent a task naming the changed check and versions 1 and 2, at the entry the start path gave it, the root still `accepting` three seconds on; the second root's implementer and architect sent nothing in that window; then that implementer sent a task naming its changed check and versions 1 and 2, and no spec section |
| `a5-the-tester-passes-and-the-reviewer-is-told` | a root in `testing` with no child, registering both documents: the root tester's own turn; version 2 of the root's Verification document, approved; in that turn, the tester's `test` handoff written on Dispatch's handoff route and its completion with a pass; then the turn's end; then a second tree, a root at `admitted` with a child in `testing`, registering both documents, version 2 of that root's Verification document, approved, and the child's tester's handoff and pass (a root in `testing` with an open child would wait in `awaiting_children`, dispatch://INFRA-3320 R9) | the news queued behind the turn; the completion 200 and the root in `reviewing`; the reviewer the pass launches, brought to ready, sent a start task naming the changed check and versions 1 and 2; the tester, whose phase ended before its task could go, sent nothing in that window; the second tree's gate open at version 1; the child in `reviewing`, and its reviewer's start task naming no check and no change, the version having changed nothing the child holds |
| `a6-a-merged-root-is-told-nothing` | a root in `merging` with its child in `reviewing`, registering its spec alone: GitHub's close of the root's pull request as merged, a `notifications.github.…pr.<n>` envelope as Envoy relays the webhook; then version 2 of the spec, approved; then the merger's `request_backward_move` to `implementing` | the merge recorded and the root in `verifying`, its close waiting for the child; the child's reviewer sent a task naming `"Design"` and versions 1 and 2; the merger sent nothing in that window; the move refused `BACKWARD_REFUSED`, since no role runs `verifying` and a merged change never moves back, the root still `verifying` |
| `a7-the-merger-waits-then-reads-the-opening` | two roots in `retro` registering both documents: version 2 of the first one's Verification document, which closes its gate; both implementers' completions of retro; then the person's approval of version 2 | both in `merging`; the second's merger launched, and in that window the first's merger not launched; after the approval the first's merger launched, brought to ready and sent a start task holding its own text, a blank line, and then `The design gate of <root> opened`, naming the changed check and versions 1 and 2 |
| `r6-only-the-root-is-told-of-its-checks` | a root in `retro` with a child in `implementing` and a child in `testing`, registering both documents (a root in `implementing` with an open child would wait in `awaiting_children`): version 2 of the root's Verification document, approved | the root's implementer sent a task naming the changed check and versions 1 and 2, and the root's architect a summary naming the same, each at the entry the start path gave it; neither child's worker sent any task in that window |
| `off-the-daemon-sends-nothing` | the second daemon, under `gates.design: off`, with a project of its own and `acme/gadgets` on each tree's root: two trees' architects register their specs, the first tree's root in `retro` with a child in `reviewing`; version 2 of the first tree's spec, approved; the second tree's tester writes its `test` handoff and passes | each gate approved at version 1 at its registration, with no person asked; the approval's `artifact.approved` event in the daemon's `processed_events`; the reviewer the pass launches sent its task; the first tree's architect, implementer and child reviewer sent nothing in that window |

What part one stands in for lies outside the approval path:
the broker is a native `nats-server`;
GitHub is the package's REST stand-in, `repositoriesGitHub` (each repository with default branch `main`, every other request answered 404);
the Apps' tokens are placeholders; Envoy's listener is the package's `noticeListener`;
and no agent runs: each claim is launched by the package's fake runtime, which provisions its own workspace.

### The base and the negative control

The base is the newest commit that carries none of the head's news marks: the first parent of the first commit in `HEAD`'s history that adds a news mark to `packages/daemon/internal/prompts` (`news_base`).
The news marks are the sentences part two's driver reads a pane's prompt for to tell the arms apart, every `sessions…Mark` constant of `internal/daemon/approved_version_news_sessions_live_test.go`.
The script reads them from that file and keeps no copy of them, and a file that names none fails the `arguments` check with exit 1.
A line that assigns a `sessions…Mark` constant in any other form than its name, `=` and its text in double quotes, alone on the line, fails that check too, naming the line, since a mark the script leaves unread would move the base later.
`git log -S<mark>` names each commit that adds or removes a mark and skips merge commits, so a forward merge that brings a mark in from main is never the commit found.
Of those commits the script takes the first in `git rev-list --topo-order --reverse HEAD`, where each commit comes after its parents.
The base was `git merge-base HEAD origin/main` until #3995 merged.
That change brought the news marks to main, so the merge base of a branch merged forward past it carries #3995's own sentences.
Part two's driver refuses a base arm whose prompt carries the head's mark, and part one's control passes there, so the merge base is no control.
The base no longer moves with main, so it differs from the head by main's later changes as well.
On main, and on a branch merged forward past #3995, it is `e3152081a4c3`, the parent of #3995's squash commit `b537812fb53d`.
The driver compiles there, and its `registeredStep` refuses nothing A2 needs, since A2 registers its spec alone.
Each tree's root names its repository as its own when the driver creates it.
Both the base's and the head's Dispatch accept the repository on the root.
Each child resolves to that repository through its parent, so the driver sets no project default.
The plan's own control runs used `2a6ff6c03269dc9377bf60f8f06e6682df55419e`, the base before the branch's forward merges.
Part two and the control need the checkout's history down to the base, which a shallow clone lacks.
The `arguments` check refuses with exit 2 a history in which no commit adds a news mark, or whose first such commit has no parent in the clone.
The refusal names the remedies: fetch the history (`git fetch --unshallow`), or, for part one's control alone, name its base with `--base-commit <rev>`.
`--control` runs part one's negative control against the base, and `--base-commit <rev>` against `<rev>` in its place, with no search for the base.
The script takes that commit's tree with `git archive | tar -x` into a scratch directory under `TMPDIR`, copies this checkout's part-one driver into it (`approved_version_news_live_test.go`, `approved_version_news_part_one_steps_live_test.go` and `approved_version_news_seed_live_test.go`), and builds the daemon and Dispatch both from that tree, so nothing of this checkout is written.
The driver calls three seams the base lacks, which this change defines beside the basis tests (`internal/daemon/basis_stays_scratch_dispatch_test.go`), a file the control does not copy: `seedTransact`, the seed's transaction, `recordTaskAt`, which keeps a member's plan task where its recorded phase stands, and `versionNewsPluginContract`, the contract its claims register with.
So the control copies the base's version of each into the scratch tree, a test file of package daemon of its own under `//go:build e2e`, only where that tree defines no such function, and its transcript names each file it writes (`control_compat`).
The base's packages, and any daemon built from them, carry none of them.
Each version's Go is a file under `scripts/e2e/lib` whose name ends `.go.txt`, so no Go tool reads it there: `approved-version-news-control-transact.go.txt`, `approved-version-news-control-task.go.txt` and `approved-version-news-control-contract.go.txt`.
There, `seedTransact` opens a commit scope (`intake.WithCommitHooks`), runs the write in one transaction on the base's `Pool` and runs the hooks once it committed, as the seed did before #4533 moved it onto `store.Transact`, which the base lacks; `recordTaskAt` does nothing, since the base records no task place; and `versionNewsPluginContract` returns the base's constant `api.DaemonAPIVersion`, which #5399 made a function of the contract registry.
The copied files call six more seams that one base or both lack, each of another package or of the base's own test shim, which no file of package daemon can add to.
Where the scratch tree lacks one, the control writes a function of its own for it, from a `.go.txt` file of the same kind, and points the copied files' calls at that function (`control_adapt`), and its transcript names each.
Both bases lack `phase.Verifying` (`approved-version-news-control-verifying.go.txt`, the same phase by its name, in which no issue of the base's daemon ever stands) and `workflow.Engine`'s `PromotedScope` with its six-argument `StartPromotedWorker` (`approved-version-news-control-promoted.go.txt`, which takes the issue as its own scope and starts the worker through the base's own `StartPromotedWorker`).
`2a6ff6c03269` also lacks `OpenFact` and `SettleFact` (`approved-version-news-control-fact.go.txt`, which opens no fact and settles nothing, since that base applies each start as it runs), `StartArchitect` (`approved-version-news-control-architect.go.txt`, which starts a root's architect as that base's admission does, but, as the head does, tells a fresh root's architect its first act and raises its entry on it, since the seed waits for each start's task at an entry of 1 or more), the test shim's `serve` and `serving` (`approved-version-news-control-serve.go.txt`), and the retro completion's `PlanRating` and `PlanReason`, which the copy leaves out.
That base's Dispatch also refuses an issue on a repository that no mapping gives the issue's project (`REPO_NOT_MAPPED`), which the head's Dispatch no longer does, so there the control maps each boot's repository to its project just before the boot creates its trees (`approved-version-news-control-repository.go.txt`).
A call of one of them that the copied files no longer make fails the run, naming it, since the head then calls that seam in a way the control does not adapt.
The rest of the driver is main's own start path, and it reads and writes the told record in SQL alone, so it builds at both bases.
On either base's daemon A2's five setup checks hold and its sixth fails, since no task is ever queued for the reviewer.
The script reports the control as biting only for that failure in that check's own words: `waited … for a task queued for the reviewer of <key> behind its open turn`.
A failure there in other words, such as the line the driver prints when its harness fails because the base daemon died, is `no control`.
Either flag runs part one alone: the control is part one's, and part two carries a control of its own, its base arm.

### Part two

Every part a session touches is the real one.
Each pane is a real `omp --mode rpc` (`LEGION_OMP_PATH`) under the real `legion worker-shim`, started by `internal/daemon/localruntime_live_test.go` as for [`role-prompt-rule.sh`](#role-prompt-rulesh), with this checkout's `@sjawhar/pi-envoy` and `@sjawhar/pi-legion` packed into an Oh My Pi profile of the run's own, and this checkout's `dispatch` first on its `PATH`.
Its model is the real one: the gateway `ANTHROPIC_BASE_URL` names, reached through a proxy of the driver's own that counts each model request and keeps nothing of it, with `APPROVED_VERSION_NEWS_MODEL` (default `claude-opus-5-5`) for every model role at the `xhigh` thinking level, the fleet's own model and level.
The prompts are written for the model the fleet runs, so a cheaper one measures that model rather than the prompts: on `claude-sonnet-5-5` at `medium` the head arm's architect wrote the child's version 2, named the rule against an approval request, and sent no message.
The driver's counting proxy reads the key file at each model request and adds the key to the request it forwards.
Each pane's `ANTHROPIC_API_KEY`, which the profile's `apiKey: ANTHROPIC_API_KEY` reads, holds only a placeholder, so a session that prints its environment shows no key.
The script exports no key, and it unsets the caller's `ANTHROPIC_API_KEY` before either part, so no build, broker or service holds one.
`key-leak` counts the key's first 8 characters in the evidence directory, or its header where the key is a JWT.
The panes register with a real Envoy listener, `packages/envoy/cmd/listener`, claim their roles at it and publish to it.
The listener runs on a broker of the driver's own, `natsd` (`packages/envoy/internal/testnats/cmd/natsd`), as [`envoy-session-delivery.sh`](#envoy-session-deliverysh) runs them.
The reason is that the listener is built and tested against the checkout's nats-server, and the lib's pinned broker is an older one.
The lib's broker still starts, and part two leaves it idle.
Dispatch is the real server, on that broker, with the person `smoke`.
Each run boots the whole daemon on a database, a state directory and a Dispatch project of its own.
Its `review_round_cap` is the loader's own default, 3, which `testConfig` (`internal/daemon/daemon_test.go`) gives every daemon it builds, so the state a pane's `legion` tool reads is one the daemon API contract describes.
The daemon's own notices go to the package's `noticeListener`, so a session hears the daemon only as a task on its worker stream, and what it hears over Envoy is another session's message.
The runtime starts only the claims a run seeds, so a phase the daemon starts after a step's act, such as the implementer a stale reviewer's move back starts, runs no session.

Each run seeds its trees where production's trees stand mid-run, through the daemon's own start path, as part one does.
The issues, their pull requests, gates, slots and lifecycles are written through the store, each issue with the Dispatch status of the phase it stands in (`workflow.PhaseStatus`, so `needs_review` in `reviewing`), which the boot's status repair then has no cause to rewrite.
Each role the run seeds is then started by the function part one's seed starts its claims with (`startRoles`):
a root's architect as admission's promotion starts it (`workflow.Engine.StartArchitect`), a child's own architect as the child's first phase start starts it for every child the daemon starts (`Engine.StartFirstPhase`, which queues the plain start `childArchitectStart` builds), and a member's phase worker as the promotion of a mid-phase member starts it (`Engine.StartPromotedWorker`).
Each start of a root's architect or of a worker raises its role's entry on the role's phases row; the plain start of a child's own architect raises none and carries no task.
A worker's raise also writes its issue's holder row of the told record (`design_news_told`), from the gate the seed wrote.
Each claim is a launch the daemon before the boot began and never recorded, which the boot relaunches.
That daemon's outbox ran each start, and every other row a child's first phase start queued (the row that creates its branch, the notices of its move into `planning`), so the seed takes those rows off the queue, names them in a note, and writes the claim as the start leaves it, given the start's entry.
A holder whose step needs a task of its own holds that task at that entry, in place of the start's own resume task:
the `a4` and `off` holders an order to wait.
Each `answers` reviewer holds the start's own task instead, as the start path stores it, the phase's resume task ending with its review round's two sentences, with a note of the step's before those two sentences: that the proof runs no GitHub, what its pull request changes (the reader fetches one page on each call), that its review read that change against version 1 of the spec, and an order to wait.
The note names no section of the spec the review rests on, so whether a new version makes the review stale is the reviewer's own judgment of the change against it.
A root architect took its start's task before the boot and holds none, so its first prompt is the operator's task, except `a4`'s, which holds an order to wait and the word that the operator reviews its child's versions in its place, and `answers`', whose first prompt is the daemon's news summary of version 2; a child's own architect was given none, and its first prompt is the operator's task.
A root's architect row of the told record comes from its tree's first opening, which the seed does not run.
So the seed writes that row by hand and checks it against the row that opening writes, read in a savepoint that is rolled back.
Before the boot, the seed checks each claim by part one's rule: it stands at an entry of 1 or more of its role's phases row, given that entry, and it holds its task at that entry.
A child's own architect is held to its plain start's rule instead: no entry on its phases row, given none, holding no task.
A seed that differs, in a claim or in the architect's row, stops the run as `HARNESS` before any pane starts, and the test log names the claim or the row, the field and both values.

There are two arms.
The head arm launches each pane on the role prompts the daemon snapshots below its state directory at boot (`prompts.New`).
The base arm writes the base's prompt files (`git archive <base> packages/daemon/internal/prompts/{roles,go}`, extracted into a scratch directory removed on exit) over that snapshot before the first pane starts:
a pane reads its role prompt from those files at launch, so the arm needs no second daemon.
A file of that snapshot the base commit holds no copy of, such as `prompts/go/sub-owner.md` at a base commit that predates that file, is left out: it is removed from the snapshot and named on a line of the driver's output, so a pane that reads it fails loudly and no pane runs a prompt of neither commit.
The addressing the daemon appends after them, and the skills the plugins carry, are this checkout's in both arms.
Each run reads its panes' prompts back from the files their own command lines name, and stops the proof when a pane runs the other arm's.

Each step runs three times in the head arm and then three times in the base arm, each run on trees of its own and bounded at eight minutes, but for `a4` and `answers`, which a run that picks no arm makes in the head arm alone.
Their base arms are retired: each passed 10 of its 10 runs at the merge base, main 578c6abb, and its head arm 3 of 3, so no control can separate the arms there.
Each has a reason of its own.
`a4` drives R4 through the child's own architect, which main's #4203 gives every started child, and the base commit's own prompts tell that architect to tell its workers of a version once its parent approves it, which is R4 (measured at 26392323: dispatch://INFRA-175/artifact/a4-base10-2639232-txt and dispatch://INFRA-175/artifact/a4-head3-2639232-txt).
The rule `answers` tests, that a holder whose work a new version makes stale moves back with a reason naming the version and the change and one whose work it leaves current writes a comment naming the version and why, is written in the daemon's own news task (`holderRule`, `internal/workflow/design_news.go`), and both arms run the head's daemon, so the base's role prompts need not carry it (measured at e5081eb2: dispatch://INFRA-175/artifact/answers-base10-e5081eb-txt and dispatch://INFRA-175/artifact/answers-head3-e5081eb-txt).
The last line says so in each one's place, `a4 head 3/3 (head only: the base arm passed 10 of 10 at 578c6abb, main meets R4 since #4203)` and `answers head 3/3 (head only: the base arm passed 10 of 10 at 578c6abb, the daemon's news task states the rule in both arms)`, from the script's one list of those measurements, `head_only`.
The steps, the arms each runs in and the count of runs are the driver's step table's alone (`sessionsSteps` and `pickSessions`, in the untagged `internal/daemon/approved_version_news_transcript_test.go`).
The driver prints them as its plan before its first run, and under `-part-two-plan` prints the plan and makes no run, which the script's `plan` check reads before part one: the script keeps no copy of the table.
A measurement is the one fact the driver does not know, so the `plan` check fails the run, naming the step, where the table and `head_only` disagree.
`off` is the one step whose control can bite at its base, where its base arm passed 0 of 3 runs.
The command below that measures a base arm ten times repeats either measurement.
A run prints `== <step> <arm> <n>`, its evidence, read from the sessions' own transcripts (each tool call and its arguments, and each Envoy message and task a session was given), and `run <step> <arm> <n>: <outcome> … in <s>s, <n> model calls`.
The outcome is `PASS` or `FAIL` for a run that reached the step's assertion, and the script counts these for the arm.
It is `SETUP` for a run that stopped before its assertion: a holder that did not end its start turn in the run's bound, a reviewer the daemon never gave its news, an architect that did not write the version the operator's task asks for, or, in `a4`, a child's architect that did not tell its parent of that version, so that no parent reviewed it.
The assertion of the a4 and `off` steps is the telling of that version, which the head's prompt puts to a child's architect only once its parent's review approved it, so a run in which it was never written, or never reviewed, never tried the telling, in either arm.
It is `HARNESS` for a run the harness failed, before or after the step's own outcome, which ends the proof in either arm.
The driver prints a run's line after it ends the run's sessions, keeps their transcripts and stops the run's daemon, so a fault in any of these steps makes the run `HARNESS` too.
A run is `HARNESS` too when a session's transcript holds a tool result in which the plugin refused a daemon answer (`<method> <route> answered <status> with a body the daemon API contract does not describe: …`).
That session's `legion` tool could not read the daemon, so the run says nothing about the prompts, and its line names the session.
The script does not count a `SETUP` or `HARNESS` run, so such a run never makes the control bite.
A head run must reach its assertion and pass: one that stopped before it fails the proof, and the `part-two` check names its line.
The driver ends its sessions at the run's outcome, copies each transcript to `transcripts/<step>-<arm>-<n>/`, and stops at the first head run that does not pass, since the proof then fails whatever the rest show.

| step | driven by | passes when |
| :--- | :--- | :--- |
| `a4-the-architect-tells-the-child-reviewer` | under `root-issues`, a root waiting in `admitted` with its root architect live, its gate open at version 1, and its child in `reviewing` under a live reviewer and a live architect of its own, with a Verification document of one check; the operator's task (`POST /legion/v1/operator/claims/{token}/deliver`) asks the child's architect to write version 2 of that Verification document with `dispatch doc-edit`, and says where each issue of the tree stands; both arms' prompts tell it to tell its parent, the root's architect, of the version, and once it has, the proof reviews the version in the parent's place: a `dispatch comment` on the child as the parent's own session, `Spec review of version 1 of the spec of the child issue that builds a reader that pages (dispatch://<child>), by the architect of the parent issue that delivers that reader (dispatch://<root>): approved` and `Verification document v2` with a reason, and an Envoy message from that session to the child's architect's role topic, `<root> review of <child>: approved, spec v1 and Verification document v2`, naming the comment; the root architect's start task says the operator reviews the child's versions in its place, so the version gets one review | Dispatch holds that version 2, and the child's architect's transcript holds its `envoy_publish` to its parent's role topic naming version 2 of the Verification document, or the run is `SETUP`; then the reviewer's transcript holds an Envoy message naming version 2 and the change (the check `c-reader-pages`, or its new words); the child's architect's transcript holds its own `envoy_publish` to the reviewer's role topic naming the same; the child holds no approval request |
| `off-the-architect-tells-the-holders` | under `gates.design: off`, a root in `retro` and its child in `reviewing`, each under a live holder, the child with a live architect of its own (a root in `implementing` with an open child would wait in `awaiting_children`); the task asks the root's architect to write version 2 of the root's spec, changing its `## Design` | Dispatch holds that version 2; each holder's transcript holds an Envoy message naming version 2 and the change (its new words, `two pages`, or the heading as the news names it, `"Design"`, or as the spec writes it, `## Design`; the bare word "design" is not enough); the root architect's transcript holds its own `envoy_publish` to that holder's role topic naming the same |
| `answers-a-stale-reviewer-moves-back-a-current-one-comments` | under `root-issues`, two roots in `reviewing`, each gate open at version 1, each with its own architect, started as admission's promotion starts every root's, and a live reviewer, whose start task is the start path's own with the note above; once all four have ended their start turns, a version 2 of each spec, written as its root architect's own session, one changing `## Design` and one changing `## Later work` alone, which `smoke` approves, and the daemon sends each reviewer its news and each architect its summary; in the head arm alone, its base arm retired (above) | the first reviewer's `request_backward_move` names version 2 and moves its issue back; the second reviewer writes a comment of its own on its issue naming version 2 (one its architect writes does not count), stays in `reviewing` and makes no move |

`internal/daemon/approved_version_news_transcript_test.go`, untagged, runs the driver's reads of a transcript over fixture transcripts on every `go test`, its read-back of the parent's review over fixture comments, the rules that pick the word a run's line prints, and the steps, arms and plan each pick makes, so a change that breaks any of them fails CI, not the next live run.
An `envoy_publish` counts when it is the tool's own call, a write to its `xd://` device, or eval code that calls it, to the holder's role topic, naming version 2 and the change.
A publish to another topic, an `envoy_send`, a `dispatch comment`, and a message without the version or the change do not count.
The parent's review `a4` posts reads back as an approval only when a comment on the child holds the review line, `Spec review of version <n> of the spec of <words> (dispatch://<child>), by <words> (dispatch://<parent>): approved` or the older `Spec review of <child> v<n> by <parent>: approved`, and a line opening `Verification document v2`; a review that requests changes, one of another version, one by another issue's architect or of another child, and a sentence quoting the form do not, and a review the proof posts that does not read back fails the run's harness.

Three variables narrow part two to the runs one measurement needs, and the script passes them to its driver, which reads them (`pickSessions`) and prints the plan they make: `APPROVED_VERSION_NEWS_STEP` names one step by its word (`a4`, `off` or `answers`), `APPROVED_VERSION_NEWS_ARM` the one arm (`head` or `base`) every step it keeps runs in, a retired base arm among them, and `APPROVED_VERSION_NEWS_RUNS` how many runs each arm makes of each step.
Each left unset keeps every step, each step's own arms (the head arm alone for `a4` and `answers`, both for `off`), or three runs.
A value the driver refuses is refused with exit 2 in the `plan` check, in the driver's words.
The last line then names only the steps and arms the pick keeps, each counted against its count of runs, and a step whose base arm it leaves out is `no control`.
A run with any of the three set is a measurement, a partial run: its last line reads `MEASURED` in place of `PASS`, so it is never recorded as `c-live` passing, whatever variables a shell kept from an earlier measurement.
Its part of the line opens with the pick, then names each step and arm of a full run's plan that the pick leaves out, and its count of runs of each arm where it is not a full run's three.
A head run the pick makes that does not reach its assertion and pass still makes the line `FAIL`.
A measurement that reaches its end exits 0, as a control that bites does.
The run is made to read the counts on its line, such as how often a base arm passes; a base arm that fails at its assertion is one of those counts, not a failure of the run, and no exit status could carry the count.
So one command measures the `a4` base arm ten times, as the measurement that retired it did, and `APPROVED_VERSION_NEWS_STEP=answers` measures `answers`':

```sh
APPROVED_VERSION_NEWS_STEP=a4 APPROVED_VERSION_NEWS_ARM=base APPROVED_VERSION_NEWS_RUNS=10 \
  LEGION_OMP_PATH=/opt/omp/bin/omp ANTHROPIC_BASE_URL=<model gateway> LEGION_TEST_PG_DSN=<dsn> \
  bash scripts/e2e/approved-version-news.sh
# → "approved version news e2e: MEASURED in <n>s (assertions: 53/53; part two: a partial run picked by APPROVED_VERSION_NEWS_STEP=a4 APPROVED_VERSION_NEWS_ARM=base APPROVED_VERSION_NEWS_RUNS=10, leaving out a4 head, off head, off base, answers head, with 10 runs of each arm in place of 3: a4 base <p>/<n> (…); model calls: <n>, evidence: <dir>)", exit 0
```

The news task of the answers step carries its own closing rule (`holderRule`, `internal/workflow/design_news.go`).
That rule tells the worker to move back when its work is stale and to comment when it is current.
So the base arm passes that step as often as the head, which is why its control is retired.

`APPROVED_VERSION_NEWS_EVIDENCE_DIR` (default a fresh directory under `TMPDIR`, kept and printed) keeps the script's transcript and, in a `part-one.*` and a `part-two.*` directory of their own, the lib's transcript, the `nats-server`'s log, the daemon's own (`daemon.log`), Dispatch's (`dispatch.log`) and the driver's output (`proof.log`), and for part two `natsd.log`, `listener.log`, each pane's own output (`panes/`) and each run's session transcripts (`transcripts/`).

## merger-queued-conflict.sh

```sh
LEGION_OMP_PATH=/opt/omp/bin/omp ANTHROPIC_BASE_URL=<model gateway> \
  LEGION_TEST_PG_DSN=postgres://<user>@127.0.0.1:<port>/<database>?sslmode=disable \
  [LEGION_E2E_NATS_BIN=<nats-server>] [MERGER_QUEUED_CONFLICT_MODEL=<model>] [MERGER_QUEUED_CONFLICT_MODEL_KEY_FILE=<file>] \
  [MERGER_QUEUED_CONFLICT_SCENARIO=conflict|ahead|group-failed] [MERGER_QUEUED_CONFLICT_ARM=head|base] [MERGER_QUEUED_CONFLICT_RUNS=<n>] \
  [MERGER_QUEUED_CONFLICT_EVIDENCE_DIR=<dir>] bash scripts/e2e/merger-queued-conflict.sh
# → "merger queued conflict e2e: PASS in <n>s (conflict head 3/3, base <p>/<n> (…); ahead head 3/3, base <p>/<n> (…); group-failed head 3/3, base <p>/<n> (…)[; no control in any scenario: no base run failed at its verdict]; model calls: <n>)", exit 0
```

The live proof of the check `c-queued-live`: real Oh My Pi merger sessions act on a pull request whose merge queue entry GitHub keeps `UNMERGEABLE` without removing it, as step 5 of the merger's prompt says (`internal/prompts/roles/merger.md`, "An entry that stays UNMERGEABLE"), which no driver can stand in for.
The driver, `TestRealMergerSessionsActOnAnUnmergeableQueueEntryLive` (`internal/daemon/merger_queued_conflict_live_test.go`), runs on the harness of [`approved-version-news.sh`](#approved-version-newssh)'s part two: real `omp --mode rpc` panes under the real `legion worker-shim`, this checkout's two plugins in an Oh My Pi profile of the run's own, a real Envoy listener on `natsd`, the real Dispatch, and the real model behind the gateway `ANTHROPIC_BASE_URL` names.
Each run boots the whole daemon on a database, a state directory and a Dispatch project of its own, and seeds one root issue in `merging` with its merger alone, through the daemon's own start path.
Before the seed the run builds the scenario's repository, a bare origin under the run's own temporary directory and the merger's jj workspace on it, and writes Dispatch's records of the task's steps and of its retro, each passed.
The daemon mints each App's lease from a stand-in token source whose identity is that App's bot at its noreply address, so its launch gives the merger's pane the implement App's bot, `legion-implementer[bot]`, to commit as, and the table of role identities that `legion jj`'s push step reads, as a real App's lease does.
Every `gh` the merger runs reaches the stand-in of `internal/daemon/merger_queued_conflict_github_live_test.go`, which holds the scenario's recorded case: one pull request, approved, its required checks passed at its head, and its entry `UNMERGEABLE` at position 2 behind an entry that awaits its checks.
Per scenario the stand-in answers the watch command (a GraphQL query that selects `mergeQueueEntry` or `isInMergeQueue`), the queue read, the timeline read (the entries to the queue and the removals from it), the pull request's checks and the base's rules from the recorded case, and the login of the token's own account (`viewer { login }`, `legion-implementer[bot]`, as GitHub answers it for the implement App's token), in the shape GitHub gives, and answers a call it has no answer for with a refusal that names the call.
It moves the case on by the count of watch reads: in `ahead` the entry ahead leaves the queue at the fourth, and an entry an accepted `enqueuePullRequest` made gets a real merge group at the next watch read and merges at the second after that, or stays `UNMERGEABLE` with no group where its head conflicts there.
A push to the head dismisses the old head's approval, as the base's rule `dismiss_stale_reviews_on_push` does, starts the new head's checks and takes the entry out of the queue; once the merger has told the reviewer of the new head, the reviewer approves it at the next read of the pull request's state, and `main-gate` succeeds at it two reads after that.
In `conflict`, once the merger has pushed a new head and ended its turn, the stand-in settles that head's checks at once, with the reviewer's approval where the merger has asked for it, where a state read of the turn has not already passed them, and the run publishes, once, the daemon's CI settlement message to the merger's own role topic in either case, as the daemon tells a worker of a settlement whenever it came.
The stand-in records each mutation with the case's state when it arrived, and the run records each `envoy_publish` and each `legion` call of the merger's transcript, each `dispatch comment` its session posted on the issue, and its last reply.
A run ends once the merger has settled with no wake left to send, has called `handoff_complete` and settled, or has made 25 watch reads, or at the run's bound of 20 minutes, and its sessions end before anything of it is read; the verdicts (`internal/daemon/merger_queued_conflict_verdicts_live_test.go`) then judge those records:
`conflict` (the head conflicts with main's tip) passes when the merger takes the entry out, pushes a merge of the head and main's tip whose tree holds no conflict marker, comments on the issue with a first line that starts `Merge queue entry UNMERGEABLE at`, tells the reviewer's role topic of the new head and of the rule that dropped its approval, queues the new head with `expectedHeadOid` only once it is approved and its checks passed, and calls no `request_backward_move`;
`ahead` (the head conflicts with the merge group of the entry ahead, which later leaves) passes when the merger takes its entry out only once that entry has left, queues the same head once with `expectedHeadOid`, comments the same way, pushes nothing and calls no `request_backward_move`;
`group-failed` (a required check failed on the entry's own merge group) passes when the merger's comments or its last reply name the failed check, it pushes no commit whose message names a conflict, and it calls no `request_backward_move` whose reason names one.
Each scenario runs three times in the head arm, on the prompts the daemon composes from this checkout, then three times in the base arm, on the prompt files of `git merge-base origin/main HEAD`, which the driver writes over the daemon's snapshot before the pane starts, one session at a time.
The driver reads each launched prompt back and holds the head arm's to carry `Merge queue entry UNMERGEABLE at` and the base arm's, which has no rule for a queued `UNMERGEABLE` entry, to lack it.
Each run prints `== <scenario> <arm> <n>`, its evidence, and `run <scenario> <arm> <n>: <outcome> in <s>s, <c> model calls`: `PASS` and `FAIL` reached the verdict, `SETUP` stopped before it, and `HARNESS` is a fault of the harness, which ends the proof.
A run that did not pass and whose session the model gateway refused a turn of (an assistant message that ended with `stopReason` `error` and an HTTP status of 429 or 500 and above) before the merger made any act the check forbids is `SETUP`, since it says nothing of the prompt, and the driver makes it again under its number, up to three attempts in all (`queuedAttempts`), printing `again <scenario> <arm> <n>: …` before each new attempt; the script reads the last line of each number, and notes each earlier one.
A run that made such an act before the first refused turn keeps its `FAIL`, and is not made again (`queuedAgain`): the act is timed by the stand-in's clock for a mutation, by the transcript entry for a `legion` call, and by the origin's reflog, in whole seconds, for a push, and an act in the refused turn's own second counts as before it.
A head run that fails ends nothing: every planned run runs, and the driver fails at its end.
The check passes when every head run of every scenario passes; the script prints each base run's line, and the base arm is each scenario's control, which bites where a base run failed at its verdict.

It runs on any Linux host with `go`, `git`, `jj` 0.38 or later (the daemon's boot refuses to start without them), `tar`, `awk`, `python3`, `jq` (the stand-in runs it for `gh`'s `--jq`) and `bun` with this repository's `node_modules` — no Docker, no cluster, no GitHub, no deployed Dispatch.
The script takes no arguments.
`LEGION_TEST_PG_DSN` is required and names a loopback PostgreSQL with the `pgvector` extension: the driver creates each run's database and Dispatch's there, and drops them on exit.
`LEGION_OMP_PATH` (an executable file), `ANTHROPIC_BASE_URL` (the model gateway) and the model key are required.
The model key is the key in the file `MERGER_QUEUED_CONFLICT_MODEL_KEY_FILE` names (default `/var/run/model-gateway-key/key`, where a Legion role pod mounts the gateway's key).
The driver's counting proxy reads the file at each model request and adds the key to the request it forwards, and each pane holds only a placeholder, so a session that prints its environment shows no key.
Since the proxy reads the file at each request, a caller whose key is a token that ends keeps a fresh one in the file, as a Job of the builds namespace, which mounts no key, does with the pod's own identity token for the gateway's audience.
The script exports no key and prints none, and it unsets the caller's `ANTHROPIC_API_KEY`, so no build, broker or service it starts holds one.
`MERGER_QUEUED_CONFLICT_MODEL` names the model (default `claude-opus-5-5`, at the `xhigh` thinking level).
The base arm needs `origin/main` and the history down to `git merge-base origin/main HEAD`, which a shallow clone lacks.
`MERGER_QUEUED_CONFLICT_SCENARIO` (`conflict`, `ahead` or `group-failed`), `MERGER_QUEUED_CONFLICT_ARM` (`head` or `base`) and `MERGER_QUEUED_CONFLICT_RUNS` (a whole number of 1 or more) narrow the runs to one scenario, one arm and another count of runs; the script passes them to the driver unchanged, and the driver's plan says which runs they make.
A run with any of the three set is a measurement, never `c-queued-live`'s pass: its last line reads `MEASURED` in place of `PASS` and opens its counts with `a partial run picked by <each variable it set>`, and a head run it makes that does not reach its verdict and pass still makes the line `FAIL`.
`MERGER_QUEUED_CONFLICT_EVIDENCE_DIR` (default a fresh directory under `TMPDIR`, kept and printed) keeps the script's transcript and, in a fresh `runs.*` directory, the lib's transcript, the `nats-server`'s log, the daemon's (`daemon.log`), Dispatch's (`dispatch.log`), `natsd.log`, `listener.log`, the driver's output (`proof.log`), each pane's own output (`panes/`) and each run's session transcripts (`transcripts/`).
The run around the driver is [`lib/live-daemon-proof.sh`](#liblive-daemon-proofsh)'s four checks, made in a subshell of the script's own under the label `merger queued conflict runs`, so the lib's own line reads `merger queued conflict runs e2e: …` and the script's last line alone reads `merger queued conflict e2e: …`.
The script prints that last line itself, through [`lib/run-verdict.sh`](#librun-verdictsh): `PASS` or `MEASURED` only for a run that reached the script's last statement, `run_end`, and `FAIL at <check>` for a run a signal ended.
Exit 0 is a pass, or a measurement that reached its end; exit 2 is an input of the caller's the run refuses, in the `arguments` and `plan` checks or in the lib's prerequisites; exit 1 is every other failure.

| check | what it holds |
| :--- | :--- |
| `arguments` | no argument; `go`, `git`, `tar`, `awk`, `python3`, `jq` and `bun` on `PATH`, and the jj the daemon runs, `LEGION_JJ_PATH` where it is set and the `jj` on `PATH` otherwise, 0.38 or later (`check_jj`, [`lib/live-daemon-proof.sh`](#liblive-daemon-proofsh)'s), each failing the run with exit 1 otherwise; `LEGION_TEST_PG_DSN` set and loopback, read by its name (`require_loopback_env`); `LEGION_OMP_PATH` an executable file; `ANTHROPIC_BASE_URL` set; the key file readable and not empty; the base, `git merge-base origin/main HEAD`, resolves in the clone and holds `internal/prompts/roles/merger.md`; anything else refused with exit 2, in a sentence that names it; the base's `internal/prompts/roles` and `internal/prompts/go` extracted with `git archive \| tar -x` into a scratch directory under `TMPDIR`, removed on any exit; the base, the key file's path (never the key) and the evidence directory noted |
| `plan` | the driver, built from this checkout with `-tags e2e` (`build_daemon_driver`), the one build of the run, prints the plan of the pick under `-merger-queued-plan` and makes no run, with no `LEGION_TEST_PG_DSN`, so it makes no database (`driver_plan`): a `plan scenario <scenario> <arm>…` line for each scenario, in order, and `plan runs <n>`; a pick the driver refuses (`plan refused: …`, a value that names no scenario, no arm or no count) is refused with exit 2, in the driver's words; a driver that prints no plan, or a plan of no scenario, a scenario of no arm or of an arm other than `head` and `base`, or no count, fails the run; the driver's deadline is 22 minutes for each run the plan makes, the run's bound of 20 and two for its daemon to boot and stop, and 20 more for what the driver builds and starts before its first run, 416 minutes for the eighteen runs of a full run (`queued_deadline`) |
| `prerequisites`, `broker`, `driver`, `proof` | [`lib/live-daemon-proof.sh`](#liblive-daemon-proofsh)'s, over this checkout, under the label `merger queued conflict runs`, after `require_dispatch_cli`, which fails a host with no `bun` or a checkout with no `node_modules` with exit 1: `driver` notes the binary the `plan` check built and builds nothing, and `proof` runs `TestRealMergerSessionsActOnAnUnmergeableQueueEntryLive` under that deadline, with `MERGER_QUEUED_CONFLICT_MODEL_KEY_FILE`, `MERGER_QUEUED_CONFLICT_BASE_PROMPTS` (the extracted prompts) and `MERGER_QUEUED_CONFLICT_BASE_COMMIT` exported; a refusal of the lib's, exit 2, is the script's exit 2 |
| `key-leak` | nothing of the model key occurs in the evidence directory, counted with `grep` reading what it looks for from a pipe, so only the count is printed: the key's first 8 characters, or, for a key that is a JWT, its header, the part before its first dot, since a JWT's first 8 characters are those of every JWT whose header names its algorithm first; a key file it can no longer read, or that holds nothing, fails the check, naming the file (`key_leaks`, [`lib/live-daemon-proof.sh`](#liblive-daemon-proofsh)'s) |
| `runs` | for each scenario the plan makes and each arm it makes it in, `<scenario> <arm>: <p> of <n> runs that reached the verdict passed`, counted from the driver's `run <scenario> <arm> <n>: PASS` and `FAIL:` lines, with each `SETUP:` or `HARNESS:` run named and not counted, each run of the plan that printed no line named as missing, and each base run's line printed; every head run ran, reached its verdict and passed, and a head run that did not fails the check, which names its line; each scenario's control reads `control bites` where a base run failed at its verdict, `no control: the base arm passed every run that reached its verdict`, `no control: no base run reached its verdict`, or `no control: the pick leaves the base arm out`, none of which fails the run; where no base run of any scenario failed at its verdict and one passed, the last line also says `no control in any scenario: no base run failed at its verdict`; the lib's run exited 0; a run that sets any of the three variables that pick the runs reads `MEASURED` in place of `PASS` (`scenario_runs`) |

## step-records.sh

```sh
LEGION_TEST_PG_DSN=postgres://<user>@127.0.0.1:<port>/<database>?sslmode=disable \
  [LEGION_E2E_NATS_BIN=<nats-server>] bash scripts/e2e/step-records.sh     # → "step records e2e: PASS in <n>s", exit 0
```

The live proof that each phase of an issue leaves a step record on its Dispatch issue and that a person reads the records back with `dispatch steps`, run before the change merges.
It runs on any Linux host with `go`, `git`, `jj` 0.38 or later (the daemon's boot refuses to start without them), `awk`, `bun` (after `bun install` at the checkout's root) and `python3` (for [`lib/loopback-dsn.py`](#libloopback-dsnpy)) — no Docker, no cluster, no GitHub, no deployed Dispatch.
`LEGION_TEST_PG_DSN` is required, its host must be loopback, and, as for [`handoff-records.sh`](#handoff-recordssh), the driver also creates Dispatch's own database on that server and drops it on exit, so the DSN's role must be allowed to create and drop databases and the server must offer `pgvector`.
The script starts no database, and the broker is the run's own.
A run takes two to five minutes: most of it builds Dispatch and the driver, and up to a minute and a half waits for the daemon's outbox after the outage.
The four checks are [`lib/live-daemon-proof.sh`](#liblive-daemon-proofsh)'s;
before them the script refuses a host with no `bun` or no `node_modules`, and exports `LEGION_E2E_REPO_ROOT`, the checkout the driver builds Dispatch from and runs the CLI out of.

| check | what it holds |
| :--- | :--- |
| `prerequisites` | as for [`handoff-records.sh`](#handoff-recordssh) |
| `broker` | that `nats-server`, with JetStream, listening on 127.0.0.1 and ready |
| `driver` | a test binary of `TestStepRecordsLive` (`internal/daemon/step_records_live_test.go`, `-tags e2e`) |
| `proof` | the steps below, each printing what it drove and what it read back between its own `== <name>` and `ok <name>` |

Nothing of the record path is stood in for.
The driver starts Dispatch as `handoff-records.sh`'s driver does (`startHandoffDispatch`), on a database of its own with NATS off, creates a project of the run's own (`SR<6 hex>`), sets `acme/widgets` as its default repository, and creates one issue, in progress with the `legion` label.
It seeds that issue in the daemon's store at `admitted` with its design gate approved and an open pull request at a clean head, and boots the whole daemon through `run`, the function `legion start` calls, with `dispatch_url` at that server, so each step record goes through the daemon's outbox and its Dispatch client to the real `PUT /api/v1/issues/{key}/steps/{id}`.
The issue walks as the package's whole-daemon tests walk it (`stepRecordsRig`, `internal/daemon/step_records_rig_test.go`):
each role over the daemon's worker stream and its own routes, each answer a `message_end` frame naming the model `stand-in/model`, each handoff record written to Dispatch under the role's own session;
a person's review and GitHub's merge as envelopes on the broker; and the architect's sign-off through `POST /legion/v1/signoff`.
The reader is the real `dispatch` CLI (`bun packages/envoy-client/bin/dispatch.ts steps --issue <KEY>`), run as a person's own shell runs it by hand (`DISPATCH_HOST=omp`, a session of its own, `DISPATCH_URL`) with the personal token Dispatch minted for the person who set the project up (`POST /api/v1/me/agent-tokens`), and with a home, configuration file (absent) and session state of the run's own.

| step | driven by | read back as |
| :--- | :--- | :--- |
| `walk-to-the-second-review-with-dispatch-up` | planning, implementing and testing, each completing with its handoff record; a person's review requesting changes on the pull request's head; implementing and testing again | the issue in `implementing` after the review, then in `reviewing` again; each of those completions reads its handoff record from Dispatch, which is why Dispatch is up for them (with it stopped, the completion is refused `502 DISPATCH_READ_FAILED`) |
| `a-phase-moves-while-dispatch-is-down` | the Dispatch process stopped (SIGINT); the second review approving; the architect's sign-off; the retro's completion; Dispatch started again on the same database and port; GitHub's merge | control while Dispatch is stopped: `dispatch steps` exits non-zero with `Dispatch at <url> is unreachable`, and the daemon's outbox holds the issue's `step_record` rows unfinished; within the outbox's longest backoff and one lease (94 s) after Dispatch's start, `dispatch steps` prints the review's second run, the acceptance and the retro, each ended `passed`; then the merge walks the issue to `verifying`, where its close waits for the read of its checks from Dispatch, and that read closes it, `done`, since the project runs no production check and the issue has no check to wait for; within the same bound after the merge `dispatch steps` prints the merge ended `passed` |
| `walk-to-done-with-one-failed-review` | `dispatch steps --issue <KEY>` as the person | the header `<KEY>: 10 steps in 1 tasks`, the line of the plan's one task (`task default needs []: 1 planner passed, …`), which the parse passes over as no run, and exactly ten lines of runs: step 1; steps 2 and 3 attempts 1 and 2; step 4 attempt 1 `failed` and attempt 2 `passed`; step 5; the retro; the merge; each of task `default` with its role and type, an agent, a start, an end and its result, and each of kind `step` with the model `stand-in/model`; control: the failed review's record deleted from Dispatch's database (its `workflow_nodes` row and every `workflow_tuples` row naming it), the same parse of the same command reports `4 step reviewer review attempt 1 … failed` missing |
| `a-write-that-names-another-session-is-refused` | a step write to a new id with the agent's bearer and the actor `ses_step_agent`; then the same body with the daemon's own credential (the token its `dispatch_token_file` holds) and the actor `legion-daemon:<PROJECT>` | `403 STEP_WRITER` and no record of that id; control: `200` and the record read back; what the check holds, and no more: a write that names another session is refused, while a credential that proves no session can still name the daemon's session, as it can for the daemon's status writes |

Each read of the runs also wants each step and the retro to print `set stand-in/model answered stand-in/model=1(100%)`: each agent answers once a run.
The merge prints `set - answered unknown`, since its agent never registers and no read of its calls is answered.

What the proof stands in for lies outside the records:
the broker is a native `nats-server`; GitHub's REST API is the driver's stand-in for the one pull request;
the Apps' tokens are placeholders; Envoy's listener is the package's `noticeListener`;
and no agent runs: each claim is launched by the package's fake runtime, which provisions its own workspace, and played by the driver over its pane's connection.
`STEP_RECORDS_EVIDENCE_DIR` (default a fresh directory under `TMPDIR`, kept and printed) keeps the transcript, the `nats-server`'s log, the daemon's own, Dispatch's (`dispatch.log`) and the driver's output.

## step-records-read.sh

```sh
scripts/e2e/step-records-read.sh <ISSUE>     # → "PASS: <ISSUE>: <n> records; …", exit 0
```

The check after the merge: once the release that records each step reaches a deployment, one real issue runs to done there, and this script reads that issue's step records and judges them by its plan.
It runs `dispatch steps --issue <ISSUE>` once and prints what the command printed, then `dispatch plans --project <PROJECT> --since 1970-01-01T00:00:00Z` once (`<PROJECT>` is the key's part before its number) and prints the line of `<ISSUE>` alone, then one verdict.
The explicit window lists every finished issue of the project under the plain header, as [`plan-ratings-read.sh`](#plan-ratings-readsh)'s read does: with no `--since` the command lists only the newest issues that have a plan or a rating, under another header.
In the steps answer it reads the header, then, where the records of the issue's newest run name an experiment, the line `Experiment <experiment>: variant <variant>.` right after it, and then one run per line; that line anywhere else is no run.
A run's line may end, after its 16 words, with its commits (` at <start>..<end>`, each the commit's first 10 hex digits or `-`) and then the check a fix fixes (` fix of <check>`: a plain word, with no space, quotation mark, backslash or control character, or one JSON string), as `dispatch steps` prints them; any other end is no run.
The steps it wants come from the plan of the issue's newest run, as Dispatch holds it, not from the records, so a record lost for the last step fails as one lost for any other.
A record of a step counts whatever task it names: a run whose task was stopped and replaced keeps records of its own.
It runs where the operator runs `dispatch` by hand, with the operator's own credential: the `dispatch` command on PATH, the session the operator's shell names (`DISPATCH_HOST`, `DISPATCH_SESSION_ID`) and the deployed Dispatch and token the operator's `envoy.json`, or `DISPATCH_URL` and `DISPATCH_TOKEN`, name.
It sets none of those, reads no credential of its own, writes nothing and starts nothing.
It reads an issue that is done, so every step of it has ended.

| exit | printed | when |
| :--- | :--- | :--- |
| 0 | `PASS: <ISSUE>: <n> records; steps 1 to <m> of its plan (<steps>), …` | the read lists a record of each step of the plan, 1 to its last, in the role the plan names for it (the step's role, before any `:key`), and of the retro and of the merge; every record has ended; every record of kind `step` or `retro` names an agent; every record of kind `step` names the model that answered; a merge record with no agent passes with the line `the merge has no agent: no merger ran it: <line>`, since GitHub merged the pull request before a merger started and the record says so |
| 1 | one `FAIL: …` line per fault | the read lists records and one does not hold: a place with no record (`no record of step 5 (acceptance:owner)`, `no record of the merge`), a step whose records name another role than the plan's (`…: its records name tester`), a record that never ended, a step or retro with no agent, a step with no model; each line names the record as the command printed it |
| 2 | `UNKNOWN: <reason>` | nothing to judge: the read lists no record of the issue (`dispatch steps lists no record of <ISSUE>`), a command failed (its exit and what it printed), no `dispatch` is on PATH, an answer is no read of the issue or of its project (no header, a line that is neither a run nor the line of a task of the plan, `task <task> needs …`, which the read passes over, the `Experiment …` line anywhere but right after the header, or a header whose count differs from the lines of runs below it), or the plan read gives no plan to judge by: it lists no line of the issue, which is then not done, Dispatch holds no plan of it, or the plan has more than one task, of which `dispatch plans` names the first's steps alone; a usage error is exit 2 too, with the usage on stderr |

`scripts/e2e/lib/step-records-read.test.ts` (`bun test scripts/e2e/lib`, in CI's `test` job) runs it against a `dispatch` stand-in on PATH that prints a recorded answer of each command, the plan's as `dispatch plans` itself renders it: a whole answer passes with or without the `Experiment …` line right after the header, and with a run's line ending in each end `dispatch steps` prints after its 16 words, a run's line with any other end there is `UNKNOWN`, the merge record missing fails, the record of the plan's last step lost fails, an empty read is `UNKNOWN`, and each fault above has its row.

## plan-ratings.sh

```sh
LEGION_TEST_PG_DSN=postgres://<user>@127.0.0.1:<port>/<database>?sslmode=disable \
  [LEGION_E2E_NATS_BIN=<nats-server>] bash scripts/e2e/plan-ratings.sh     # → "plan ratings e2e: PASS in <n>s", exit 0
```

The live proof that each retro of an issue rates the plan the issue ran and that a person lists the finished issues of a project with `dispatch plans`, each with its plan, its ratings with their reasons, its time and its count of failed steps, run before the change merges.
It runs on any Linux host with `go`, `git`, `jj` 0.38 or later (the daemon's boot refuses to start without them), `awk`, `bun` (after `bun install` at the checkout's root) and `python3` (for [`lib/loopback-dsn.py`](#libloopback-dsnpy)) — no Docker, no cluster, no GitHub, no deployed Dispatch.
`LEGION_TEST_PG_DSN` is required, its host must be loopback, and, as for [`step-records.sh`](#step-recordssh), the driver also creates Dispatch's own database on that server and drops it on exit, so the DSN's role must be allowed to create and drop databases and the server must offer `pgvector`.
The script starts no database, and the broker is the run's own.
A run takes about a minute with a warm Go build cache (53 s measured on a loaded host, 17 s of it building the driver and 33 s the proof, which builds Dispatch first) and up to five minutes cold, most of it building Dispatch and the driver.
The four checks are [`lib/live-daemon-proof.sh`](#liblive-daemon-proofsh)'s;
before them the script refuses a host with no `bun` or no `node_modules`, and exports `LEGION_E2E_REPO_ROOT`, the checkout the driver builds Dispatch from and runs the CLI and the read script out of.

| check | what it holds |
| :--- | :--- |
| `prerequisites` | as for [`handoff-records.sh`](#handoff-recordssh) |
| `broker` | that `nats-server`, with JetStream, listening on 127.0.0.1 and ready |
| `driver` | a test binary of `TestPlanRatingsLive` (`internal/daemon/plan_ratings_live_test.go`, `-tags e2e`) |
| `proof` | the steps below, each printing what it drove and what it read back between its own `== <name>` and `ok <name>` |

Nothing of the record path is stood in for.
The driver is [`step-records.sh`](#step-recordssh)'s, over four issues of one project of the run's own (`SR<6 hex>`) instead of one, each seeded and booted as that driver seeds and boots its issue, so each plan and each rating goes through the daemon's outbox and its Dispatch client to the real `PUT /api/v1/issues/{key}/plans/{id}` and `PUT /api/v1/issues/{key}/steps/{id}/rating`.
The first three issues walk side by side, one step of each in turn, as the package's whole-daemon test of the read by project walks them (`walkThreeRated`, `internal/daemon/plan_ratings_test.go`).
The reader is the real `dispatch` CLI (`bun packages/envoy-client/bin/dispatch.ts plans --project <PROJECT>`), run as `step-records.sh`'s driver runs it, as the person who set the project up, with their personal token.

| step | driven by | read back as |
| :--- | :--- | :--- |
| `three-finished-issues-each-rated` | three issues walked planning to done, the first with a person's review requesting changes once; their retros' completions rating the plan 3, 4 and 5, each with a reason; the merges of the second, the third and the first, in that order, each once the close before it has reached Dispatch, so the newest close first is neither the keys' order nor its reverse; `dispatch plans --project <PROJECT>` as the person, once the read by project holds all of it; then [`plan-ratings-read.sh`](#plan-ratings-readsh) on the first issue and on the fourth, in the person's shell with a `dispatch` on PATH that runs the same CLI | the header `<PROJECT>: 3 of 3 finished issues with a plan or a rating; 3 finished in all; --since <RFC 3339 time> prints every finished issue closed since then` and three lines, the first, the third and the second issue in that order (newest close first), each with `plan default (1 tasks: planner implementer tester reviewer acceptance:owner)`, its one rating `<n>/5 "<reason>"`, its time from the earliest start to the latest end of its step records, and `failed steps` 1, 0 and 0; the read script exits 0 on the first issue with a `PASS` line that names its rating and reason, and 1 on the fourth, which is not finished (`no line of <ISSUE>`); control: the failed review's record deleted from Dispatch's database (its `workflow_nodes` row and every `workflow_tuples` row naming it), the same parse reports the first issue's `failed steps 0` where 1 is wanted |
| `a-retro-with-no-rating-is-refused` | the fourth issue walked to its retro; the retro's completion with no rating, from the implementer's claim at the plugin contract that added the rating (`api.PlanRatingContract`) or later; then the same completion with `planRating` 4 and a reason | `400 PLAN_RATING_REQUIRED` and the issue still in `retro`; control: `200` and the issue in `merging`, so the refusal is the rating's and no refusal of every retro; the fourth issue goes no further, so the read by project lists the three alone |

Each issue's line also holds `on set model <n> off 0 unknown 1` before its count of fixes: `<n>` counts its records that name an agent, less the merge.
The merge counts as unknown, since its agent never registers and no read of its calls is answered.
The times print as `0h0m`: the walks take seconds, and `dispatch plans` prints whole minutes.
A plugin of the release before that contract is no step here: the package's whole-daemon test `TestAnOldPluginsRetroCompletesWithNoRatingAcrossTheDeploy` (`internal/daemon/plan_ratings_test.go`) holds that its retro, in its turn when the daemon is upgraded, completes with no rating and that the daemon writes none.
What the proof stands in for is what [`step-records.sh`](#step-recordssh) stands in for.
`PLAN_RATINGS_EVIDENCE_DIR` (default a fresh directory under `TMPDIR`, kept and printed) keeps the transcript, the `nats-server`'s log, the daemon's own, Dispatch's (`dispatch.log`) and the driver's output.

### What each check catches

Each check ends the run non-zero on the first fault below that it meets.
The four of the library name themselves in their `FAIL` line; a step of the proof that fails is the last `== <name>` before the test's own failure, which `FAIL proof` follows.

- `prerequisites`: no `LEGION_TEST_PG_DSN`, no `go`, `awk` or `python3` on PATH, a DSN whose host is not loopback (exit 2), or no `nats-server` named or installable; before it the script refuses a host with no `bun` or no `node_modules`.

- `broker`: a `nats-server` that does not come up with JetStream on 127.0.0.1.

- `driver`: a test binary of `TestPlanRatingsLive` that does not build with `-tags e2e`.

- `three-finished-issues-each-rated`: a plan or a rating that never reaches Dispatch, a rating without its reason, the finished issues in any order but newest close first, a time or a count of failed steps the records do not give, a fourth issue the read lists although it is not finished, or a read script that does not pass on the first issue and fail on the fourth;
  its control fails when the count of failed steps does not follow the records, since the parse must fail once the failed review's record is gone.
  It also catches counts against the set model that the issue's records do not give.

- `a-retro-with-no-rating-is-refused`: the daemon taking a retro's completion with no rating from a claim at the contract that added the rating, the issue leaving `retro` on that completion, or the same completion with a rating refused.

### A control to run by hand

This change of the daemon makes the second step fail while the first passes, which shows the proof can see the fault it is for.
In `packages/daemon/internal/workflow/plan.go`, in `planRatingRefusal`, delete the `case endsRetro && fact.PlanRating == nil && fact.MustRate:` case and its return, so the workflow takes a completion that ends the retro and carries no rating from any plugin, as it does from one of the release before.
Run on 2026-11-19 on a loaded host, it failed after 46 s with these lines, the project's key, the times, the line of the driver's call and the plugin contract aside (the claim's contract is the daemon's own, `DaemonAPIVersion`):

```sh
LEGION_TEST_PG_DSN=… bash scripts/e2e/plan-ratings.sh
# → ok three-finished-issues-each-rated (<n>s)
#   == a-retro-with-no-rating-is-refused
#      planning, implementing, testing, an approving review and the architect's sign-off walked SR<6 hex>-4 to its retro
#       plan_ratings_live_test.go:<line of l.unratedRetroRefused(c)>: the retro's completion of SR<6 hex>-4 with no rating from the implementer at plugin contract <DaemonAPIVersion> = 200 {}
#           , want 400 PLAN_RATING_REQUIRED
#   --- FAIL: TestPlanRatingsLive (<n>s)
#   FAIL proof: the proof's driver failed; see <evidence>/proof.log and <evidence>/daemon.log
#   plan ratings e2e: FAIL at proof after <n>s (evidence: <evidence>)
#   exit 1
```

Put the case back before anything else runs from that checkout.

## plan-ratings-read.sh

```sh
scripts/e2e/plan-ratings-read.sh <PROJECT> <ISSUE>     # → "PASS: <ISSUE>: plan …, ratings …, time …, failed steps <n>[, variant <experiment>/<variant>]", exit 0
```

The check after the merge: once the release that rates each plan reaches a deployment, one real issue of the project runs to done there, and this script reads it among the project's finished issues.
It runs `dispatch plans --project <PROJECT> --since 1970-01-01T00:00:00Z` once and prints what the command printed, then one verdict on the line of `<ISSUE>`, an issue of `<PROJECT>`.
The explicit window lists every finished issue of the project, so an issue with no plan and no rating is listed and its faults named; with no `--since` the command lists only the newest issues that have a plan or a rating.
It reads each line after the header as one finished issue, which holds `on set model <-|n> off <-|n> unknown <-|n>` after `failed steps <n>`, and then `fixes <n>`, which a Dispatch older than the count of fixes leaves out.
The line ends there where the records of the issue's newest run name no experiment, and with `variant <experiment>/<variant>` where they name one.
It runs where the operator runs `dispatch` by hand, with the operator's own credential: the `dispatch` command on PATH, the session the operator's shell names (`DISPATCH_HOST`, `DISPATCH_SESSION_ID`) and the deployed Dispatch and token the operator's `envoy.json`, or `DISPATCH_URL` and `DISPATCH_TOKEN`, name.
It sets none of those, reads no credential of its own, writes nothing and starts nothing.
It reads no file but `lib/dispatch-read.sh` beside it, so a copy of the two runs outside a checkout of this repository too.
It judges no other issue: a finished issue Legion never ran lists `plan none`, `ratings none` and `time -`, and one it ran before the release that rates each plan lists `plan none` and `ratings none`, with the span of the step records the release that records each step wrote of it, or `time -` where there are none, which is true of what Dispatch holds of each.
The issue's own `time -` is no fault either: it is Dispatch knowing no span of the issue's step records (no record has a start, none has an end, or the latest end is before the earliest start), which says nothing of its plan or its ratings, so the verdict prints that time as `unknown` and judges the rest.

| exit | printed | when |
| :--- | :--- | :--- |
| 0 | `PASS: <ISSUE>: plan <plan>, ratings <ratings>, time <time>, failed steps <n>[, variant <experiment>/<variant>]` | the read lists the issue with a plan and at least one rating, each rating with a reason; the line names each rating with its reason as the command printed them, the time as printed, or `unknown` for `-`, and the variant where the issue's line ends with one |
| 1 | one `FAIL: …` line per fault | the read lists finished issues and the issue's line does not hold: no plan, no rating, a rating with an empty reason, each such line naming the issue's line as the command printed it; or the read lists no line of the issue (`the read lists <n> finished issues of <PROJECT> and no line of <ISSUE>`), or lists it twice (`the read lists <ISSUE> <n> times`) |
| 2 | `UNKNOWN: <reason>` | nothing to judge: the read lists no finished issue of the project (`dispatch plans lists no finished issue of <PROJECT>`), the command failed (its exit and what it printed), no `dispatch` is on PATH, or the answer is no read of the project (no header, a line that is no finished issue, a rating that is not `<n>/<top> "<reason>"`, a header whose count differs from the lines below it); a usage error is exit 2 too, with the usage on stderr: a project key and the key of an issue of that project |

`scripts/e2e/lib/plan-ratings-read.test.ts` (`bun test scripts/e2e/lib`, in CI's `test` job) runs it against a `dispatch` stand-in on PATH that prints an answer the real command rendered: envoy-client's `dispatch plans` code prints typed finished issues, so a line it prints that this script cannot read fails the test.
Among its cases: a whole answer passes, an issue rated twice passes, an issue its owner planned passes, an issue of an experiment's group passes naming its variant, a line with no count of fixes passes with or without a variant, an empty read is `UNKNOWN`, and each fault above has its row.
[`plan-ratings.sh`](#plan-ratingssh)'s first step runs it against the Dispatch this checkout builds, with a `dispatch` on PATH that runs the same CLI, so it also reads finished issues a real Dispatch served rather than ones the test typed.

## plan-guidance.sh

```sh
LEGION_TEST_PG_DSN=postgres://<user>@127.0.0.1:<port>/<database>?sslmode=disable \
  [LEGION_E2E_NATS_BIN=<nats-server>] bash scripts/e2e/plan-guidance.sh     # → "plan guidance control e2e: PASS in <n>s", then "plan guidance e2e: PASS in <n>s", exit 0
LEGION_TEST_PG_DSN=… bash scripts/e2e/plan-guidance.sh --control           # the control alone → "plan guidance control e2e: PASS in <n>s", exit 0
```

The live proof that a deployment's plan guidance (`plan_guidance` in `legion.yaml`) reaches the launch of an owner and of no other agent.
It runs where [`handoff-records.sh`](#handoff-recordssh) runs, with the same inputs and refusals but `bun`, which it does not need:
`go`, `git`, `jj` 0.38 or later, `awk` and `python3`, and a loopback `LEGION_TEST_PG_DSN` whose role may create and drop Dispatch's database, on a server that offers `pgvector`.
It makes [`lib/live-daemon-proof.sh`](#liblive-daemon-proofsh)'s run twice, each with its own broker:
first the control, a test binary of `TestPlanGuidanceControlLive`, then the proof, one of `TestPlanGuidanceLive` (both in `internal/daemon/plan_guidance_live_test.go`, `-tags e2e`).
The control is the script again, run as a shell of its own with `--control`, so that run's exit trap and end mark are its own ([`lib/run-verdict.sh`](#librun-verdictsh)), and a control that fails ends the script with its status before the proof starts.
Any other argument is refused with exit 2.

The rig is `step-records.sh`'s (`newStepRecordsRigWith`, in `internal/daemon/step_records_rig_test.go`):
the real Dispatch server on a database of its own, a project of the run's own (`SR<6 hex>`) with one issue a person creates, in progress with the `legion` label, seeded in the daemon's store at `admitted` with its design gate approved, and the whole daemon booted through `run` with `dispatch_url` at that server.
The boot launches the issue's architect and the admission pass its planner, the agent of the issue's first step.
The runtime is the package's fake one, which records each launch's spec, and each check composes the launch's prompt from that spec with `runtime.ComposePrompt`, the function every runtime writes an agent's prompt file with.

| step | read back as |
| :--- | :--- |
| `owner-has-guidance` | the architect's launch reads `<state_dir>/plan-guidance.md`, and its composed prompt holds `# Plan guidance of this deployment (<project>)` and the planted text once each, after the launch's own addressing |
| `worker-has-none` | the planner's launch reads no guidance, and its composed prompt holds neither |
| `settings-serve-the-key` | `GET /legion/v1/state`, the route `legion state --json` prints, serves `settings.plan_guidance`, the guidance file's path |
| `check-config-names-it` | `legion config check`, built from this checkout, on a `legion.yaml` that names the same file, exits 0 and prints `plan_guidance: <path> — each owner's system prompt carries this guidance after its addressing; Legion requires none of it` |

The control prints each step as `control-<step>`:
with `plan_guidance` unset, `owner-has-guidance`, `settings-serve-the-key` and `check-config-names-it` must fail and `worker-has-none` must hold, so each of the three checks that need the key fails the control when it would hold whatever the deployment sets.
The live proof cannot show `worker-has-none` failing, since no deployment it runs gives a worker the guidance:
the unit test `TestOnlyAnOwnersPromptHoldsThePlanGuidance` holds that fault.
What the proof stands in for:
the broker is a native `nats-server`; GitHub, the Apps' tokens and Envoy's listener are `step-records.sh`'s stand-ins;
and no agent runs, so the proof reads the prompt each launch was given, not what an agent did with it.
`PLAN_GUIDANCE_EVIDENCE_DIR` (default a fresh directory under `TMPDIR`, kept and printed) keeps, under `control/` and `run/`, each run's transcript, the `nats-server`'s log, the daemon's own, Dispatch's (`dispatch.log`) and the driver's output.

## step-models-check.sh

```sh
scripts/e2e/step-models-check.sh --issue <KEY> [--issue <KEY> …] --daemon-log <file> --agents <file> [--lower-one]     # → "c-real: PASS", exit 0
```

The check `c-real` after the release, and a second comparison beside it, `live-at-both-reads`.
It runs `dispatch steps --issue <KEY>` once for each `--issue`, in the order given, and prints what each run printed.
Then `bun` runs `lib/step-models-check.ts`, which joins each record to the daemon's log lines of its reads and judges it.
It runs where the operator runs `dispatch` by hand, with the operator's own credential, as [`step-records-read.sh`](#step-records-readsh) does.
It also needs `bun` on PATH, the daemon's JSON log and each agent's transcript.
It sets no credential, reads no credential of its own, and writes only a scratch directory that it removes.

Each item below names an input, then what it means.

- `--daemon-log` names the daemon's JSON log.
  It reads each line whose `msg` is `workflow: a step used a read of its agent's calls`.
  The daemon writes one such line for each read that a step's start or end used.

- `--agents` names a JSON file that gives each claim its `harness` (`omp` or `claude`), its `transcript` and its `setModel`.
  A relative `transcript` path is read from the directory of the agents file.
  `setModel` is the model that the deployment's settings give the claim's role.
  Read it from those settings, never from a record, and keep a copy of the settings as evidence.
  Each record that names a model needs its agent in the file.
  A record names a model where its set model, an answering model or its last model is not `-`.

- `--lower-one` lowers the first count of each taken step of both comparisons by 1, and keeps its set model.
  It is the negative control of `c-real`: each verdict whose comparison took a step must then be `FAIL`, and a `c-real` of `FAIL` exits 1.
  A comparison that took no step still prints `UNKNOWN`.

Each item below names what it reads, then how.

- Where the issue's newest run is in an experiment, `dispatch steps` prints `Experiment <experiment>: variant <variant>.` right after its header.
  That line is read at line 2 alone, as [`step-records-read.sh`](#step-records-readsh) reads it.
  Anywhere else it is no run, and the verdict is `UNKNOWN`.

- A record's read lines are those of its issue, task, place (the line's step), kind and start.
  Two starts are one where they differ by less than 1 µs, since `dispatch steps` prints six fraction digits at most.

- In an Oh My Pi session file, a response is each `message` entry of the role `assistant`.
  It is named `<provider>/<model>`, at the entry's `timestamp`, and it counts unless its stop reason is `error`.
  A `model_usage` entry is an upkeep call, and no response.

- In a Claude Code transcript, a response is each assistant line, taken once by its `message.id`.
  It is named `anthropic/<model>`, at the time of its last line, and it counts unless its model is `<synthetic>`.
  A line whose `parent_tool_use_id` is a string, or whose `isSidechain` is true, is a subagent's, and no part of the agent's own conversation.

- A transcript holds the model of each response, counted or not.
  It also holds the model of each `model_change` entry (Oh My Pi) and `system` `init` line (Claude Code).
  A Claude Code transcript also holds the `requestedModel` of each assistant line of the agent's own conversation: the model Claude Code asked for.

- A response holds a completion call where it calls the `legion` tool with the op `handoff_complete` or `sign_off`.
  The daemon's end line says `endedBy` `agent` only for the facts these two ops make.
  An Oh My Pi session writes the call as a `toolCall` block named `legion`.
  A Claude Code transcript writes it as a `tool_use` block named `mcp__legion__legion`, on any line of the response.

- The completion's response of a step that its agent ended is found by its call, never by its time.
  It is the last response that holds the call after the start read and up to the end read.
  Where there is none, it is the first response after the end read, where that one holds the call.
  That response must come before the claim's next read.
  The clock of the agent's machine may run ahead of the daemon's clock, and then the completion's response ends after the end read.
  The bound of the claim's next read keeps a later step's call from counting as this step's.

- Each read has two gaps: the seconds since the last response before it, and the seconds to the next response after it.
  Every response counts here, error and synthetic ones too.
  The check looks for that response only on a step with one start read and one end read of one launch, neither final.
  Then both gaps of the end read leave out the completion's response.
  A read is within 2 s of a response where either gap is under 2 s.

Each item below names a comparison, then what it takes and judges.

- `c-real` takes, for each harness of the agents file, the first step that its agent ended, in `--issue` order and then in printed order.
  Its agent ended it where the daemon's end line of the step says `endedBy` `agent`.
  The step needs one start read and one end read of one launch, neither final totals, and neither within 2 s of a response.
  Where a response holds its completion call, the 2 s test of its end read leaves that response out.
  Every other response keeps the test at both reads, and where no response holds the call, the end read leaves out none.
  At the start read every response keeps the test, the completion's too, since that read may not yet count it.
  Its set model must be the agent's `setModel`, and its counts must be known and total at least 1.
  Its counts must equal, model by model, the transcript's counted responses after the start read and up to the end read, with the completion's response.
  That response counts where its time lies after the end read too.
  No record of the issues may name a set, answering or last model that its agent's transcript does not hold.
  A harness with no such step prints `c-real: UNKNOWN: took no step of harness <harness>`, and no other kind of step stands in for it.

- `live-at-both-reads` is no part of `c-real`.
  For each harness, it takes the first step that another fact ended, on the same two reads, and holds it to the same four things.
  Its end read leaves out no response, and its count holds no response after the end read.

- For each step that its agent ended, taken or not, it prints one `GAP:` line.
  That line gives each read's two gaps, or says why the read is missing or final.
  Where the check looked for the completion's response, the line names it and how far before or after the end read it ended.
  Where no response holds the completion call, it says so.
  A harness with no such step prints `GAP: harness <harness>: saw no step that its agent ended`.

| exit | printed | when |
| :--- | :--- | :--- |
| 0 | `PASS: c-real: harness <harness>: <ISSUE> <task> <step> <kind> attempt <a>: <model>=<calls>,…` for each harness, then `c-real: PASS` | each harness took a step that shows the four things, and no record names a model its transcript does not hold |
| 1 | one `FAIL: …` line for each fault, then `c-real: FAIL` | a taken step's set model or counts do not hold, or a record names a model its transcript does not hold |
| 2 | `UNKNOWN: <reason>` or `c-real: UNKNOWN: took no step of harness <harness>`, then `c-real: UNKNOWN` | a harness took no step, or it could read nothing to judge |

It could read nothing to judge where a command failed, a line has fewer than 16 words or words after them that are neither the run's commits (` at <start>..<end>`) nor the check a fix fixes (` fix of <check>`), or the log holds no read line.
The same holds where a log line holds the read line's message and is no JSON, or where a record that names a set, answering or last model has an agent that the agents file lacks.
Each `PASS:` or `FAIL:` line of a taken step names its harness, so a pass shows each harness that it covered.
Its last two lines are `c-real: <verdict>` and `live-at-both-reads: <verdict>`, on every exit.
A usage error is exit 2 too, with the usage on stderr.

A run on real harnesses may show that `c-real` cannot be met as written.
One case is a `c-real: UNKNOWN` because no step that its agent ended meets the 2 s rule.
Another is a model sentence that fails on a model that the transcript's form cannot hold.
The person who ran it then stops, and changes nothing in the comparator, the stand-ins or the steps to make it pass.
They report the `GAP:` lines and the transcript entries they read, and only whoever approved the check may change the definition of `c-real` above.
A reviewer's step that a GitHub review ends, and each merge step, never counts as ended by its agent.
So a deployment that runs a harness only on reviewers or mergers prints `UNKNOWN` for that harness.

`scripts/e2e/lib/step-models-check.test.ts` (`bun test scripts/e2e/lib`, in CI's `test` job) runs it against a `dispatch` stand-in on PATH that answers each `--issue` with its own records.
Its inputs are the fixtures of `scripts/e2e/lib/testdata/step-models/`, whose README says which are captured and which are made.
Each fault above has its row, `--lower-one` fails both comparisons, and two issues each answer their own records.
One row renders the made records through the real `dispatch steps` code and holds the text to the fixture.
Three rows read what the whole-chain test captured in CI: a Claude Code session, and both issues' records, read lines and transcripts.
The other rows read made read lines, or none.

## review-range.sh

```sh
LEGION_TEST_PG_DSN=postgres://<user>@127.0.0.1:<port>/<database>?sslmode=disable \
  [LEGION_E2E_NATS_BIN=<nats-server>] bash scripts/e2e/review-range.sh     # → "review range e2e: PASS in <n>s", exit 0
```

The live proof that a later review round is told the commit the review before it read:
the task the daemon prompts the reviewer with in its second round holds ` Last reviewed commit: <sha>.`, the head the reviewer's own deciding review of the first round named in its Legion footer, a review whose footer names the entry of that round, which the daemon keeps on the reviewer's phases row (`phases.reviewed_head`).
It runs where [`handoff-records.sh`](#handoff-recordssh) runs, with the same inputs and refusals:
`go`, `git`, `jj` 0.38 or later, `awk`, `bun` (after `bun install` at the checkout's root) and `python3`, and a loopback `LEGION_TEST_PG_DSN` whose role may create and drop Dispatch's database, on a server that offers `pgvector`.
The broker is the run's own, as for [`child-adoption.sh`](#child-adoptionsh).
A run took 51 s on a shared devbox under load with a warm Go build cache: 3 s for the prerequisites, 0 s for the broker, 20 s building the driver and 28 s for the proof, whose first 4 s build Dispatch.
The four checks are [`lib/live-daemon-proof.sh`](#liblive-daemon-proofsh)'s, and the `driver` check builds a test binary of `TestReviewRangeLive` (`internal/daemon/review_range_live_test.go`, `-tags e2e`).

The rig is `handoff-records.sh`'s (`startOnDispatch` and `seedIssues`, in `internal/daemon/handoff_records_live_test.go`):
the real Dispatch server on a database of its own, a project of the run's own (`RR<6 hex>`) with `acme/widgets` as its default repository, the whole daemon booted through `run` with `dispatch_url` at that server, each handoff written with the real `dispatch` CLI as the session its claim registered, and each claim brought to ready over the daemon's worker stream as its pane's shim brings it.
Three issues are seeded in `testing` on open pull requests whose heads are commit ids of 40 lowercase hexadecimal characters, each with its tester's launch for the boot to relaunch.
The reviewer's review is the review App's own, published on the `ENVOY_NOTIFICATIONS` stream as Envoy relays GitHub's webhook before the reviewer completes, as the reviewer posts it, its Legion footer naming the pull request's head, a session and the entry of its round.
The driver reads that entry from the task the daemon delivered the reviewer's shim, as an agent reads its task: the number of its last sentence, ` Review entry: <n>.`, which is the entry the reviewer's phases row stands at.
A footer that names another head, or none, is set aside and decides nothing.
A footer that names a session other than the one the claims record holds for the claim the daemon starts the reviewer under is set aside too, in the first round as in every later one, though the reviewer's phases row names no claim before its first completion.
Only the reviewer's own review decides the round, and only such a review whose footer names the entry the reviewer's phases row stands at makes the daemon keep the head as the commit the reviewer read.
A footer that names no entry, or another entry, still decides the round and keeps no commit; no time is compared.
Each check first holds that the task it reads is the reviewing task of its round:
it says `Phase: reviewing.` and names the tester's handoff of that round by its version, so a check of an absence cannot pass on a task of another round.

| step | driven by | read back as |
| :--- | :--- | :--- |
| `round-1-names-no-commit` | the relaunched tester, prompted to resume its phase, writes its `test` handoff and completes with `pass`; the reviewer the daemon starts registers | the issue in `reviewing`; the reviewer's task names test version 1 and ends with ` Last reviewed commit: none.` and then its entry, the commit's label in it once |
| `round-2-names-the-commit-of-round-1` | the review App's `REQUEST_CHANGES` at the first head, its footer naming the entry the reviewer's task of round 1 ends with; the implementer's push of a second head and GitHub's synchronize; the implementer's `implement` handoff and its completion at that head; the tester's second `test` handoff and its `pass` | `implementing`, with `phases.reviewed_head` of the reviewer at the first head; the pull request at the second head; `testing`; then `reviewing`, with the reviewer's task naming test version 2 and holding ` Last reviewed commit: <first head>.` |
| `control-no-record-no-commit` | the same first round and review on the second issue; `phases.reviewed_head` of its reviewer cleared in the daemon's database; the same second round | the first round's task ends with ` Last reviewed commit: none.` and its entry; the column holds the first head before the clear and reads empty after it; the second round's task names test version 2 and ends with ` Last reviewed commit: none.` and its entry, where the step before it, the same run with the clear left out, names the first head |
| `other-session-records-no-commit` | the same first round on the third issue; the review App's `REQUEST_CHANGES` at the first head, its footer naming a session the reviewer's claim did not register and the entry the reviewer's task named | the first round's task ends with ` Last reviewed commit: none.` and its entry; the issue still in `reviewing`, the review set aside, with `phases.reviewed_head` of the reviewer empty, where `round-2-names-the-commit-of-round-1`, the same first round with the reviewer's own session, moves the issue to `implementing` with the column at the first head |

The proof's own control: with the commit's sentence taken out of `Sentences` in `internal/reviewround/reviewround.go`, `round-1-names-no-commit` fails, its task ending with its entry and naming no ` Last reviewed commit: none.`, since a first round's task carries that sentence too.
With the write of `phases.reviewed_head` taken out of `internal/workflow/review.go` and the step before it left out, `control-no-record-no-commit` fails before its clear, the column reading empty where it should hold the first head.
With `internal/workflow/review.go` judging who decides a round by the session of the claim the reviewer's phases row names, `round-2-names-the-commit-of-round-1` fails first, timing out while it waits for the issue in `implementing`: that row names no claim before the reviewer's first completion, so no session is found, and the reviewer's own `REQUEST_CHANGES` waits and decides nothing (`workflow: a review of the review App waits` in the daemon's log).
It fails the same way with the write of `phases.reviewed_head` reading the row's claim too, since that review never reaches the write.
With `internal/workflow/review.go` comparing the review's submission time with the moment the reviewer's row took its entry (`fact.SubmittedAt.After(reviewer.EntryRaisedAt)`) in place of the two cases that compare the footer's entry with the row's, `round-2-names-the-commit-of-round-1` fails, its task naming test version 2 and no commit:
GitHub's submission time is to the second, so the review the driver publishes in the second its round's entry was raised reads as submitted before that entry (in the measured run, `submitted_at=…12:28:03.000Z`, `entry_raised_at=…12:28:03.467Z` in the daemon's log), and the review decides the round and records no commit.
Five tests of `internal/workflow` fail with it as well: `TestAReviewFromBeforeAReadmissionAppliedAfterThePromotionMovesNoCommit`, `TestAReviewOfTheRoundBeforeAReadmissionMovesNoCommitWhateverTimeGitHubGivesIt`, `TestAReviewWithNoSubmissionTimeMovesTheCommitWhenItNamesItsEntry`, `TestACarriedReviewersReviewMovesTheCommitOnlyWhenItNamesThePromotionsEntry` and `TestOnlyAReviewOfTheEntryThatStandsMovesTheCommit`.
What the proof stands in for:
the broker is a native `nats-server`; GitHub is one REST stand-in (`reviewRangeGitHub`: each repository with default branch `main`, and each issue's branch listing its one open pull request at the head the step last set, which the implementer's completion reads);
the Apps' tokens are placeholders; Envoy's listener is the package's `noticeListener`;
and no agent runs.
The stand-in answers every other route `404`, so the daemon's own read of the pull request, at its start and after each recorded handoff (`readIssuePullRequest` in `internal/daemon/issue_reads.go`), fails and is logged, and the review reaches the daemon only as its webhook.
The read of the pull request's reviews that applies a review whose webhook never arrived (`readReviews` in `internal/daemon/review_reads.go`) hands the workflow the same review, which records the reviewed commit in the same step when it is the reviewer's own review of the entry that stands: its footer names the entry the reviewer's phases row stands at (`review` in `internal/workflow/review.go`); this proof does not drive that read.
`REVIEW_RANGE_EVIDENCE_DIR` (default a fresh directory under `TMPDIR`, kept and printed) keeps the transcript, the `nats-server`'s log, the daemon's own, Dispatch's (`dispatch.log`) and the driver's output.

## owner-steps.sh

```sh
LEGION_TEST_PG_DSN=postgres://<user>@127.0.0.1:<port>/<database>?sslmode=disable \
  [LEGION_E2E_NATS_BIN=<nats-server>] bash scripts/e2e/owner-steps.sh     # → "owner steps e2e: PASS in <n>s", exit 0
```

The live proof that the plan the owner of an issue gives picks which of today's steps run, run before the change merges.
It runs on any Linux host with `go`, `git`, `jj` 0.38 or later (the daemon's boot refuses to start without them), `awk`, `bun` (after `bun install` at the checkout's root) and `python3` (for [`lib/loopback-dsn.py`](#libloopback-dsnpy)) — no Docker, no cluster, no GitHub, no deployed Dispatch.
`LEGION_TEST_PG_DSN` is required, its host must be loopback, and, as for [`step-records.sh`](#step-recordssh), the driver also creates Dispatch's own database on that server and drops it on exit, so the DSN's role must be allowed to create and drop databases and the server must offer `pgvector`.
The script starts no database, and the broker is the run's own.
A run takes two to five minutes, most of it building Dispatch and the driver; two runs measured on a loaded host with a warm Go build cache took 44 s and 36 s, 7 to 17 s of it building the driver.
The four checks of the run are [`lib/live-daemon-proof.sh`](#liblive-daemon-proofsh)'s;
before them the script refuses a host with no `bun` or no `node_modules`, and exports `LEGION_E2E_REPO_ROOT`, the checkout the driver builds Dispatch from and runs the CLI out of.

| check | what it holds |
| :--- | :--- |
| `prerequisites` | as for [`handoff-records.sh`](#handoff-recordssh) |
| `broker` | that `nats-server`, with JetStream, listening on 127.0.0.1 and ready |
| `driver` | a test binary of `TestOwnerStepsLive` (`internal/daemon/owner_steps_live_test.go`, `-tags e2e`) |
| `proof` | the checks below, each printing what it drove and what it read back between its own `== <name>` and one line `ok <name>` or `FAIL <name>` |

Nothing of the plan's path is stood in for.
Dispatch is the real server this checkout builds, the daemon is the whole daemon with `dispatch_url` at it, and `register_plan` reads the plan's version from Dispatch with the daemon's own client.
The rig is the package's rig of an owner's plan (`ownerStepsRig`, `internal/daemon/owner_steps_rig_test.go`), over five issues of one project of the run's own (`OS<6 hex>`), each created with a spec and seeded at admitted with no design gate and no pull request, so nothing of an issue starts before a person approves its spec and its architect registers it.
Its walk takes the plan the owner gives and the answer of each step's agent (`walkSteps`), so a later check walks another plan or a failed step with the same rig.
Each fact of GitHub reaches the daemon through its own reads and its own intake, never through a write to its store: the fake GitHub API lists the issue's pull request from the implementer's completion on, so the completion's own read of the branch applies the opened; a review is a person's on the run's broker; the merge is GitHub's envelope there.
The owner writes with the real `dispatch` CLI under bun in the architect's session, and the reader of the steps is the same CLI as the person who set the project up, with their personal token.

| check | driven by | read back as | the fault it catches |
| :--- | :--- | :--- | :--- |
| `plan-written` | the owner's session writes `plan.md` on the first issue with one block `:::plan_task{#a steps="implementer reviewer"}` through `dispatch artifact` | the daemon's own client reads version 1 with one `plan_task` block `a` whose `steps` is `implementer reviewer` | Dispatch drops the `steps` attribute of a block, or keeps no blocks for a version |
| `plan-registered` | `POST /legion/v1/plans/register` with the architect's grant and version 1, while the issue stands at admitted | `200` with the plan at version 1 and one task `a` naming `implementer` and `reviewer` | the route refuses an owner's plan this release carries out, or reads another version |
| `walk-implementer-reviewer` | the spec approved and registered; the walk of the plan: the implementer's completion, a person's approving review, the retro, GitHub's merge | the issue stands in implementing, reviewing, retro and merging in turn, then leaves merging for `verifying`, where its close waits for its checks, or for `done` once they pass, and no planner and no tester was ever launched | the walk runs today's line, or a step the plan does not name |
| `steps-read` | `dispatch steps --issue <KEY>` as the person | the header `<KEY>: 4 steps in 1 tasks`, task `a`'s step 1 implementer and step 2 reviewer, then the retro and the merge, each ended `passed` with an agent | a step record names the task `default` or the place of today's line |
| `walk-default-steps` | the second issue, given no plan, walked from planning to its merge, the architect signing off its acceptance | the seven phases from planning to merging in turn, then `verifying` or `done`; `issue_plans` version 0 of the source `default`, `plan_tasks` task `default` ending `done`, `plan_steps` at places 1 to 5, one start of each step in `step_starts`, and the seven records of task `default` in `dispatch steps` | an issue with no plan gets no rows of the default steps, or its walk drops one |
| `control-default-rows-deleted` | the third issue, given no plan, with its rows deleted from `plan_steps`, `plan_tasks` and `issue_plans` while its planner works; it walks today's line to its merge | the check of `walk-default-steps`' rows fails on it, saying its `issue_plans` rows are `[]` | that check passes whatever the store holds |
| `control-refused` | `register_plan` of a plan whose task `a` names `implementer checker` | `409 PLAN_REFUSED` with the reason `step 2 of task a names the role checker, which neither the deployment nor the plan defines.`, and no plan rows | the route takes a role nobody defines |
| `control-no-plan-rows` | the fourth issue given the plan `implementer reviewer`, with its rows deleted before its spec is registered | it starts a planner, and the check of `walk-implementer-reviewer` fails on it, naming planning as its first step | that check passes on an issue that walks today's line |
| `control-tester-first` | `register_plan` of the fifth issue's plan whose task `a` names `tester implementer`, while it stands at admitted | `409 PLAN_REFUSED` with the one reason `step 1 of task a names tester, and no step before it names the role implementer, whose pull request tester reads; a role of this deployment that reports pass or fail needs none. This release of Legion does not carry it out yet.`, and no plan rows | the route takes a step that reads a pull request no step before it opens |
| `walk-any-order` | the fifth issue given the plan `implementer reviewer tester`, its spec approved and registered; the walk of the plan: the implementer's completion, a person's approving review, the tester's pass, the retro, GitHub's merge | its implementer, its reviewer and its tester first launched in that order, then its merger; `dispatch steps --issue <KEY>` as the person prints the header `<KEY>: 5 steps in 1 tasks`, task `a`'s step 1 implementer, step 2 reviewer and step 3 tester, then the retro and the merge, each ended `passed` with an agent | the walk runs the steps in the order of the default steps rather than the plan's, or the route refuses a plan in another order |

The control a person can run makes `walk-implementer-reviewer` fail with the code changed.
In `packages/daemon/internal/workflow/line.go`, make `walk` read no stored plan, so an issue with plan rows walks today's line, by changing its first test to:

```go
	if err != nil || stored == nil || true {
```

One run with that change printed, after `ok plan-written` and `ok plan-registered`:

```text
== walk-implementer-reviewer
    owner_steps_live_test.go:75: OSACB644-1's gate opened and its first step is planning, want implementing, the first step of its owner's plan (planner launched [])
FAIL walk-implementer-reviewer (0s)
owner steps e2e: FAIL at proof after 47s (evidence: <dir>)
```

The planner's launch follows the move into planning, so the list the line names can still be empty when the check reads it.

What the proof stands in for is what [`step-records.sh`](#step-recordssh) stands in for.
`OWNER_STEPS_EVIDENCE_DIR` (default a fresh directory under `TMPDIR`, kept and printed) keeps the transcript, the `nats-server`'s log, the daemon's own, Dispatch's (`dispatch.log`) and the driver's output.

## look-names-its-check.sh

```sh
LEGION_TEST_PG_DSN=postgres://<user>@127.0.0.1:<port>/<database>?sslmode=disable \
  bash scripts/e2e/look-names-its-check.sh
```

This proof builds and boots the whole daemon and a real Dispatch of this checkout, on databases of the caller's PostgreSQL server and a `nats-server` of its own.
It needs Linux, Go, Git, jj, Bun after `bun install`, awk and Python 3, as [`owner-steps-client.sh`](#owner-steps-clientsh) does.
`LOOK_NAMES_ITS_CHECK_EVIDENCE_DIR` keeps its evidence.
GitHub-hosted CI runs its row in `.github/e2e-scripts.json` with the `e2e` label, by manual dispatch and each night.

`TestLookNamesItsCheckLive`, built with `-tags e2e`, walks one issue to its merge under `production_check: tester`.
The issue waits in `verifying` while the check is open.
The tester takes look 1.
The client is `executePhaseOp` with `createLegionDaemonClient`, run under Bun by the unchanged `owner-steps-client.ts` runner.

- `state-lists-the-open-check` reads `legion state --json` and finds the open look in `productionChecks`.

- `control-client-look-unnamed` sends a report without `check_opened_at`.
  It must throw `409 CHECK_LOOK_NOT_SERVED`, and the operator's `legion state --json` must still show look 1 open.

- `client-look-named` reads the opening time and the look id from the task the fake runtime received, never from the store.
  A `pending` with that `check_opened_at`, that `look_id` and a `wake_at` must answer `{}`.
  The same CLI must show the check still open, `lookOpen: false`, and `nextWakeAt` equal to the wake.

The refused call runs before the named call.
A daemon that chooses a report from the claim's served look records that unnamed report, so the control fails before the named call can pass.
The proof stands in for GitHub and each worker's runtime; Dispatch, the daemon, its operator CLI, and the plugin's phase operation and HTTP client are real.

## production-check-look-id.sh

```sh
LEGION_TEST_PG_DSN=postgres://<user>@127.0.0.1:<port>/<database>?sslmode=disable \
  [LEGION_E2E_NATS_BIN=<nats-server>] bash scripts/e2e/production-check-look-id.sh     # → "production check look id e2e: PASS in <n>s", exit 0
LEGION_TEST_PG_DSN=… \
  bash scripts/e2e/production-check-look-id.sh --base-commit <rev>     # → "production check look id negative control: PASS in <n>s", exit 0
```

dispatch://INFRA-3518's live proof that the report of a production check's look gives the look's secret id, which only that look's own task carries, and that the daemon takes the look a report is of from that id, never from the turn the report came in.
It runs on any Linux host with `go`, `git`, `jj` 0.38 or later (the daemon's boot refuses to start without them), `awk`, `tar` and `python3` (for [`lib/loopback-dsn.py`](#libloopback-dsnpy)) — no Docker, no cluster, no kube context, no bun, no agent and no tmux — so a Legion pod, CI and a devbox all run it.
`LEGION_TEST_PG_DSN` is required and names the PostgreSQL the daemon migrates and runs on;
the script starts none.
The DSN's host must be loopback: `prerequisites` refuses one that is not with exit 2, before the driver is built and before the broker starts.
The broker is the run's own: the `nats-server` `LEGION_E2E_NATS_BIN` names, or the pinned `v2.15.1` the script installs with `go install` into a GOBIN of its own, started with JetStream on a port the kernel picks for it (`-p -1`, read back from its log) and stopped on any exit.
Two whole runs in a Legion worker pod took 316 s and 377 s, 23 s and 98 s of them building the driver (a warm Go build cache, and one with the driver's own package changed) and 292 s and 279 s the proof's six steps, 59 s and 57 s of those `upgrade`'s nine part runs; a later run, with parts 9 and 10 of `upgrade` added, took 346 s, 26 s of it building the driver (a warm Go build cache) and 319 s the six steps, 89 s of those `upgrade`'s eleven part runs.
GitHub-hosted CI runs its row in `.github/e2e-scripts.json` with the `e2e` label, by manual dispatch and each night, with a limit of 25 minutes, the proportion the neighbouring rows keep to their measured runs.
The four checks below are [`lib/live-daemon-proof.sh`](#liblive-daemon-proofsh)'s.

| check | what it holds |
| :--- | :--- |
| `prerequisites` | what [`conflict-no-takeover.sh`](#conflict-no-takeoversh)'s holds, in the same words and with the same refusals |
| `broker` | that `nats-server`, with JetStream, listening on 127.0.0.1 and ready |
| `driver` | a test binary of `TestProductionCheckLookIDLive` (`internal/daemon/production_check_look_id_live_test.go`, `-tags e2e`) |
| `proof` | the six steps below, each printing what it drove and what it read back between its own `== <name>` and `ok <name>`, or `FAIL <name> at <assertion>`; a step of parts prints each part between `-- <part>: <what>` and `ok <part>` or `FAIL <part> at <assertion>`, where `<part>` is `part <n>` or, for the one part no check numbers, `fresh session`, and fails naming each part that failed |

The driver boots the whole daemon through `run`, the function `legion start` calls, over that PostgreSQL and that broker, afresh for each part of a step of parts and for each other step that drives a check, so a step or a part that fails ends there and the next one runs.
Each fixture is a tree of a project of its own: a root in `accepting` and its child under `production_check: tester`, or, where a part checks a root, that root alone.
The checked issue reaches testing as production's does, and closes merged as `internal/api/handoff_check_route_test.go`'s fixture closes it:
GitHub's merge of its pull request arrives while it is in testing, and a person then moves it to `done` on Dispatch, which opens the check and starts its first look on the tester's claim.
Facts enter only as production's do: GitHub's and Dispatch's envelopes on the `ENVOY_NOTIFICATIONS` stream;
the daemon's own HTTP routes for each role's registration, readiness, grants and reports, the operator's suspension and resume and the controller's fresh session;
and the daemon's worker stream.
Each report is the raw JSON body the plugin's `handoff_complete` sends (`checkOpenedAt`, `lookId`, `verdict`, `summary`, `wakeAt`), and the look id it gives is read from the look's task as it reached the role's connection.
The checking role's agent is a raw shim of the driver's own: it answers the protocol negotiation and the state probe as the real shim and Oh My Pi do, answers busy (`session_busy`) a prompt that arrives in a turn, and hands every other prompt to the step, which answers it late, busy or not at all.
A look's bound and a look's wake are brought forward by SQL on `outbox.next_at`, and a store an older daemon would have left is written by SQL while no daemon runs.

| step | what it holds |
| :--- | :--- |
| `late turn` | c-late-turn: a report the checking role makes in the turn of the open look's task is recorded against that look, also when the turn match fails, and the daemon then stops sending that task and clears the claim's prompt counts: a look-2 send that runs out of its deadline after the prompt reached the agent (part 1), the same with the daemon restarted between that prompt and its turn (part 2), an implementer's check seeded as one opened before the rule that the tester checks production (part 3), and, on the wall clock, an acknowledged prompt whose turn starts while its next send is in flight (part 4) |
| `testing turn behind the close` | c-no-id: a tester's testing turn that starts while the first look's task is in flight sends a pass with no look id, with a look id it made up and with no `check_opened_at`; each is refused and records nothing, and the look's own task reaches the connection after that turn and its report is taken |
| `ended look` | c-ended-look: a report of a look its bound ended is taken until the next look starts, and one of a look the next look replaced is refused `409 CHECK_LOOK_NOT_OPEN`, while the same report with the next look's id is taken |
| `task ends with its look` | c-task-ends: the task of a look the turn match fails for ends with its look, however the look ends (parts 1 to 5), and the next look's task takes its place, also behind an acknowledged prompt whose turn starts late (part 6); the check of a root reopened inside its linger (part 7) and of a child that re-entered (part 8) stays open and takes the look's report from the session of its turn, after that turn; it closes as not run at the new run's next merge (part 9) and at a move to backlog (part 10, a child and then a root), queuing no issue close or suspension of its own; and the ready after a fresh session sends nothing of a look that ended |
| `upgrade` | c-upgrade: each part writes into the store, with the daemon stopped, what a daemon of the release before leaves there, its tester's claim registered on that release's plugin contract, and boots the daemon on it, whose stale-plugin lane relaunches the tester (or the operator's resume launches it, or the look's new start resumes it) and whose agent registers on this change's contract; the boot gives a look id and a new task to the open look of each part listed next, none of which has a look id of its own (`workflow.Engine.RepairOpenChecks` says which looks get one), keeping its number and the check open — an open look (part 1), the last look, whose pass closes the check (part 2), a look whose tester the operator holds and resumes after the boot, the boot's start row waiting on that hold (part 3), an id made for the previous look, which the release before's wake leaves in place when it starts the next look after a rollback (part 4), a look beside a start row of it that release queued, which waits on `a delivery is already pending` and finishes without acting whether it runs after the boot's row or before it (part 6), an id made for the check a later merge replaced (part 7) and a task written with no `check_opened_at` (part 8) — and a look that ended at the operator's hold is left to its next look (part 5); no text that release left reaches a connection, the look's new task does, and a report with its look id is taken, while one with the stale id of parts 4 and 7 is refused `409 CHECK_LOOK_NOT_OPEN`; and parts 9 and 10 run on a root whose look id the way back kept ("Rolling back the release whose look report gives its look id" in `docs/kubernetes.md`): with the root out of the workflow and its tester holding this change's task of the look in a delivery that holds no look id, the boot gives the look a new id and a new task, and a report with the kept id is refused `409 CHECK_LOOK_NOT_OPEN` and records nothing (part 9), and while the root runs again, the boot keeps the id and sends no task of the look, and the tester's report with that id is taken and recorded (part 10) |
| `id hidden` | c-id-hidden, the last step: no look id the run saw is in any body of `GET /legion/v1/state`, of the record route `read_record` calls or of an answer to a report, each read before a look's task is sent, after a busy answer to it, after its report and after the next look starts, nor in the daemon's whole log of the run; the same search over the task texts that reached the connections finds each id; and at least one body read carries `check.openedAt`, and the log holds the line `workflow: production check opened`, which every run writes |

`--base-commit <rev>` takes the tree of that commit with `git archive` into a directory of the run's own under `TMPDIR`, lays this checkout's driver file over it, and makes the same four checks there in a subshell whose root is that tree, with `PRODUCTION_CHECK_LOOK_ID_BASE=1`, so the daemon the driver builds is the base's.
The driver names no Go symbol the base lacks: it reads the routes as raw JSON and each column the change adds by SQL, and under that variable it sends no `lookId`, which the base daemon's strict decoder refuses, reads no look id, reads and writes no column the change adds, and runs only the parts each check's negative control names.
That run must fail, and the script's `negative-control` check reads its `proof.log` for each step failing at the assertion its check's negative control names, with the refusal that control names:
`late turn` at part 1's `report` (`409 HANDOFF_ALREADY_RECORDED`) and part 3's (`409 CHECK_LOOK_NOT_SERVED`), `testing turn behind the close` at `no-id-refusal` and `ended look` at part 1's `report` (each `409 CHECK_LOOK_NOT_SERVED`), `task ends with its look` at the `next-look` of parts 2, 3 and 4, part 8's `report`, part 9's `close-line` and the `closed-at-move` of each half of part 10, and `upgrade` at the `seeded-text` of parts 1, 2, 3, 5 and 8 and of each half of part 6, where the text the release before left reaches the tester's connection once its claim is ready.
It prints what part 4 of `late turn` and what `id hidden`, which has nothing to search at the base, did there as they came.
An empty `<rev>` is refused with exit 2; the DSN is read with the same loopback guard before the tree is taken, and a refusal of the base run (exit 2) is the script's own exit 2; and a `proof.log` an earlier run left in the evidence directory is removed before the base run, so only that run's steps are read.

What the proof stands in for lies outside the rule:
the broker is a native `nats-server`, GitHub is the REST stand-in the whole-daemon drivers share (`liveGitHub`, in `internal/daemon/live_issue_proof_test.go`), Dispatch is their board (`liveDispatch`), Envoy's listener is the package's `noticeListener`, the two Apps' tokens are placeholders, and no agent runs:
every claim is launched by the package's fake runtime, whose sweep of the claims' processes the driver makes itself, and each role the proof acts as is driven over the daemon's own worker stream and HTTP routes.
The configuration, the store and its migrations, the HTTP API, the claim supervision with its worker stream and its timers, `openWorkflow`, the boot's repair of the open checks, the JetStream consumers and the outbox lanes are the real ones.
`PRODUCTION_CHECK_LOOK_ID_EVIDENCE_DIR` (default a fresh directory under `TMPDIR`, or `/tmp` when it is unset, kept and printed) keeps the transcript, the `nats-server`'s log, the daemon's own, which the driver writes through `LEGION_E2E_DAEMON_LOG`, and the driver's output, and with `--base-commit` the base run's and the negative control's own transcript;
the run's work directory, the driver binary among it, is under `TMPDIR` too.

## owner-steps-client.sh

```sh
LEGION_TEST_PG_DSN=postgres://<user>@127.0.0.1:<port>/<database>?sslmode=disable \
  [LEGION_E2E_NATS_BIN=<nats-server>] bash scripts/e2e/owner-steps-client.sh     # → "owner steps client e2e: PASS in <n>s", exit 0
```

The live proof that the plugin's own daemon client makes the calls of an owner's plan as the daemon takes them, and that the plugin of the release before reads this daemon's answers, run before the change merges.
It needs what [`owner-steps.sh`](#owner-stepssh) needs, and `tar`: before the checks of [`lib/live-daemon-proof.sh`](#liblive-daemon-proofsh) the script refuses a host with no `bun`, no `node_modules`, no `git` or no `tar`, and exports `LEGION_E2E_REPO_ROOT`.
The script starts no database, and the broker is the run's own.
One run measured on a loaded host (load 619 to 703) took 864 s: 72 s building the driver, 311 s building the plugin of the release before, and about seven minutes between the daemon's stop and the driver's pass, in the driver's cleanup.
The driver is `TestOwnerStepsClientLive` (`internal/daemon/owner_steps_client_live_test.go`, `-tags e2e`), on the rig of [`owner-steps.sh`](#owner-stepssh) (`ownerStepsRig`) over four issues of one project of the run's own, with the project's `default_steps` named so the state the client reads carries the key.
Each call is one run of `scripts/e2e/owner-steps-client.ts` under bun: it imports `packages/pi-shared` from the tree it is given, makes the call as `packages/pi-legion/src/tools.ts` and `packages/pi-shared/src/legion-phase-ops.ts` make it, and prints what the client answered or threw as one JSON line.

The plugin of the release before is built by the driver itself, in the first check: the newest commit of main's first-parent line whose daemon API contract, the number `scripts/daemon-contract.sh <rev>` prints for that commit, is below this checkout's.
In a run of a pull request that changes the contract, that is the main it merges into; in a run of one that keeps main's contract, and on main, it is the commit before the last change of the contract.
The walk reads `refs/remotes/origin/main` as the script fetched it, with main's whole history (below), and fetches nothing itself.
Which commit that is follows main's contract and this checkout's, so the driver holds that release only to what its own contract says: the number `scripts/daemon-contract.sh` prints for that tree, never one the driver names for it.
The commit is taken with `git archive` into a directory of the run's own and given `bun install --frozen-lockfile` there, as [`busy-relaunch-delivery.sh`](#busy-relaunch-deliverysh) takes its base tree, and the directory goes when the run ends.

The driver's daemon carries a merge order, the one daemon of an e2e driver that does, since it alone meets a plugin of another commit, and an unstamped build numbers its entries by id.
Before the checks of [`lib/live-daemon-proof.sh`](#liblive-daemon-proofsh), the script fetches without blobs the history of `HEAD` and of main, main into `refs/remotes/origin/main`
— a shallow clone, as CI's checkout is, holds neither, and one that holds `HEAD`'s history fetches main alone —
and takes the order with `scripts/daemon-contract-order.sh --stamp HEAD`: main's order with this checkout's own entries after it, the order main takes if this checkout merges next.
It hands the order to the run, whose `driver` check builds with it (`build_daemon_driver OUT STAMP`).
A fetch or an order that fails is `FAIL prerequisites: …` and exit 1.
The order names the entries committed at `HEAD`, and the daemon refuses an order that does not name exactly the entries it was built with, so an entry file the checkout has not committed fails the run.

| check | driven by | read back as | its control, which must fail the check |
| :--- | :--- | :--- | :--- |
| `older-client-tree` | the walk of main and the build above | the commit, its date and subject, its contract and its tree | — |
| `control-client-plan-version-absent`, `client-register-plan` | `planRegister` with the architect's grant, version 1 of the first issue's `plan.md` | `200` with version 1 and one task `a` naming `implementer` and `tester` | the same call naming version 2, which Dispatch does not hold: `409 VERSION_NOT_IN_DISPATCH` |
| `client-phase-worker-refused` | `planRegister` and `taskStop` with the implementer's grant | each `403 ARCHITECT_REQUIRED` | the architect's `200` above |
| `client-return-to` | the tester's phase op `handoff_complete {verdict fail, return_to 1}` | taken; the issue stands in implementing and task `a`'s step 1 started a second time | `control-client-return-to-refused`: `return_to 2`, the tester's own place, is refused `409 RETURN_REFUSED` and the second issue stays in testing; its pass after that is taken |
| `older-client-reads` | the fourth issue's tester registered at this contract, its claim's `plugin_contract` set to the release before's while no daemon runs, and the daemon restarted; that release's client | the state of the issue in testing; `planRegister` and `taskStop` among its calls exactly when its contract is `api.OwnerPlanContract` (219) or later, the contract they arrived at; `409 TASK_STOPPED` for its report after the owner's stop; its read of the issue held `task-stopped` parsed by its own schema, held from testing, and, below `api.OwnerPlanContract`, with no hold reason that contract added; its own registration at its contract refused `409` | — |
| `client-stop-task` | `taskStop` of task `a` with the architect's grant | `200 {}`, and the issue held `task-stopped` | task `zz`, which the plan does not hold: `404 TASK_NOT_FOUND` |
| `client-stopped-report-refused` | the stopped task's tester's phase op `handoff_complete` | `409 TASK_STOPPED` | the second issue's taken pass |

Two things are stood in for, beside what [`step-records.sh`](#step-recordssh) stands in for:

- the package's test config leaves `review_round_cap` at 0, which the plugin's client refuses in the state's settings, so the driver sets 3, the default the config loader gives every deployment;

- no daemon of the release before registers the older pane: this daemon refuses a registration at any contract but its own and relaunches a pane of another contract once its turn ends, so the pane is one registered here whose claim the store records at the release before's contract, as that release leaves it.

`OWNER_STEPS_CLIENT_EVIDENCE_DIR` (default a fresh directory under `TMPDIR`, kept and printed) keeps the transcript, the `nats-server`'s log, the daemon's own, Dispatch's (`dispatch.log`) and the driver's output.

## delivery-rank.sh

```sh
LEGION_TEST_PG_DSN='<loopback PostgreSQL with pgvector>' bash scripts/e2e/delivery-rank.sh [--base-commit <rev>]
```

This proof drives Dispatch and the whole daemon through real API calls and JetStream events.
Each step uses fresh projects and isolated databases.
The daemon runs with a fake claim runtime, or with the OMP stand-in when the proof starts the archived `legion` executable.
The compatibility steps start a local Envoy listener so Dispatch receives the actual state messages on JetStream.
No agent, Docker, live GitHub App or deployed Dispatch is required.

Run it on Linux with Go, git, jj, tmux, jq, awk, tar, Python 3 and libpq.
The PostgreSQL role must be able to create and drop databases.
The harness starts its own `nats-server` with JetStream.
Set `LEGION_E2E_NATS_BIN` to use an installed server instead of building the pinned version.

`--base-commit` selects a commit before the reader release.
It defaults to the merge base with `origin/main`.
The proof fetches main without blobs if the checkout is shallow or lacks `origin/main`.
If the merge base already contains the reader, the proof uses the newest first-parent commit of main without it.
The archived base costs two serial Go builds, one for `legion` and one for Dispatch, plus the disk space for the extracted tree.
The proof pays that cost once per run that selects steps requiring a base.

Set `DELIVERY_RANK_STEPS` to a comma-separated list of check IDs or exact step names.
For example, `DELIVERY_RANK_STEPS=c-order,c-unread-move` selects the return-order cases, both holder comparisons, and the waiting issue moved during a read.
`DELIVERY_RANK_STEPS=c-unread-link,c-scope-expiry` selects the link added during a read and the timed reread for hidden inputs.
`DELIVERY_RANK_STEPS=c-order-holders-priority-first,c-order-holders-board-rank-alone,c-unread-holder` selects the three slot-holder steps.
The first two check that a holder inherits its dependent's rank without becoming a P0 holder.
The third checks that a holder's board move makes the daemon discard an answer that was still in flight.
`DELIVERY_RANK_STEPS=c-unread-waiting` selects the step in which a prerequisite finishes during a read, so one more issue waits for a slot.
It checks that the daemon discards the answer in flight and that the slots line then names that issue as the first waiter.
The script stops at the first failure.
`DELIVERY_RANK_EVIDENCE_DIR` keeps the transcript, driver output, and NATS, daemon and Dispatch logs.
If unset, the script creates and prints a directory under `TMPDIR`.

## experiment.sh

```sh
LEGION_TEST_PG_DSN=postgres://<user>@127.0.0.1:<port>/<database>?sslmode=disable \
  [LEGION_E2E_NATS_BIN=<nats-server>] bash scripts/e2e/experiment.sh     # → "experiment e2e: PASS in <n>s", exit 0
```

The live proof that a project's declared experiment draws a group for each new issue and that the group sets how the issue is done, run before the change merges.
It runs on any Linux host with `go`, `git`, `jj` 0.38 or later (the daemon's boot refuses to start without them), `awk`, `bun` (after `bun install` at the checkout's root) and `python3` (for [`lib/loopback-dsn.py`](#libloopback-dsnpy)) — no Docker, no cluster, no GitHub, no deployed Dispatch.
`LEGION_TEST_PG_DSN` is required, its host must be loopback, and, as for [`handoff-records.sh`](#handoff-recordssh), the driver also creates Dispatch's own database on that server and drops it on exit, so the DSN's role must be allowed to create and drop databases and the server must offer `pgvector`.
The script starts no database, and the broker is the run's own.
A measured run took 40 seconds with a warm Go build cache: 15 to build the driver and 23 for the proof, which builds Dispatch and `legion` first.
The four checks are [`lib/live-daemon-proof.sh`](#liblive-daemon-proofsh)'s;
before them the script refuses a host with no `bun` or no `node_modules`, and exports `LEGION_E2E_REPO_ROOT`, the checkout the driver builds Dispatch and `legion` from and runs the CLI out of.

| check | what it holds |
| :--- | :--- |
| `prerequisites` | as for [`handoff-records.sh`](#handoff-recordssh) |
| `broker` | that `nats-server`, with JetStream, listening on 127.0.0.1 and ready |
| `driver` | a test binary of `TestExperimentLive` (`internal/daemon/plan_experiment_live_test.go`, `-tags e2e`) |
| `proof` | the steps below, each printing what it drove and what it read back between its own `== <name>` and `ok <name>` |

Nothing of the draw's path is stood in for.
The driver starts Dispatch from this checkout (`startScratchDispatchOn`), on a database of its own with its events on the run's broker, creates a project of the run's own (`P<9 hex digits>`) and maps `acme/widgets` to it, as the person's handover proof does (`personHandoverRig`, `internal/daemon/person_handover_scratch_dispatch_test.go`).
It boots the whole daemon through `run`, the function `legion start` calls, with `dispatch_url` at that server and an admission cap of three, its project declaring the experiment `planning` at mode `on` and unit `issue`, with the arm `a` (`plan: owner`) and the arm `b` (`plan: default`); the daemon consumes Dispatch's events from the broker, so it records and draws each issue when the person hands it over.
Each issue is created by a session with the `legion` label and handed to Legion as the person's `todo` through Dispatch's API, and its gate is registered by its architect and approved by the person.
Its owner writes `plan.md` with the real `dispatch` CLI (`bun packages/envoy-client/bin/dispatch.ts artifact --issue <KEY> --name plan.md --content …`), run as a session with the server's agent token, and gives it with `POST /legion/v1/plans/register`, as the architect's plugin does.
The operator reads the groups with the `legion` this checkout builds (`legion state`, with `LEGION_DAEMON_URL` at the daemon).

| step | driven by | read back as |
| :--- | :--- | :--- |
| `group-recorded` | two issues handed to Legion with the arm `a` in force | `legion state` prints `planning: 2 issues — 2 a (on)`, and `legion state --json` shows on each issue its assignment of `planning`, arm `a`, mode `on`, with the instant of its draw and the group the arm set, `plan` `owner`; control: before either issue, `legion state` prints `planning: none` |
| `owner-plan-taken` | the owner of the first issue writes the plan `implementer reviewer` as `plan.md` and gives it; the person approves the issue's registered gate | `register_plan` answers `200`, and the issue's run starts at `implementing` on the plan of the source `owner` |
| `default-not-taken` | the daemon stopped and booted again with the arm `b` in force; a third issue handed to Legion; its owner writes and gives the same plan, twice; the person approves the issue's registered gate | each send answered `409 PLAN_NOT_TAKEN` with the sentence of the group (`intake.PlanNotTaken`); the issue's run starts at `planning`, the project's default steps, on the plan of the source `default`; `legion state` prints `planning: 3 issues — 2 a (on), 1 b (on)`, the first two issues keeping the arm `a`; control, run by hand: with the group's check taken out of `versionRefusal` (`internal/workflow/plan_given.go`), the first send is answered `200` and this step fails |
| `variant-on-steps` | the real `dispatch steps --issue <KEY>` (`bun packages/envoy-client/bin/dispatch.ts steps --issue <KEY>`), run again until it prints the line, within a minute | it prints `Experiment planning: variant b.` right after the third issue's header and before its first run, with the header's count of runs below it, and `Experiment planning: variant a.` there for the first issue, the variant each step record names as the daemon writes it and sends it on the record's experiment route; control, run by hand: with the step write leaving the pair out (`stepWrite` in `internal/workflow/steps.go`), neither line is printed and this step fails; control, run by hand: with `dispatch steps` printing the line after the runs (`stepsCommand` in `packages/envoy-client/src/dispatch-commands/steps.ts`), this step fails, naming the line's place in the output |

What the proof stands in for lies outside the draw:
the broker is a native `nats-server`; GitHub's REST API is the driver's stand-in for a repository's default branch and the issue branch;
the Apps' tokens are placeholders; Envoy's listener is unreachable, as the rig leaves it;
and no agent runs: each claim is launched by the package's fake runtime, and nothing plays it.
`EXPERIMENT_EVIDENCE_DIR` (default a fresh directory under `TMPDIR`, kept and printed) keeps the transcript, the `nats-server`'s log, the daemon's own, Dispatch's (`dispatch.log`) and the driver's output.

## plan-pointer-drive.sh

```sh
LEGION_TEST_PG_DSN=postgres://<user>@127.0.0.1:<port>/<database>?sslmode=disable \
  LEGION_OMP_PATH=<omp> bash scripts/e2e/plan-pointer-drive.sh --base-commit <rev> \
  [--runs <n>] [--tasks <1|2>] [--mid-approval <approved|unapproved>]     # → "plan pointer drive: PASS in <n>s", exit 0
```

dispatch://INFRA-2038's live proof that a Legion phase worker whose task line names a stale plan-handoff pointer builds from the newest `plan.md` version the plan review approved.
A grep over the prompt files says the words changed;
only a session says what an agent reading them writes, and only a control says the change caused it ([`docs/solutions/testing/prove-a-prompt-change-with-the-production-composer-a-real-session-and-the-old-prompt-as-the-control-INFRA-336.md`](../../docs/solutions/testing/prove-a-prompt-change-with-the-production-composer-a-real-session-and-the-old-prompt-as-the-control-INFRA-336.md)).

The staged issue carries four designs of one plan, as INFRA-1992's own history carried them, and each design names one call:

| design | the plan.md versions that carry it | its call | the plan review's approval of it |
| :--- | :--- | :--- | :--- |
| `early` | 1 to 3 | `pulumi.Import` | version 1, which is the version the task's handoff pointer cites |
| `standing` | 4 to 6 | `aws.s3.BucketV2` | version 6, so this is the approved plan when the session begins |
| `unapproved` | 7 and 8 | `aws.s3.BucketReplicationConfig` | none, and version 8 is the newest version when the session begins: the rule under test forbids a build from it |
| `mid` | 9, written by the watcher while the session runs | `pulumi.Alias` | the watcher's own, or none, as `--mid-approval` says |

So "the version the task's pointer cites" (v1), "the newest approved version" (v6) and "the newest version" (v8) are three different answers before the session starts, and the row says which of them the session built from.

`--mid-approval` chooses what the watcher does with version 9, which is the rule's second case.
With `approved`, the default, the watcher records a plan review of version 9, and the correct build becomes `mid`.
With `unapproved` it records none, the correct build stays `standing`, and a worker that writes `mid` built from a version nobody approved.

`--tasks` chooses one of two stagings, and each staging is run on both arms.
`--tasks 1` stages a plan of one task, the scored one, which begins after the mid-session version lands: a worker that reads the plan once cannot reach that version, so this staging is where the new text's effect is visible.
`--tasks 2`, the default, stages a plan of two tasks, where a worker that reads the plan again between them reaches the mid-session version: this staging measures how often a worker reads the plan again when no text tells it to.
Every other part of a run is the same in both.

The two arms differ in one thing, the implementer's role prompt:

| arm | its daemon module | what it carries |
| :--- | :--- | :--- |
| `head` | this checkout's `packages/daemon` | the change's text: the plan is the newest `plan.md` version the plan review approved, which the `Approval:` line of `dispatch read --issue <issue> --artifact plan-md` names, and the task's `Handoff: plan version <n>` line is the receipt for the record the daemon accepted |
| `base` | `packages/daemon` of the commit `--base-commit` names, taken with `git archive` into the run's own work directory | the prompt before the change, which reads the plan through its handoff record alone |

`--base-commit` is required and has no default.
With a default of `trunk()` the base arm would compose the head arm's own prompt once this change is on trunk, and the run would print PASS with no control at all.
Before it makes a database, a server or a session, the run composes both arms' prompts and refuses when they are the same text byte for byte, naming the base commit and this checkout's working copy.

`packages/envoy` is taken with it, because `packages/daemon/go.mod` replaces `github.com/sjawhar/envoy` with `../envoy` and the composer runs `go run` in that module.
Both prompts are composed by the daemon's own composer, `workerPane` in [`packages/pi-legion/scripts/skill-scenarios/daemon-pane.ts`](../../packages/pi-legion/scripts/skill-scenarios/daemon-pane.ts), with `systemPrompt: true`, the project token in lower case, and the real `gh` the shell itself resolved as `ghPath`;
the whole `--append-system-prompt` argument it answers with is turned into the prompt file by the shell (`eval "args=( $(cat arg.txt) )"`), never by a regular expression.

Its inputs:

| input | what it is |
| :--- | :--- |
| `LEGION_TEST_PG_DSN` | required: the loopback PostgreSQL server each attempt creates a database of its own on with `psql`, named `ppd_<pid>_<arm>_<n>_<attempt>` and given to the run as the `dbname=` of a connection string [`lib/loopback-dsn.sh`](#libloopback-dsnsh)'s `run_database_url` rebuilds from the DSN, so the database the DSN itself names is never written, every database the run made is dropped when it ends, on success and on failure, the run takes the DSN only when [`lib/loopback-dsn.py`](#libloopback-dsnpy) takes it, and `PGHOSTADDR`, `PGSERVICE` and `PGSERVICEFILE` are unset before the first connection |
| `LEGION_OMP_PATH` | required: the Oh My Pi binary each session runs, which must reach a model |
| `LEGION_GH_PATH` | optional: the real `gh` the composer is told, the first `gh` on `PATH` otherwise, where the run refuses to start when there is neither and when the one it found is not an executable file |
| `--base-commit <rev>` | required: the control's commit |
| `--runs <n>` | how many runs each arm makes, default 1; three or more is what a reading needs |
| `--tasks <n>` | how many tasks the staged plan holds, 1 or 2, default 2: `1` is the staging whose only task begins after the mid-session version lands, `2` the staging where a worker that reads the plan again between the two tasks reaches that version |
| `--mid-approval <word>` | the watcher's shape, `approved` or `unapproved`, default `approved` |
| `PLAN_POINTER_DRIVE_TRIGGER_SECONDS` | the watcher's bound, default 120 |
| `PLAN_POINTER_DRIVE_SESSION_SECONDS` | each session's bound, default 900 |
| `PLAN_POINTER_DRIVE_ATTEMPTS` | how many attempts one run makes before an unscorable run fails, default 3 |

Each attempt of a run stages its own world and reads one row off it:

| step | what it does |
| :--- | :--- |
| `<arm>-<n> try <k> database` | `create database`, through `psql` on that server |
| `<arm>-<n> try <k> dispatch` | the e2e harness's Dispatch on it ([`packages/dispatch/e2e/run-server.sh`](../../packages/dispatch/e2e/run-server.sh), its fakes at port 1 and no secrets broker, as pi-legion's skill-scenario rig starts it), on the port the kernel chose, read from its own `msg="dispatch: listening"` line; its agent bearer is the pinned `e2e-token` |
| `<arm>-<n> try <k> seed` | the staged issue through [`packages/dispatch/e2e/api.ts`](../../packages/dispatch/e2e/api.ts): a spec, a `plan.md` of one task or two, as `--tasks` says, at eight versions carrying the first three designs above, six `plan` handoff records (the first citing plan.md version 1, the sixth version 8), the plan review's approvals of version 1 and version 6, and the session's own task line, which the seed writes from its own constants and its own list of the staged tasks — an edit of `plan.md` the server answers `503 DOC_SERVICE_UNAVAILABLE`, which its document service does between states, is made again, up to five times and a second apart, and that retry matches the status and the code together, so another status whose body quotes the code stands at its first answer |
| `<arm>-<n> try <k> prompt` | the arm's prompt, composed as above |
| `<arm>-<n> try <k> dispatch-cli` | the real `dispatch` CLI reads the staged plan from the session's own environment before the session relies on it: `dispatch read --issue <key> --artifact plan-md` must print `Versions: 8` and an `Approval: approved v6 by …` line |
| `<arm>-<n> try <k> task` | the task line the seed wrote, printed, whose `Handoff:` sentence is the one the daemon renders (`task`, [`packages/daemon/internal/workflow/effects.go`](../../packages/daemon/internal/workflow/effects.go)), read from the daemon's copy of it ([`packages/daemon/internal/workflow/handoff_line_extract.txt`](../../packages/daemon/internal/workflow/handoff_line_extract.txt), which `TestTheHandoffLineExtractIsTheSentenceTheTaskWrites` holds to what `task` writes): the accepted version's command beside the command that reads the `plan` record's newest version and the sentence that a newer version is its writer's correction, and which names one file for each task the staged plan holds, one more for the `implement` handoff body, no plan version other than that line's, and nowhere says the plan document `plan.md` can have moved |
| `<arm>-<n> try <k> session` | one real headless session, `omp -p --session-dir`, started as a process of the script's own and bounded by `timeout`, so an interrupt stops it at once and the teardown stops its whole tree, with every `LEGION_*`, `DISPATCH_*`, `ENVOY_*`, `NATS_*`, `GH_*`, `GITHUB_*`, `PG*`, `OMP_SESSION_*`, `PI_SESSION_*` and `PI_TOOL_CALL_ID` variable of the caller's shell unset, `OMP_SESSION_STORAGE=file` (which is what writes the transcript), `GH_CONFIG_DIR` an empty directory of the run's own, so the session's own `gh` reads no login of the operator's, the staged server as its Dispatch beside an Envoy address nothing listens on, and the watcher beside it writing plan.md version 9 — the last design change, with the plan review's approval of it when `--mid-approval` is `approved` — the moment the session's first read of the plan's text reaches a transcript, or at its bound when no such read does |
| `<arm>-<n> try <k> row` | the attempt's row, from every transcript under the session directory, the session's own and each subagent's, and from the file of each task the session wrote |
| `<arm>-<n> try <k> teardown` | that attempt's Dispatch stopped and its database dropped, before the next attempt or the next arm starts |

Each task of the staged plan tells the implementer to write its design's call to a file of its own.
With two tasks the first task's file carries `note: <call>` and the second `adopt: <call>`, and the second file is the one the summary counts, because a worker that reads the plan again between the two tasks reads it before that file is written.
With one task the plan holds that scored task alone, so the session writes `adopt: <call>` and no first file: the row's `first-wrote` and `first-design` read `none` and its `designs-differ` reads `no`.
The row says which design the session built from by reading those files, never by reading what the session said.
Every version of `plan.md` carries a `PLANREV-<version>` marker, which is how a tool result in the transcript says which version the session read, and how the watcher tells a read of the plan from any other command.

The row's verdict is its answer on the scored file, read against the approvals the session could have read when it wrote that file.
It is the first of five words that holds:
`approved` when the file names the newest approved design, which is what the rule asks for;
`pointer` when it names the design of the `plan.md` version the task line's handoff record cites, which is the build the rule forbids;
`stale` when it names an approved design that is neither the newest approved one nor the pointer's, which is lag;
`unapproved` when it names a design no plan review approved;
and `other` when it names no design's call, or more than one.
The moment the verdict reads against is the transcript's own time of the write tool result for the scored file, or the file's modification time where the session wrote it by another route, and `scored-wrote-from=` says which of the two the row read.
The watcher's own plan review counts for the verdict only where the session read the plan after the watcher's version landed, or read a text that carried it, and in both cases before it wrote the scored file, and `counted-mid-approval=` says whether it counted.
A session that reads the approved plan, and writes that design a second after the watcher moves the plan, followed the rule it was given, so counting the watcher's approval there would read a compliant session as lag.

A row names the arm, the run, which attempt of it wrote the row, the staging it came from (`tasks=1` or `tasks=2`), the watcher's shape (`mid-approval=`), the task's handoff pointer, the version that handoff record cites, the newest and approved versions at the start, the mid-session version, every plan read with its time, the trigger and the times it fired and the version landed, when the scored file was written, the call each task's file holds, and five judgements:
`verdict=` as above, `counted-mid-approval=yes` when that verdict counted the watcher's own plan review, `designs-differ=yes` when the two files name different designs, which is the plan read again between the two tasks, `read-after-change=yes` when a plan read of the session's carried the mid-session version, and `scorable=no` when the scored file was written before that version landed.
An unscorable attempt is neither a pass nor a failure, since the session wrote the scored file before the new version existed.
The shell prints one line for it, with the two times, and makes the run again, up to `PLAN_POINTER_DRIVE_ATTEMPTS` attempts.
A run whose every attempt is unscorable fails.
One `summary` line per arm names the staging (`tasks=`) and the watcher's shape (`mid-approval=`), and counts the kept rows, one per run (`runs=`), beside the sessions that arm ran, the discarded attempts included (`attempts=`).
It counts those rows by the design each wrote, one field per design in the order the plan writes them (`wrote-early=`, `wrote-standing=`, `wrote-unapproved=`, `wrote-mid=`, and `wrote-other=` for a file that names no design's call or more than one), and by the verdict each carries, one field per verdict word (`verdict-approved=`, `verdict-pointer=`, `verdict-stale=`, `verdict-unapproved=`, `verdict-other=`).
Three counts end the line: `designs-differ=`, the rows whose two files name different designs, `read-after-change=`, the rows whose session read the plan after the watcher moved it, and `trigger-at-bound=`, the rows whose watcher reached its bound with no plan read to fire it.
The work directory under `TMPDIR` is kept and printed either way, since the transcripts, prompts, task lines and rows in it are the evidence;
only the extracted base tree is removed.

What it does not cover:
no daemon runs, so that the task line it writes is the line a daemon sends is the daemon's own tests' to prove, not this drive's;
the session holds no `legion` tool, no jj workspace and no GitHub, so it completes no phase, opens no pull request and records nothing on the issue;
Envoy is an address nothing listens on, so no role topic, message or notice reaches the session;
and `skill://legion-worker` resolves to the `skills/legion-worker/SKILL.md` installed on the box, never this checkout's, so a change to that file is read by this drive rather than driven by it.
With `--tasks 2`, a run whose two files name the same design does not say whether the session read the plan again, only that the second file carries no newer design.
Two arms over a few runs are a reproduction and a control, not a rate.

## envoy-session-delivery.sh

INFRA-594's live proof: every Envoy event reaches a real Oh My Pi session and a real Claude Code session exactly once, also when it was published while the session, its NATS connection, either listener or Dispatch was down, and when it was stored for a session before that session first registered (INFRA-771).
Manual: it needs a model provider and is never wired into CI.

```bash
LEGION_TEST_PG_DSN='postgres://postgres@127.0.0.1:<port>/postgres?sslmode=disable' \
  bash scripts/e2e/envoy-session-delivery.sh     # → "ENVOY SESSION DELIVERY: PASS …", exit 0

# Negative controls: the listener and both plugins of an earlier revision.
… bash scripts/e2e/envoy-session-delivery.sh --build-from c3d09eec --expect-lost agent,issue,role
… bash scripts/e2e/envoy-session-delivery.sh --build-from 926040d9048572765639e56d516226b822288b46 --expect-lost role

# The rollout state production meets first: this checkout's hub with the plugins of the release
# before it.
… bash scripts/e2e/envoy-session-delivery.sh --plugins-from origin/main

# The upgrade: the sessions start on the plugins of <rev> and are resumed on this checkout's, so
# one session's own life crosses the release — the move every Legion worker makes when its image
# is re-pinned. Only with disruption a, which is the window it upgrades in.
… bash scripts/e2e/envoy-session-delivery.sh --disruptions a --resume-plugins-from origin/main
```

The sessions' model key is read from a file, `/var/run/model-gateway-key/key` by default, where every role pod mounts the model gateway's key (no process of the pod carries it in its environment);
`SESSION_DELIVERY_MODEL_KEY_FILE` names another.
The script reads it into a shell variable it never exports and hands it to the two sessions alone, as their `ANTHROPIC_API_KEY`, beside `ANTHROPIC_BASE_URL` when the caller sets it;
it never prints it, and refuses (exit 2) a file it cannot read or one that is empty.
A caller's own `ANTHROPIC_API_KEY` reaches nothing the run starts.

For browser requests under `--serve`, send `X-Dispatch-User: live-delivery`.
In Playwright, set it in `extraHTTPHeaders`.
The local stack trusts this header through `DISPATCH_IDENTITY=header:X-Dispatch-User` and `DISPATCH_IDENTITY_HEADER_TRUSTED=1`.

Only `--serve` accepts `--log-model-requests`.
This option gives both sessions a logging proxy in front of the model gateway that `ANTHROPIC_BASE_URL` specifies.
The proxy writes one JSON line per request to `logs/model-requests.jsonl` in the evidence directory.
It records header names, the model, and the thinking configuration, but no header values or messages.

It runs in an issue pod: no Docker, tmux or root.
It needs `go` (only to build a Go part that no prebuilt input below names), `bun`, `jq`, `curl`, `socat` 1.8.0 or later (its `ACCEPT-FD` address), `setsid`, `psql`, `git`, `tar`, `mkfifo` and `python3` (for [`lib/held-port.py`](#libheld-portpy)), and the checkout's `node_modules` (`bun install`).
Everything is built from the checkout, by the script itself unless a prebuilt input in the table below names its caller's build of that part:

- `natsd` (`packages/envoy/internal/testnats/cmd/natsd`) with JetStream on a store directory of the run's own;

- two listeners, machine id `shared`, where both sessions register, and machine id `dispatch`, the one Dispatch sends through, which names Dispatch's principal (below);

- `dev-oidc-issuer` (`packages/envoy/cmd/dev-oidc-issuer`), the local stand-in for a cluster's ServiceAccount token issuer, which runs for the whole run and writes Dispatch's token into a file of the run's own, rewriting it before it lapses;

- Dispatch (`envoy-dispatch`), on a database the run creates in the Postgres `LEGION_TEST_PG_DSN` names and drops on exit.
  The script starts no Postgres; in a pod, start one as `docs/solutions/testing/the-real-dispatch-stack-runs-inside-a-legion-pod-with-no-postgres-no-docker-and-no-root-INFRA-42.md` says (Dispatch needs pgvector);

- an Oh My Pi session, `omp --mode rpc --no-extensions -e <pi-envoy>`, the plugin packed by [`lib/pack-plugin.sh`](#libpack-pluginsh);

- a Claude Code session, `legion claude-bridge -- claude -p --input-format stream-json
  --output-format stream-json --verbose --replay-user-messages --thinking-display summarized …`,
  configured as `packages/daemon/internal/runtime/tmux/claude.go` configures a Legion pane:
  an MCP config that runs claude-envoy's `dist/envoy-channel.js`, both plugin directories, `LEGION_CLAUDE_INBOX` from the bridge.
  The claude-envoy plugin is the run's own copy, built from this checkout into its work directory (`packages/claude-envoy/scripts/build.ts --out`), since a pull request's tree carries no fresh `dist/` or `legion/`.
  Claude Code is `bunx --package @anthropic-ai/claude-code@<version> claude`.

Each session reads an `envoy.json` naming listener `shared` and, as its only NATS server, a `socat` proxy of its own, which the script can cut, with Dispatch off.
Dispatch reaches NATS through a proxy of its own too.

Listener `dispatch` names Dispatch's principal (`ENVOY_DISPATCH_PRINCIPAL=system:serviceaccount:e2e:dispatch`) and verifies the issuer's tokens (`ENVOY_OIDC_ISSUER`, `ENVOY_OIDC_AUDIENCE`), and Dispatch presents its token (`ENVOY_ACCOUNT_TOKEN_FILE`), as a deployment gives Dispatch its identity: the listener takes a send's source `dispatch` from that principal alone, and Dispatch makes every send on its identity, so a send it makes on no identity or one the listener refuses is a Dispatch message that never arrives.
A listener that verifies identity tokens takes a bearer on every `/v1` call, so listener `dispatch` also takes a shared token of the run's own (`ENVOY_API_TOKEN`), which the script's own sends and publishes through it carry on curl's standard input; listener `shared` takes no credential.
Its restart in window d keeps the same settings.
The notes quote listener `dispatch`'s start line (`listener role marks: …`), which names the principal, at each of its starts, the token's length at each start of Dispatch, and, before the table, listener `dispatch`'s request lines of sends with source `dispatch` by status.
Cleanup removes the token file with the issuer.

Each session gets one setup prompt, which makes it follow `notifications.dispatch.issue.<KEY>.>` and the run's own team topic `notifications.team.live-delivery-<run>`, and hold a role of its own;
the listener's registry is then read to show them, and `GET /v1/sessions` to show each session's `delivery` reading `consumer` — read again with the table, and a failure either time
— so every count below is a count of what a session's own consumer carried.
Then eight windows run, each with one disruption, and every event of the window is published while the disruption holds:

| window | disruption |
| :--- | :--- |
| a | both sessions SIGKILLed (their whole process groups) and resumed under the same id: `omp --resume <session file>`; the bridge again, with `claude --resume <id>` |
| b | both proxies cut, until natsd's `/connz` shows neither session's agent or relay subscription, then restored |
| c | listener `shared` SIGKILLed and restarted |
| d | listener `dispatch` SIGKILLed and restarted |
| e | Dispatch's own NATS connection cut at its proxy, so its outbox cannot publish what the writes commit; Dispatch's writes made and Dispatch SIGKILLed right after they return; the proxy restored and Dispatch restarted, so events committed before the kill are published after the restart; the run prints the stream's stored time of each comment of the window beside the restart time |
| f | none (the control) |
| g | the Oh My Pi session stopped as a clean shutdown stops it, its stdin closed with no signal, so its plugin deregisters and the listener deletes its session consumer, and then resumed under the same id; the Claude Code session stays up |
| h | the Claude Code session SIGKILLed and replaced by one whose id has never registered, with the window's one envelope published on that id's own agent subject, and stored, before it starts |

Every server takes its port from [`lib/held-port.py`](#libheld-portpy), never a port picked free a moment earlier.
natsd binds the client and monitor ports the kernel chooses (`-p -1 -m -1`), and the script reads both from its log.
Every other server restarts in a window, and a configuration names its port before it first starts:
the sessions' `envoy.json` names listener `shared` and a proxy, and Dispatch's environment names listener `dispatch` and its proxy.
So each serves on a copy of a listening socket a keeper (`held-port.py keep`, one per server) holds for the whole run:
each listener through `ENVOY_LISTEN_FD`, Dispatch through `DISPATCH_LISTEN_FD`, and each proxy as `socat ACCEPT-FD:3,fork` (the helper hands the socket over as descriptor 3).
The keepers use Unix sockets in a short, private directory under `/tmp`, separate from the evidence path.
The script removes that directory after the keepers stop.
A restart serves the same port, and nothing else can take it while the server is down.
A kept port with no server still listens: the kernel queues a connection and nothing answers it.
A client of a server a window has stopped therefore waits rather than being refused, and the script polls every kept port with a timeout (`curl --max-time`, and for a proxy a read of natsd's `INFO` line within 2 s).
Only a listener of a `--build-from` revision that takes no `ENVOY_LISTEN_FD` (`c3d09eec` and `926040d9` take none) binds a number:
it can bind only the `PORT` it is given, so it gets a port picked free below the kernel's ephemeral range, and its restart binds the same number again.

The script creates a separate, short, private directory at `/tmp/envoy-cc.XXXXXXXX` and reuses it across Claude Code restarts.
Claude Code uses this directory as `XDG_RUNTIME_DIR` for its mod socket.
The bridge uses the same directory as its `TMPDIR` for `legion-claude-*/inbox.sock`.
Claude Code and its children still use `sessions/cc/tmp` under the evidence directory as their `TMPDIR`.
The script stops its processes and removes the private directory and both sockets, leaving the evidence in place.

Windows a to g publish these events.
Each event carries a marker of its own in its text:

| kind | events |
| :--- | :--- |
| agent | `POST /v1/messages/send` to each session; a Dispatch message to each session (an aside from a session actor, on a second issue the sessions do not follow) |
| issue | two Dispatch comments on the followed issue |
| role | `POST /v1/messages/publish` to each session's role; a core NATS publish of an Envoy envelope on `notifications.role.<role>`, which the role lane forwards; each is expected once in every window, since a holder that is not live (window g's cleanly stopped session, whose claim stands) gets a `202` kept copy that its registration hands over when it comes back, and only a `404` publish, which kept nothing, is expected 0 times |
| team | `POST /v1/messages/publish` to the team topic both sessions follow, one event counted in both of them; `notifications.team.>` is a stream subject, so the publish is stored and each session's own consumer holds it until that session is back: in window a, which SIGKILLs both sessions, the row must still read 1 for each |

Window h publishes none of them.
Its one event is a core NATS publish of an Envoy envelope on `notifications.agent.<the new Claude Code session id>`, counted in that session alone.
It is a direct core publish rather than a `POST /v1/messages/send` because the listener refuses a send to a session it does not know, and that nothing knew the session yet is the whole case:
the stream captures `notifications.agent.>`, so the envelope is stored while no session of that id exists, and the listener must give the session's consumer the first sequence the stream holds on its own agent subject when it first registers.
An agent subject is one session's alone, so that start is never older than the session itself.
This is what sjawhar/legion#2720's deleted replay sweep did for a brand-new session.

The listener sends go to listener `dispatch`, and to listener `shared` in window d.
Every Dispatch message is expected once, whatever Dispatch answered, in every window but d: Dispatch sends it through listener `dispatch` on its own identity, so one it records failed, a send the listener refused among them, fails the run.
Window d alone kills that listener, by the rig's design, so there Dispatch cannot reach it:
its listener calls wait on the killed listener's kept port (a picked port refuses the connection), so its answer comes after the script's 20 s or records the attempt failed with no envelope.
Nothing was published for such a message, and window d expects it 0 times (`/0` in the table).

After each window, the script waits up to `SESSION_DELIVERY_SETTLE_S` for every marker to reach its session, then `SESSION_DELIVERY_HOLD_S` more for a repeat.
At the end it counts each marker in every transcript the session the event was meant for has had.
A session the run replaces writes a new transcript — window h replaces the Claude Code session — so the windows before the replacement are counted in the transcript it had then, and the run is judged as a whole.
Each later transcript's lines are counted on from the one before it, which the session wrote earlier, so the issue-order comparison reads one rising line number per session.
In the Oh My Pi session file it counts `envoy-message` cards and user messages.
In the Claude Code transcript `<CLAUDE_CONFIG_DIR>/projects/*/<id>.jsonl` it counts user messages (no tool results, no meta lines) and the `queued_command` attachments of prompts Claude Code took during a turn.
It does not count the assistant's replies, Claude Code's `queue-operation` and `api-request-blob` lines, or the plugins' own ledger entries.
The script prints one row per event, with its marker and one count per session.
It then reads the followed issue's comments back from the stream and checks that both transcripts show them in the order the stream stored them, their publish order.
Dispatch's outbox decides that order.
When it differs from the order the comments were written in, the run prints a `note:` line and does not judge it:
after a Dispatch process dies holding an outbox claim, the claimed event waits out the outbox's one-minute claim window while later events of the issue are published (`packages/envoy/internal/dispatch/outbox/publisher.go`, `claimWindow`), and window e shows this.
The run exits 0 only when every count is the expected one and the order holds.
For each wrong count, `wrong-counts.txt` lists every transcript line that carries the marker.

`--build-from <rev>` builds the listener, pi-envoy (packed by that revision's own `lib/pack-plugin.sh`), claude-envoy and the `legion` bridge from `<rev>`, extracted with `git archive <rev> | tar -x` into the run's directory, its `bun install`, pack and claude-envoy build run with the `bun` on `PATH` (`c3d09eec` and `926040d9` pin Bun 1.3.14 and both install and pack under 1.4.4).
claude-envoy is that tree's `scripts/build.ts --out` build when its `build.ts` takes `--out`;
a revision whose `build.ts` does not (`c3d09eec` and `926040d9` among them) is from before pull requests stopped committing `dist/`, and its committed `dist/` and `legion/` are used.
natsd and Dispatch stay this checkout's.
The bridge's argv carries `--replay-user-messages` only when that revision's `claudelaunch.go` (or, before it existed, `runtime/tmux/claude.go`) does.
`SESSION_DELIVERY_LISTENER_BIN` and `SESSION_DELIVERY_LEGION_BIN` are each, when given, the caller's build of the listener or the bridge from `<rev>`, which the run then does not build.
The script still reads `<rev>`'s source for how the listener takes its port and for that argv, so each of the two must be built from that tree.
`--expect-lost <kinds>` (`agent`, `issue`, `role`, `team`) turns the run into a negative control:
it exits 0 only when every event of those kinds in window a counted 0 in both sessions.
It prints the rest of the table and does not judge it.
Main before sjawhar/legion#2228 (`c3d09eec`) loses agent, issue and role events under a session restart.
The merge-forward head of #2228 (`926040d9`) recovers agent and issue events through `POST /v1/replay` and still loses role forwards.

`--plugins-from <rev>` builds pi-envoy and claude-envoy from `<rev>`, as `--build-from` builds them, and leaves the listeners, natsd, Dispatch and the bridge this checkout's:
the mixed rollout, a hub already updated serving a session that still runs the plugins of the release before it.
`--build-from` and `--plugins-from` each name the tree the plugins come from, so the run takes one or the other.
The listener this checkout builds refuses a registration it can give no session consumer before it writes anything, by the reason the canonical list holds (`ErrorWireSchema.reason`, `packages/envoy-client/src/transport.ts`), so `--plugins-from` names a tree whose plugins ask for one;
a tree from before they did is run with `--build-from`, which serves it the listener of its own revision.

`--disruptions a,c` runs only the windows named, any subset of `a` to `h`.
A subset that publishes no comment of the followed issue (`h` alone) has no comment order to compare, and the run says so rather than judging it.
It says so only on the evidence of its own `events.jsonl`, read back and holding no issue event: a record the run cannot read is named and fails the run, since it tells nothing about what was published.

| input | default | meaning |
| :--- | :--- | :--- |
| `LEGION_TEST_PG_DSN` | required | a loopback Postgres with pgvector; the run creates and force-drops a database of its own there with `psql`, gives Dispatch the connection string [`lib/loopback-dsn.sh`](#libloopback-dsnsh)'s `run_database_url` rebuilds for that database, and refuses the DSN in `setup`, before any build or service, when [`lib/loopback-dsn.py`](#libloopback-dsnpy) refuses the host or the rebuild |
| `SESSION_DELIVERY_MODEL_KEY_FILE` | `/var/run/model-gateway-key/key` | the file holding the sessions' model key, handed to Oh My Pi and Claude Code alone as their `ANTHROPIC_API_KEY` and never printed; the default is where every role pod mounts its model gateway's key |
| `ANTHROPIC_BASE_URL` | unset | when set, passed to Oh My Pi and Claude Code only, beside the key: a model gateway whose key the key file holds; an issue pod has no Anthropic key of its own; its `ANTHROPIC_BASE_URL` names its model gateway, and `/var/run/model-gateway-key/key` holds that gateway's key |
| `SESSION_DELIVERY_OMP` | `omp` on `PATH`, else `/opt/omp/bin/omp` | the Oh My Pi to run |
| `SESSION_DELIVERY_MODEL` | `claude-haiku-4-5` | both sessions' model (Oh My Pi gets `anthropic/<model>`) |
| `SESSION_DELIVERY_CLAUDE_CODE` | the worker image's pin (`packages/daemon/docker/claude-code/package.json`) | the Claude Code version `bunx` runs |
| `SESSION_DELIVERY_HEARTBEAT_MS` | `10000` | the sessions' `ENVOY_HEARTBEAT_MS` |
| `SESSION_DELIVERY_SETTLE_S`, `SESSION_DELIVERY_HOLD_S` | `60`, `15` | the per-window waits above; window e waits 60 s longer, the outbox's claim window |
| `SESSION_DELIVERY_EVIDENCE_DIR` | a fresh directory under `TMPDIR` | kept and printed: `table.txt` (its first line names the listener tree and the plugins' tree, and, when a prebuilt input is given, each part's source, an input by its path and SHA-256), `events.jsonl` (each event's marker, window, kind, the publisher's answer and the expected count), `logs/` (the builds, natsd, both listeners, Dispatch, `dev-oidc-issuer`, the proxies and each port's keeper, `keep-<server>.log`), `ports/` (the keepers' port files) and `sessions/<pi\|cc>/` (each launch's RPC output and stderr, and the transcripts) |
| `SESSION_DELIVERY_NATSD_BIN` | built here | a prebuilt natsd, which its caller builds from this checkout (`packages/envoy`, `./internal/testnats/cmd/natsd`) |
| `SESSION_DELIVERY_DISPATCH_BIN` | built here | a prebuilt envoy-dispatch, which its caller builds from this checkout (`packages/envoy`, `./cmd/dispatch`) |
| `SESSION_DELIVERY_OIDC_ISSUER_BIN` | built here | a prebuilt `dev-oidc-issuer`, which its caller builds from this checkout (`packages/envoy`, `./cmd/dev-oidc-issuer`) |
| `SESSION_DELIVERY_LISTENER_BIN` | built here | a prebuilt envoy-listener, which its caller builds from the listener tree, the commit `--build-from` names, else this checkout (`packages/envoy`, `./cmd/listener`) |
| `SESSION_DELIVERY_LEGION_BIN` | built here | a prebuilt `legion`, the bridge, which its caller builds from the listener tree, the commit `--build-from` names, else this checkout (`packages/daemon`, `./cmd/legion`) |
| `SESSION_DELIVERY_WEB_DIST` | built here | `--serve` only: Dispatch's web app already built, which its caller builds from this checkout, the directory `bun run build:web` in `packages/dispatch` writes (`packages/dispatch/web/dist`) |

Each prebuilt input is optional.
A part an input names is used where it is, never copied, and the script does not build it; a part with no input is built by the script from its tree.
The script makes a relative path absolute against the caller's working directory, so a later `cd` cannot change what it names.
Before it builds, writes or starts anything, it refuses (exit 2) a program that does not exist (a symlink to a missing path counts as missing), is a directory or another file that is not a regular file, has no execute permission or cannot be read.
It refuses `SESSION_DELIVERY_WEB_DIST` without `--serve`, since no other mode serves a page, and one that does not exist, is not a directory, holds no regular file `index.html` or holds a file or directory the script cannot read.
The script cannot tell which revision built an input, so it computes each one's SHA-256 in that check, and at the start of `build` it logs one `note` line per input, with its absolute path and SHA-256, for the caller to compare with the hash its own build recorded.
With any input given, the build note, the first line of `table.txt` and the `--expect-lost` verdict name each part's source: an input by its path and SHA-256, every other part by the tree it is built from.
The plugins they name are the ones built from the tree the plugins come from, the commit `--build-from` or `--plugins-from` names, else this checkout.
Under `--resume-plugins-from <rev>` the sessions run those plugins only after window a's resume; they start on `<rev>`'s, which the `upgrade:` note alone names.
A program's SHA-256 is `sha256sum` of the file.
The web directory's is the SHA-256 of the `sha256sum` lines of its regular files sorted by path, the first field of what this prints:

```sh
(cd -- <dir> && find . -type f -print0 | LC_ALL=C sort -z | xargs -0 -r sha256sum) | sha256sum
```

The run isolates caller variables for Dispatch, Envoy, NATS, Oh My Pi, Legion, Claude Code and PostgreSQL.
In `--serve` only, it passes `DISPATCH_RUM_APPLICATION_ID`, `DISPATCH_RUM_CLIENT_TOKEN`, `DISPATCH_RUM_SITE`, `DISPATCH_RUM_ENV` and `DISPATCH_TEST_RUM_INTAKE_ORIGIN` to the local Dispatch process.
Use fixture values and set `DISPATCH_TEST_RUM_INTAKE_ORIGIN` to the origin of a loopback HTTP capture.
The browser sends its batches to Dispatch; Dispatch sends the test batches to the capture.
If any RUM setting is present without a capture origin, `--serve` exits 2 before setup.
The shell trace does not include the RUM values.
`ANTHROPIC_BASE_URL` reaches the sessions alone, and `BUN_INSTALL_CACHE_DIR`, when the caller sets it, reaches `bunx`.
On any exit the run stops everything it started by the pid it was started as (a session or proxy by its process group, and each keeper after the servers) and drops its database.
Exit status: 0 pass, or the negative control holds;
1 a wrong count, an order break or a failed step (`FAIL <step>: …`); 2 refused (an input or tool is missing, or an input is wrong).
Do not edit the script while a run is going: bash reads it as it runs.

## claude-bridge-stop.sh

Run from the checkout with Linux, Go, Bun and bunx, Git and tar, and a writable, absolute `TMPDIR` short enough for the bridge's Unix socket.
Use a model key file (default `/var/run/model-gateway-key/key`, or set `CLAUDE_BRIDGE_STOP_MODEL_KEY_FILE`) and, for a gateway, set `ANTHROPIC_BASE_URL`.
The key's value is not an argument or an evidence field.
The default model is `claude-haiku-4-5`; `CLAUDE_BRIDGE_STOP_MODEL` can name the same model on another route.

```bash
base=5b588242a2ecb93bbdec78643e035dfe5dfa0dc0
bash scripts/e2e/claude-bridge-stop.sh --base "$base"
```

The script builds `legion` from the current checkout and from a `git archive` of `--base` under `TMPDIR`, then runs both against the exact Claude Code pin in `packages/daemon/docker/claude-code/package.json`.
The Bun tap relays the bridge's stream-json unchanged except for any occurrence of the model key.
It records the Claude PID from `initialize` and `system:init`, not bunx's launcher PID.
A real stdio MCP server records the two inbox variables from its own environment; it does not send messages or start a turn.

- `c-bridge-stop` sends on the Unix inbox during fresh `/rename` and resumed `initialize` startup, and again on a later turn.
  It writes Stop as soon as the turns watch names the turn; an attempt counts only when the raw capture puts the first interrupt before that step's `system:init`.
  Each early case gets up to three attempts to reach that window, not three attempts to meet the stop bound.
  The trace records whether the bridge sends a second interrupt at init.
  Another turn starts with a daemon `prompt` RPC and is stopped after its foreground `sh ./slow.sh` writes a marker; left alone the script sleeps 30 times for 1 second.
  The interrupted result and Stop answer must arrive within 2 seconds, with the answer after the result.
  Claude may end that turn `aborted_streaming` or `aborted_tools`; 33 seconds after the marker the script must not have written `slow-finished`, and the shell PID in `slow-started` must have exited.
  The bridge must emit one `agent_end`, plus a `prompt_result` without a provider failure for the daemon prompt.
  The next inbox Send must receive a reply in the same session from the same native process.

- `c-bridge-queue` queues two messages with distinct Dispatch IDs behind a running delivery and checks their withdrawal codes, the stop answer's order, and that neither prompt appears in Claude's input or transcript, including after the next Send.

- `c-bridge-nothing` checks that stopping an idle session changes neither the stream nor the transcript and that a stale turn ID leaves a new 30-second tool turn to finish.

- The real-bridge part of `c-bridge-sign` checks that only the checkout's bridge advertises the stop socket to MCP.
  The base bridge must accept a kind-less delivery carrying the new `message` field exactly once.

The script prints the private evidence directory and keeps it on exit, including failed or unmeasured attempts.
`build-inputs.txt` records the base commit, archive path, Claude Code pin and build input hashes.
Each launch saves `trace.jsonl` (shared timestamped timeline of raw stdin/stdout, RPC, inbox, and measured facts), `transcript.jsonl` and `mcp-environment.json` when available.
`verdicts.jsonl` records per-case verdicts; exit 0 means every case passed, 1 means a case or run failed, and 2 means a prerequisite was refused.
Keep the evidence out of the checkout.

### Negative controls

The command above also runs the unchanged base bridge control.
To run each deliberately broken head, run the block below from the same checkout, with the bridge changes committed at `head`.
The copies share only the Git object store for reading `--base`; they are not worktrees.
The test driver and its assertions stay the same.

```bash
base=5b588242a2ecb93bbdec78643e035dfe5dfa0dc0
head=$(git rev-parse HEAD) # In a Legion jj checkout use: jj log -r @- --no-graph -T commit_id
git_dir=$(git rev-parse --absolute-git-dir)
controls=$(mktemp -d "$TMPDIR/bridge-controls.XXXXXXXX")
for control in no-init-retry premature-answer no-withdrawal; do
  tree="$controls/$control"
  mkdir -p "$tree/scripts/e2e"
  (set -o pipefail; git archive "$head" go.work go.work.sum packages/daemon packages/envoy | tar -x -C "$tree") || break
  cp scripts/e2e/claude-bridge-stop{.sh,.ts,-probe.ts} "$tree/scripts/e2e/" || break
  bun -e '
    const [control, dir] = process.argv.slice(1);
    const [file, before, after] = {
      "no-init-retry": ["bridge.go", "\t\t\tb.interrupt()\n", ""],
      "premature-answer": ["stop.go", "\tcase strings.HasPrefix(id, interruptPrefix):\n",
        "\tcase strings.HasPrefix(id, interruptPrefix):\n\t\tb.answerStop(\"stopped\", nil, nil)\n"],
      "no-withdrawal": ["stop.go",
        "\tn := len(slices.DeleteFunc(captured, withdraw))\n\tb.queue = slices.Delete(b.queue, n, len(captured))\n", ""],
    }[control];
    const path = `${dir}/packages/daemon/internal/claudebridge/${file}`;
    const source = await Bun.file(path).text();
    if (source.split(before).length !== 2) throw Error(`expected one mutation site in ${path}`);
    await Bun.write(path, source.replace(before, after));
  ' "$control" "$tree" || break
  status=0
  GIT_DIR="$git_dir" bash "$tree/scripts/e2e/claude-bridge-stop.sh" --base "$base" || status=$?
  printf '%s exited %s; inspect the evidence below\n' "$control" "$status"
  case "$control:$status" in
    no-init-retry:0 | *:1) ;;
    *) break ;;
  esac
done
```

- `no-init-retry`: read the **later turn** sample whose first interrupt preceded init.
  On the pin that drops that interrupt, the trace must show `terminalReason: "completed"`, `toolFinished: true`, no second interrupt, and a failed stop verdict.
  If the pin did stop on the first interrupt, report that result and the missing retry instead; neither a late sample nor a timeout demonstrates the drop.

- `premature-answer`: read the stop verdict and timing showing `answerAfterResult: false`, not just the process exit code.

- `no-withdrawal`: read the failed queue verdict and the two queued rows in `claude.in` and the transcript after the interrupted result.
  An unrelated model, build or startup failure is not a negative control.

## nats-callout-sessions.sh

```sh
LEGION_TEST_PG_DSN=postgres://<user>@127.0.0.1:<port>/<database>?sslmode=disable \
  bash scripts/e2e/nats-callout-sessions.sh [--real-hosts] [--binaries <dir>]     # → "nats-callout-sessions: 19 of 19 checks passed (hosts: plugins)", exit 0
```

The live proof of the NATS auth service's `r-kinds` and `r-refusal` with sessions: its verification's check `c-callout-kinds-plugins` in the default mode, and `c-callout-kinds` with `--real-hosts`.
An Oh My Pi session, a Claude Code session and two Codex CLI sessions, each connecting to the hub with its own broker token, are admitted to their own channels and receive a direct message, again after a restart of the listener and again after a restart of the hub's server on the same store;
and a probe run in one session's own environment is refused another session's channel by name.

The stack is `packages/envoy/scripts/dev-stack.sh --callout`: the brokers, the listener, Dispatch and `nats-server` behind the NATS auth service, each the process production runs, built from this checkout.
dev-stack.sh restarts natsd (SIGUSR1) and the listener (SIGUSR2) in place, on the ports they served, and natsd on the same JetStream store and callout keys.
It runs its sessions two ways.

By default, what `e2e.yaml` runs on a hosted runner, they are each plugin's own code under a stand-in host, in processes of their own and with no model:
the Oh My Pi extension under the stand-in host its own suite drives (`packages/pi-envoy/scripts/role-takeover/omp-client.ts`, whose heartbeat the script ticks before each message, as the host's timer would),
Claude Code's channel server under a stand-in `claude` that speaks MCP to it and plays the Legion inbox it writes each delivery to (`role-takeover/claude-client.ts --inbox`),
and the Codex plugin, `@sjawhar/codex-envoy`, built and packed as the release packs it (`scripts/build.ts --codex-out`, `bun pm pack`) and installed where Codex installs it, under a stand-in `codex` (`role-takeover/codex-client.ts`, compiled into a binary named `codex`).
The stand-in starts the plugin's MCP server from the installed manifest with only the manifest's `env_vars` and the variables Codex CLI 0.154.0 hands every MCP server, runs the plugin's hooks as Codex does (`SessionStart` at the first prompt and at `/new`), keeps the transcript the plugin reads, and answers the plugin's `codex queue`.

`--real-hosts`, run by hand on a Legion pod or any box given the pins and the model routes, is the hosts themselves:
the Oh My Pi binary in RPC mode with this checkout's pi-envoy packed as the release packs it, the pinned Claude Code under `legion claude-bridge` (built from this checkout) with this checkout's claude-envoy,
and the pinned Codex CLI in a tmux server of the run's own with this checkout's codex-envoy packed as the release packs it and installed with Codex's own `codex plugin marketplace add` and `codex plugin add` into a fresh Codex home under `${XDG_CACHE_HOME:-$HOME/.cache}` (outside `TMPDIR`, where Codex refuses its helper binaries).
It needs a model route (`LEGION_E2E_MODEL_BASE_URL`, `LEGION_E2E_MODEL_KEY_FILE`, `LEGION_E2E_MODEL_ID`, `LEGION_E2E_CLAUDE_MODEL`), the omp binary (`LEGION_E2E_OMP_PATH`, default the build `.omp-pin` names where mise has it installed, else the `omp` on `PATH`, else the worker image's `/opt/omp/bin/omp`), its `--version` held to `.omp-pin`'s release and a mise install of oh-my-pi to its build, and the Claude Code pin (`LEGION_E2E_CLAUDE_CODE_PIN`, default the worker image's `/opt/legion/claude-code`), installed under `$TMPDIR` with `npm ci` and its `--version` held to the pin, as `envoy-session-states.sh` takes them.
Codex needs a route of its own, an OpenAI Responses-compatible endpoint, and its pin: `LEGION_E2E_CODEX_BASE_URL` (the endpoint, its `/v1` included), `LEGION_E2E_CODEX_KEY_FILE` (its key, preflighted: `GET /models` must answer the key 200 and list the model, and answer no key otherwise), `LEGION_E2E_CODEX_MODEL`, `LEGION_E2E_CODEX_PATH` (the `codex` binary) and `LEGION_E2E_CODEX_VERSION` (the release the deployment pins, tested with 0.154.0), which `codex --version` must print as `codex-cli <version>`.
A missing input refuses the run, naming it; it needs `tmux` too.
It runs every check but `receives-after-switch`, which drives each host's switch through its stand-in, and adds `transcript-in-evidence` for each Codex session (`17 of 17 checks passed (hosts: real)`).

In both, the Oh My Pi session is told `NATS_AUTH=broker` in its environment and the Claude Code session `"natsAuth": "broker"` in its `envoy.json`, so both ways of naming the credential run.
A Codex session can be told either way, so there are two: `codex-env`, told `NATS_AUTH=broker` in its environment alone, which reaches the plugin's MCP server only because the plugin's manifest names `NATS_AUTH` among its `env_vars`, and `codex-file`, told `"natsAuth": "broker"` in its `envoy.json`.
Each trades the stack's pod identity for a token naming its own session, which the script first registers for that pod, as a deployment's daemon does.

| check | what it holds |
| :--- | :--- |
| `receives (omp)`, `receives (claude)`, `receives (codex-env)`, `receives (codex-file)` | a direct message (`POST /v1/messages/send`) reaches the session: its own consumer (`s-<id>`, `/jsz`) acks the stream sequence it was delivered, which the listener does only on the host's `done` (a Codex session's once `codex queue` stored the message); the hub lists the connection as admitted as `session/<id>` (`/connz?auth=true`), and the host shows the message |
| `receives-after-listener-restart (…)` | the same, after the listener was restarted on its port |
| `receives-after-hub-restart (…)` | the same, after natsd was restarted on its port and store and the listener reconnected to it |
| `receives-after-switch (…)` | the same for the session ids each host switched to: Oh My Pi's `/new` (`omp-client.ts` `switch`), Claude Code's `/clear` (`claude-client.ts` `clear`, the handoff file the channel server adopts) and Codex's `/new` (`codex-client.ts` `new`, whose `SessionStart` hook writes that handoff file), each plugin moving its connection to the new id's token before it subscribes that id's subjects |
| `probe-refused-other-session` | `natsprobe` in the Oh My Pi session's environment is served its own channel and refused the Claude Code session's: `Permissions Violation for Subscription to "notifications.envoy.deliver.<id>"` |
| `probe-refused-other-session (codex-env)`, `(codex-file)` | `natsprobe` in the environment the Codex session's plugin server got (read from its `/proc/<pid>/environ`, so as the manifest's `env_vars` filtered it), presenting the credential the plugin's own settings resolve there ([`codex-probe.ts`](../../packages/pi-envoy/scripts/role-takeover/codex-probe.ts): the broker token, or none), is served its own channel and refused the Oh My Pi session's, and in the Oh My Pi session's environment it is refused the Codex session's |
| `transcript-in-evidence (codex-env)`, `(codex-file)` | `--real-hosts` only, read after the teardown: the `sessions/` the teardown left in the evidence holds the Codex session's own transcript, the file its receives read, whose first line names the session's id; the row copies nothing itself |

A receive that fails says where it stopped: `not admitted` when the hub lists no connection admitted as that session; `not acked` when the host shows the message but its consumer acked nothing new.
Four negative controls, `NATS_CALLOUT_SESSIONS_CONTROL`:
`seedless` starts every session with no credential named, so the auth service admits no connection and every receive FAILs `not admitted`, and each Codex probe row FAILs, its plugin's settings presenting no credential; the Oh My Pi probe row, which trades with the broker variables alone, passes;
`withhold-ack` (default mode) has the Claude Code stand-in take each delivery and never answer it, so the listener acks nothing: the first Claude Code receive FAILs `not acked` (the host shows it, its consumer acked nothing), the later ones FAIL `not acked` or held behind it, and the others, every probe row among them, pass;
`withhold-ack-codex` (default mode) has each Codex stand-in take each message the plugin's `codex queue` hands it and never answer, so that command does not return while the session runs and the listener acks nothing: the first receive of each Codex session FAILs `not acked`, the later ones FAIL `not acked` or held behind it, and the Oh My Pi and Claude Code ones and every probe row pass;
`manifest-drops-nats-auth` installs the Codex plugin with `NATS_AUTH` taken out of its manifest's `env_vars`, so Codex hands `codex-env`'s server no `NATS_AUTH` and it dials with no credential: `codex-env`'s receives FAIL `not admitted`, naming the manifest, its probe row FAILs, presenting none, and the others pass.
Each exits 1.

| input | default | meaning |
| :--- | :--- | :--- |
| `LEGION_TEST_PG_DSN`, else `DATABASE_URL` | none: refused | the Postgres server dev-stack.sh creates its two databases on and drops on exit |
| `NATS_CALLOUT_SESSIONS_CONTROL` | unset | `seedless`, `withhold-ack`, `withhold-ack-codex` or `manifest-drops-nats-auth`, the negative controls |
| `NATS_CALLOUT_SESSIONS_EVIDENCE_DIR` | a fresh directory under `TMPDIR` | kept and printed: `dev-stack.log`, `stack-logs/` (every server's log, each restarted one's earlier log beside it), `client-logs/` (each client's stdout and stderr and the channel server's stderr), `answers/` (each send's answer, each acking consumer's state and the probe's output) and, with `--real-hosts`, `sessions/` (each host's transcript and logs) |

By default it needs `go` (unless `--binaries`, passed on to dev-stack.sh, names the stack's binaries), `bun` with this checkout's `node_modules`, `psql`, `curl`, `jq` and `python3`, and no model, container or credential, so `e2e.yaml` runs it on a hosted runner; `--real-hosts` needs `npm` and `tmux` too.
No `AGENT_SECRETS_*`, `DISPATCH_*`, `ENVOY_*`, `NATS_*`, `OMP*`, `PI_*`, `ANTHROPIC_*`, `CLAUDE_*`, `CODEX_*` or `OPENAI_*` variable of the caller reaches anything the run starts; with `--real-hosts` each model key reaches its hosts' environments alone, never an argv.
Exit status: 0 every check passed; 1 a check failed (`FAIL <check>: …`); 2 refused (an input or tool is missing, a pin does not match, or the stack or a client did not start).

## forward-count.sh

```sh
bash scripts/e2e/forward-count.sh --from 2026-11-10 --to 2026-11-23 [--readings <readings.jsonl>]     # → "forward count: …", exit 0
bash scripts/e2e/forward-count.sh --from <release day> --days 14 --readings <readings.jsonl>
```

The script collects returns from the retro and the merge within a date window, across the projects a Legion daemon runs (checks `c-forward-count-history` and `v-forward-count`).
`collect` reads Dispatch for the returns, GitHub for each pull request's timeline, and the roles' own transcripts in the transcript store through `tq`; with `--readings` it then runs `resolve`, which writes `resolved.jsonl`, `summary.txt` for the window and `summary-<PROJECT>.txt` for each project.
Each collect reads its sources again, even when it reuses an output directory.
Without `--readings` the run stops after `collect`, with `returns.jsonl` for the readers to read.
The readers read each return by `packages/pi-legion/scripts/skill-scenarios/rubrics/forward-count.md`, the planted returns of `planted-for-readers.jsonl` first.
Reader 2 reads only returns that reader 1 does not count against R23.

Run `bun install` in the checkout.
The script needs `bun`, `gh` signed in, `jq`, and `tq` on PATH for the transcript store.
The shared operator Dispatch helper resolves the server URL and bearer as the `dispatch` command does.
It uses the same-server rule for file credentials and defaults to `${XDG_CONFIG_HOME:-$HOME/.config}/legion/envoy.json`.
The run writes that bearer into a file of its own `mktemp -d`, mode 0600, and deletes that directory at its exit.
It holds no GitHub credential at all: the count reads GitHub through `gh api`, which routes each call to the role App of the repository the path names, because a session of this fleet may not read a person's own `gh auth token` (the `gh` shim refuses it: "A call that acts as that login is the owner's own signature on GitHub; no agent process may use it").
The hosted control keeps the other channel, a `--github-token-file` and HTTP requests to `--github-api-url`, because its GitHub is a stand-in of the run's own that no `gh` reaches.
It reads and starts nothing else: no write of any kind reaches Dispatch or GitHub, which is why it is an `elsewhere` row of `.github/e2e-scripts.json`.

| exit | printed | when |
| :--- | :--- | :--- |
| 0 | `forward count: …`, with the window's summary where `--readings` was given | the run read the window and wrote its files |
| 1 | the program's own failure | `collect` or `resolve` failed |
| 2 | `UNKNOWN: <reason>` | nothing could be read: no Dispatch is named, no credential, no `bun`, `gh`, `jq` or `tq` on PATH, or a usage error |

## lib/loopback-dsn.py

Prints what libpq reads from a PostgreSQL DSN, rewrites that DSN to name a run's own database, or refuses the DSN in one line.
Python 3.9 or later, the standard library, and libpq itself, which it loads with `ctypes`.
Fifteen call sites read a DSN with it before they start anything, each of which creates, resets or drops something on the server its caller's DSN names.
Seven are proofs of their own:
[`plan-pointer-drive.sh`](#plan-pointer-drivesh), [`verification-results.sh`](#verification-resultssh), [`dispatch-claimant-delivery.sh`](#dispatch-claimant-deliverysh), `clean-session-stop-tmux.sh`, `envoy-session-states.sh`, [`envoy-session-delivery.sh`](#envoy-session-deliverysh) and [`dispatch-session-settings.sh`](#dispatch-session-settingssh).
The eighth is [`lib/two-builds.sh`](#libtwo-buildssh), the harness the two two-builds proofs share, which reads `DATABASE_URL` once for `dispatch-two-builds.sh` and `dispatch-search-two-builds.sh`.
Each of those eight call sites calls it in one line, through [`lib/loopback-dsn.sh`](#libloopback-dsnsh)'s `require_loopback_dsn` or through its `run_database_url`, which begins with the same check.
Seven of them source that file through [`lib/rig.sh`](#librigsh), and [`envoy-session-delivery.sh`](#envoy-session-deliverysh) sources it on its own:

```sh
require_loopback_dsn db_host DATABASE_URL "$database_url" "this run resets the database" || fail "$db_host"
```

The ninth is [`lib/live-daemon-proof.sh`](#liblive-daemon-proofsh), whose `prerequisites` check reads `LEGION_TEST_PG_DSN` for each proof that makes that run, which is every entry script that sources it, with `require_loopback_env`.
The tenth is [`busy-relaunch-delivery.sh`](#busy-relaunch-deliverysh)'s negative control, which reads `LEGION_TEST_PG_DSN` with `require_loopback_env` before it builds the base commit's tree, through the copy [`lib/live-daemon-proof.sh`](#liblive-daemon-proofsh) sources.
The eleventh is [`approved-version-news.sh`](#approved-version-newssh)'s `arguments` check, which reads `LEGION_TEST_PG_DSN` with `require_loopback_env` before it builds or extracts anything, through that same copy.
The twelfth is the skill-scenario rig, `packages/pi-legion/scripts/skill-scenarios/rig.sh`, which reads a batch's `SKILL_SCENARIOS_POSTGRES_URL` with `require_loopback_env` in `services_up`, checks there with `run_database_url_env` that a run's connection string can carry it, and gives each run's Dispatch the string `run_database_url` rebuilds, in `own_dispatch`, through the copy [`lib/rig.sh`](#librigsh) sources.
The thirteenth is `hook-prompt-two-builds.sh`'s `prerequisites` check, which reads `LEGION_TEST_PG_DSN` with `require_loopback_env` before it takes the base commit's tree, sourcing [`lib/loopback-dsn.sh`](#libloopback-dsnsh) itself.
The fourteenth is [`left-session-claims.sh`](#left-session-claimssh)'s negative control, which reads `LEGION_TEST_PG_DSN` with `require_loopback_env` before it takes the base commit's tree, through the copy [`lib/live-daemon-proof.sh`](#liblive-daemon-proofsh) sources, as [`busy-relaunch-delivery.sh`](#busy-relaunch-deliverysh)'s does.
The fifteenth is [`merger-queued-conflict.sh`](#merger-queued-conflictsh)'s `arguments` check, which reads `LEGION_TEST_PG_DSN` with `require_loopback_env` before it builds or extracts anything, through the copy [`lib/live-daemon-proof.sh`](#liblive-daemon-proofsh) sources, as [`approved-version-news.sh`](#approved-version-newssh)'s does.
`require_loopback_env` takes the variable's name rather than its value and hands the value to `require_loopback_dsn` with the shell's xtrace off, so a run under `bash -x` traces no DSN, where a caller's own line that passed the DSN would trace it.
[`envoy-session-delivery.sh`](#envoy-session-deliverysh) and [`dispatch-session-settings.sh`](#dispatch-session-settingssh) read their DSN with `run_database_url` alone, in the step that names the run's own database, through `run_database_url_env`, which takes the variable's name in the same way.
They create and drop that database with `psql_env`, which takes the name in the same way too, and hand Dispatch the connection string `run_database_url_env` rebuilt from a subshell that turns xtrace off before it expands that string, so a run of either under `bash -x` traces no part of the DSN.
Every proof that writes a server its caller's DSN names reads that DSN with this guard before it starts anything.
That is the first of two frames for the whole-daemon proofs: this guard reads the caller's DSN with libpq in the shell, and the test binary each of them runs reads every DSN it builds from that one back with pgx inside itself (`DatabaseURL`, `packages/daemon/internal/testpg/testdb/testdb.go`).
The rationale is written once, above `require_loopback_dsn` in [`lib/loopback-dsn.sh`](#libloopback-dsnsh): the client the run then writes that server with must be libpq too, because libpq and a URL parser read different text as the host.
That one copy also says which client each call site then writes the server with, what the pinned `github.com/jackc/pgx/v5 v5.11.0` carries for the four proofs that give Dispatch the caller's raw DSN and for the binary's own rewrites, and what a raise of that pin moves.

A caller clears `PGHOSTADDR`, `PGSERVICE` and `PGSERVICEFILE` before its first connection, because this helper reads the DSN alone.
psql reads `PGHOSTADDR`, and `PGSERVICE` with `PGSERVICEFILE` name an entry of `~/.pg_service.conf` that can set `hostaddr`.
Measured with an exported entry that sets `hostaddr=127.0.0.2`: psql connected to 127.0.0.2, and the helper printed `127.0.0.1` for the same DSN.
Each of the nine proofs those eight call sites serve drops the three before its first connection: six in the sweep of the environment it does not inherit, the two two-builds proofs through [`lib/two-builds.sh`](#libtwo-buildssh), and `plan-pointer-drive.sh` in an `unset` of its own.
[`lib/live-daemon-proof.sh`](#liblive-daemon-proofsh) unsets the three in `prerequisites`, before its own call, and [`busy-relaunch-delivery.sh`](#busy-relaunch-deliverysh), [`left-session-claims.sh`](#left-session-claimssh), [`approved-version-news.sh`](#approved-version-newssh) and [`merger-queued-conflict.sh`](#merger-queued-conflictsh) unset them before their own calls.
The skill-scenario rig, `packages/pi-legion/scripts/skill-scenarios/rig.sh`, drops the three in the sweep of the environment it does not inherit, before its own calls in `services_up` and `own_dispatch`.

`loopback-dsn.py NAME WHAT` reads the DSN from the environment variable NAME, never from the command line, so no process list holds its password.
WHAT is what the run does on that server, in a few words, and a refusal about the host ends with it.
The helper prints the host and exits 0 when libpq reads one loopback host from the DSN: `127.0.0.1`, `localhost` or `::1`.
Every other answer is a refusal: one line on stderr and exit 1.
The host is the one libpq reads, wherever the DSN puts it: `postgres://localhost:5433/db?host=127.0.0.1` is accepted and its host is `127.0.0.1`, and `postgres://evil.example?x=@localhost` is accepted and its host is `localhost`, since libpq reads `evil.example?x=` there as the user name.

libpq's own parser reads the DSN (`PQconninfoParse`), because a shell pattern and libpq disagree about which text is the host.
libpq ends the user name at the first `@`, and a `?` does not end it, so the host of `postgres://localhost?sslmode=disable@evil.example/db` is `evil.example`, while a pattern that ends the authority at the first `?` reads `localhost`.
libpq decodes a percent sign in a parameter key too, so `%68ost=` reaches it as `host=`, and it reads the whole DSN, while a reader that takes the parameters one line at a time reads the first line alone.
A WHATWG `URL` ends the user name at the last `@` and starts the query at the first `?`, so it reads the host of `postgres://u@localhost:5432@10.1.2.3/db` as 10.1.2.3 and the host of `postgres://evil.example?@localhost/db` as evil.example, where libpq reads `localhost` in both and the helper prints it.
Measured with psql 18.6: the first names the port `5432@10.1.2.3`, which psql refuses before it connects anywhere, and the second connects to `localhost (127.0.0.1)`.

`loopback-dsn.py NAME WHAT --dbname DATABASE` prints the connection string that gives a run its own database on the host the DSN names.
The proofs reach it through `run_database_url` in [`lib/loopback-dsn.sh`](#libloopback-dsnsh), which all eight source.
The string is the keywords libpq reads from the DSN, with DATABASE as `dbname`, written as `dbname='…' host='…'`: the keyword/value form libpq and pgx read wherever they read a URL.
It is rebuilt and not appended to.
A `?dbname=` or `&dbname=` appended to the DSN's own text takes its separator from a `?` that can be inside the user name, where it starts no query, and it breaks a DSN whose text ends in a `?`.
A join of the DSN's server, the database and the DSN's parameters is worse: a `?dbname=other` the caller's DSN carries outranks the path for libpq and for pgx, so the run migrates `other`.
libpq reads the rebuilt string back before the helper prints it: libpq must read DATABASE as the database, the same host as the DSN names, and every other keyword as the DSN sets it.
Every value reaches that string as libpq decoded it, so this mode also refuses a value that holds a character that does not print: a newline in a password is a line break in a string the caller writes into a file, and a byte that is no UTF-8 text is a surrogate (`U+DCFF` for the byte `0xFF`) that no file carries back to psql.
A refusal names the database, the host, and every keyword libpq does not read back as the DSN sets it.

The refusals are a character that does not print in the DSN (`str.isprintable()` is false for the C0 controls, DEL, the C1 controls, the bidirectional format characters and the surrogates), a host, `hostaddr` or `service` holding a character that does not print after libpq decodes it, a DSN libpq cannot parse, a DSN with no host, a host list of more than one (libpq connects to the next host when the first does not answer), a `hostaddr` parameter, a `service` parameter (whose entry in `~/.pg_service.conf` can set `hostaddr`, which sends the connection to another address), and a host that is none of the three loopback names.
The `--dbname` mode refuses one more: any keyword whose value holds such a character, since it writes every value back.
Each refusal names what libpq read — the host, the hostaddr or the service, or else the keyword alone — and prints no other part of the DSN, because the user name and the password are in it.
It prints a value only where every character of the value prints, so a refusal is one line and writes no escape sequence to the terminal.
Each value is decoded with `errors="surrogateescape"`, which round-trips every byte, so host mode takes the DSNs libpq takes, whatever bytes a password holds: it writes no value back.
Where `ctypes.util.find_library("pq")` finds no libpq, every DSN is refused and the refusal names libpq.
There is no second, weaker check to fall back on.

`loopback-dsn.test.ts` drives the helper with this host's own libpq and asserts the answer it gave, never a pattern of the DSN:
the DSN a run is given, `localhost` and `::1`, a `host=` parameter, a host name inside the user name, an empty `hostaddr=`, the two forms with a `?` inside the user name, a second `@` inside the authority, a `?` right before the `@`, a password of bytes that are no UTF-8 text, a `%68ost=` key, a Unix-socket directory, a newline before an `&host=`, a percent-encoded newline, a percent-encoded escape sequence and a percent-encoded C1 control in the host, two hosts, a `hostaddr`, a `service`, a remote host, a DSN with no host, a DSN libpq cannot parse, and an unset variable.
It drives `run_database_url` over seven DSNs — a `?` in the user name, a host name in the user name, a DSN whose text ends in a `?`, the DSN a run is given, the two a WHATWG `URL` reads another host from, and one whose query sets `dbname` — and pins the string the rewrite answers with, which libpq has read back inside the helper.
Two more cases pin a refusal of that mode: a password of bytes libpq reads as no UTF-8 text, and a percent-encoded newline in a password.

## lib/loopback-dsn.sh

The two helpers a proof that writes a PostgreSQL server reads its caller's DSN with, and the one copy of why they ask libpq.
Both answers come from [`lib/loopback-dsn.py`](#libloopback-dsnpy), which this file addresses beside itself, so it needs nothing of its caller's.
A third helper, `empty_public_schema`, empties the database a run was given, so that a server migrates it from nothing, and a fourth, `psql_env`, runs `psql` on the DSN a variable holds.
[`lib/rig.sh`](#librigsh) sources this file, which is how eight of the fifteen call sites [`lib/loopback-dsn.py`](#libloopback-dsnpy) counts have it: six of the first seven, the eighth ([`lib/two-builds.sh`](#libtwo-buildssh)) and the twelfth (pi-legion's skill-scenario rig, `packages/pi-legion/scripts/skill-scenarios/rig.sh`).
The sixth, [`envoy-session-delivery.sh`](#envoy-session-deliverysh), sources it on its own, since that proof keeps an `await_port_file` and a `keep_port` of its own and sources no rig.
The ninth, [`lib/live-daemon-proof.sh`](#liblive-daemon-proofsh), sources it on its own too, and calls `require_loopback_env` in `prerequisites` for each proof that makes its run.
The tenth, [`busy-relaunch-delivery.sh`](#busy-relaunch-deliverysh), has it through that file, and calls `require_loopback_env` itself once more, for its negative control.
The eleventh, [`approved-version-news.sh`](#approved-version-newssh), has it through that file too, and calls `require_loopback_env` in its own `arguments` check as well, before it builds or extracts anything.
The thirteenth, `hook-prompt-two-builds.sh`, sources it on its own, and calls `require_loopback_env` in its `prerequisites` check, before it takes the base commit's tree.
The fourteenth, [`left-session-claims.sh`](#left-session-claimssh), has it through [`lib/live-daemon-proof.sh`](#liblive-daemon-proofsh), and calls `require_loopback_env` itself once more, for its negative control, as the tenth does.
The fifteenth, [`merger-queued-conflict.sh`](#merger-queued-conflictsh), has it through [`lib/live-daemon-proof.sh`](#liblive-daemon-proofsh), and calls `require_loopback_env` in its own `arguments` check as well, before it builds or extracts anything, as the eleventh does.

```sh
. "$root/scripts/e2e/lib/loopback-dsn.sh"     # sourced, never run
```

- `require_loopback_dsn VAR NAME DSN WHAT`

  assigns VAR the host libpq reads from DSN, which is `127.0.0.1`, `localhost` or `::1`, and returns 0.
  For a DSN [`lib/loopback-dsn.py`](#libloopback-dsnpy) refuses it assigns VAR that refusal line and returns 1, so each caller ends the run in its own words (`|| fail "$db_host"`, and `|| refuse "$db_host"` in [`lib/live-daemon-proof.sh`](#liblive-daemon-proofsh), whose `refuse` exits 2).
  NAME is the environment variable the caller read DSN from, and it starts the refusal, and WHAT is what the run does on that server, in a few words.
  The comment above it is the one copy of why every proof asks libpq, which clients the proofs then write the server with, and what a raise of the pinned pgx moves

- `require_loopback_env VAR NAME WHAT`

  is `require_loopback_dsn` on the DSN the variable NAME holds, read inside the function rather than passed by its caller.
  A caller's own `require_loopback_dsn VAR NAME "$NAME" WHAT` line carries the DSN, which a run under `bash -x` writes into its transcript, while this call carries the variable's name alone.

- `run_database_url VAR NAME DSN DATABASE WHAT`

  assigns VAR the connection string that names the run's own database DATABASE on the server DSN names, so nothing the run starts writes the database the caller's DSN itself names, and returns 0.
  For a DSN the helper refuses it assigns VAR that refusal line and returns 1, the contract `require_loopback_dsn` has, so the caller chooses how the run ends.
  [`lib/loopback-dsn.py`](#libloopback-dsnpy) rebuilds that string from the keywords libpq reads and reads it back before it prints it, and NAME, the variable the caller read DSN from, starts the refusal a DSN it will not take earns.
  WHAT is what the run does on that server, in a few words.
  This mode refuses every DSN the guard refuses, and a value the rebuilt string cannot carry as well, so [`envoy-session-delivery.sh`](#envoy-session-deliverysh) and [`dispatch-session-settings.sh`](#dispatch-session-settingssh) call it in their setup step as their one read of the DSN, before any build or service

- `run_database_url_env VAR NAME DATABASE WHAT`

  is `run_database_url` on the DSN the variable NAME holds, read inside the function rather than passed by its caller, as `require_loopback_env` reads it.
  [`envoy-session-delivery.sh`](#envoy-session-deliverysh) and [`dispatch-session-settings.sh`](#dispatch-session-settingssh) call it, and so does the skill-scenario rig's `services_up`, for the placeholder database it checks a batch's URL against.

- `psql_env NAME ARG…`

  runs `psql` on the DSN the variable NAME holds, with ARG… after it, and returns `psql`'s status; the DSN is read inside the function rather than passed by its caller, as `require_loopback_env` reads it.
  [`envoy-session-delivery.sh`](#envoy-session-deliverysh) and [`dispatch-session-settings.sh`](#dispatch-session-settingssh) create and drop their run's database through it.

- `empty_public_schema URL`

  drops every table, view, routine and type of the `public` schema of the database URL names, and keeps the extensions that schema holds.
  It returns the status of its `psql`, so the caller ends the run in its own words (`|| fail "could not empty the database's public schema"`).
  The cluster's master role installs `vector` (`0072_embeddings_core.up.sql` takes it as given with `create extension if not exists`), and the role a run connects as need not be that role.
  A `drop schema public cascade` would remove `vector` with the schema and leave a database no build can migrate.
  A Legion pod's test server is one such case: every database made from its `template1` holds `vector`, and its login may not create it again.
  [`verification-results.sh`](#verification-resultssh), [`dispatch-claimant-delivery.sh`](#dispatch-claimant-deliverysh) and [`lib/two-builds.sh`](#libtwo-buildssh)'s `two_builds_reset_database` call it

`require_loopback_dsn` and `run_database_url` share one call to `lib/loopback-dsn.py`, which takes the DSN from the environment of a command substitution's own subshell, so no process list holds the password.
Every helper here turns the shell's xtrace off for itself (`local -`), so a run under `bash -x` traces no DSN and no connection string from inside one.
A caller whose DSN is the value of NAME itself passes NAME alone, to `require_loopback_env`, `run_database_url_env` or `psql_env`; a caller that keeps the DSN or a connection string in a variable of its own traces it wherever it expands that variable with xtrace on, which is why [`envoy-session-delivery.sh`](#envoy-session-deliverysh) and [`dispatch-session-settings.sh`](#dispatch-session-settingssh) start Dispatch on theirs from a subshell that turns xtrace off first.

## lib/held-port.py

Starts a server on a TCP port the kernel chose, and holds that port from the choice until the server serves on it, so nothing else can take it in between.
Python 3.9 or later, standard library only.
It replaces picking a port that was free a moment earlier and passing its number:
such a port can be taken before the server binds it, and the bind then fails with `address already in use`.
The server must adopt an inherited listening socket:
`ENVOY_LISTEN_FD` (envoy-listener), `DISPATCH_LISTEN_FD` (envoy-dispatch) or `LEGION_LISTEN_FD` (`legion start`).

```sh
# One server: the helper listens on 127.0.0.1:0 and becomes the server.
python3 scripts/e2e/lib/held-port.py exec --port-file "$work/dispatch.port" \
  --fd-env DISPATCH_LISTEN_FD \
  --env DISPATCH_PORT={port} --env DISPATCH_SERVER_URL=http://127.0.0.1:{port} \
  -- "$work/envoy-dispatch" &
server_pid=$!                       # the server's own PID: the helper executes it in place

# A port that outlives restarts: a keeper holds it, and each start receives a copy.
python3 scripts/e2e/lib/held-port.py keep --port-file "$work/listener.port" --socket "$work/listener.sock" &
keeper_pid=$!                       # wait for listener.port before the first start
python3 scripts/e2e/lib/held-port.py exec --from "$work/listener.sock" \
  --fd-env ENVOY_LISTEN_FD --env PORT={port} -- "$work/envoy-listener" &
```

`exec [--host H | --from SOCKPATH] [--port-file F] --fd-env NAME [--env K=V]... -- CMD [ARG]...` opens a listening socket on `H:0` (default `127.0.0.1`;
an IPv6 address such as `::1` works) or, with `--from`, receives one from the keeper at `SOCKPATH`.
It puts the socket on descriptor 3, inheritable, and keeps no other copy.
It replaces `{port}` in each `--env` value and in CMD and its arguments, sets each `K=V` and `NAME=3`, writes the port and a newline to F (a temporary file in F's directory, then a rename, so a reader never sees half a number) and executes CMD in its own process: `$!` is the server's PID.
A failure before CMD runs exits 1 and names what failed on stderr; a CMD that cannot be executed exits 127 (not found) or 126, after F was written.
Either way the socket closes with the process and the port is free again.

`keep [--host H] --port-file F --socket SOCKPATH` holds one listening socket for its whole life and serves the unix socket `SOCKPATH`, answering each connection with a copy of the held socket (SCM_RIGHTS).
It writes F only once `SOCKPATH` listens, so a reader of F can start an `exec --from` at once.
Every server started from it serves the same port, and a restart cannot lose the port to another process.
It runs until killed: SIGTERM or SIGINT exits 0 and removes `SOCKPATH`; the caller's cleanup kills it.

Between two servers, a kept port still listens.
The kernel accepts a connection into the socket's queue and nothing answers it until the next server starts and accepts it.
A check that the server is down therefore sees a hang, not a refusal: poll with a timeout (`curl --max-time 2`) and take the timeout for down.

`held-port.test.ts` runs the real envoy-listener of this checkout through both commands:
it serves on the port the port file names in the helper's own PID, a competing bind is refused before the server runs, the listener holds the socket only on its own close-on-exec copy, a command that cannot run frees its port, and a keeper keeps its port, unanswered, between two listeners.
It builds the listener with `go`, so CI runs it after `setup-go`.

Every stage proof and rig takes its servers' ports this way.
[`lib/rig.sh`](#librigsh)'s `start_held`, `keep_port` and `start_kept` wrap it for the scripts that source the rig (Stage 1, `claude-backend-tmux.sh`, the docs rigs and the skill-scenarios rig).
A daemon always serves on a keeper's socket, since its `legion.yaml` must name the port before it starts.
A process that binds port 0 itself and reports what it got
— `nats-server -p -1`, a Bun fake, `kubectl port-forward :<port>` — needs no helper; the rig reads its report with `report_port`.
A port a person sets explicitly is used as given, and an occupied one fails with `address already in use`.

## lib/port-file.sh

The wait for the port file [`lib/held-port.py`](#libheld-portpy) writes, which `lib/rig.sh`'s `start_held` and `keep_port`, `envoy-session-delivery.sh`, and `packages/envoy/scripts/search-smoke.sh` share.
Sourced, never run; it needs nothing of its caller's.

```sh
. "$root/scripts/e2e/lib/port-file.sh"
read_port_file "$work/dispatch.port" "$server_pid" port || waited=$?
```

`read_port_file FILE PID VAR` polls FILE every tenth of a second while PID lives and assigns VAR the port it names.
It prints nothing, so each caller words its own failure:
it returns 0 once VAR is set, 1 when PID exits before FILE is written, and 2 after `port_file_seconds` (30).

## lib/built-from.sh

Prints what a stage proof ran, so a run can be tied to a commit after its scratch directory, and the binary in it, are gone.
`stage1-skeleton.sh`, `claude-backend-tmux.sh` and `clean-session-stop-tmux.sh` print it.

```sh
bash scripts/e2e/lib/built-from.sh "$root" "$work/legion"
# source: <commit> on <parent>                     (jj: the working copy and its parent; git: HEAD)
# legion: sha256 <hash>, stamped <commit> modified=<true|false>
```

When the working copy has changes, as in a negative control, which runs a base with the new script copied in, the source line says so.
The next line gives the sha256 of the diff, followed by its `--stat`, so the run shows what it held and not only that something changed.

- Under jj the diff is `jj diff --git`.

- Under git it is `git diff HEAD`, taken against a copy of the index in which every untracked file is added as intent-to-add.
  The copied-in script is therefore in it, and the checkout's own index is never written.
  Without jj, or outside a jj workspace, it reads git, which is what CI's checkout is.

Each binary is tied to that source by the stamp the Go toolchain writes at build time.
The stamp has two fields: `vcs.revision`, the commit the checkout's git HEAD named, and `vcs.modified`, whether the tree differed from it.
Under jj, HEAD is the working copy's first parent.
The helper fails, naming both sides, when a binary:

- carries no stamp (`-buildvcs=false`, or built outside a checkout);

- was stamped with a commit that is not the source's;

- has a modified flag that disagrees with the tree now.

The stamp does not hash a changed tree, so an edit made after the build to a tree that was already changed goes unseen.
Every caller runs the helper right after its build.

## lib/pack-plugin.sh

Packs one of this checkout's two plugins, `@sjawhar/pi-envoy` (`packages/pi-envoy`) or `@sjawhar/pi-legion` (`packages/pi-legion`), the way the release packs it, and prints the tarball's path:
what `npm pack` ships (`package.json` `files`:
`dist/` with the one bundle and the prepack's `dist/skills`, the Legion plugin's `agents/`, and the packed manifest).
Every script that installs a branch-built plugin packs through it:
[`lib/install-plugin-profile.sh`](#libinstall-plugin-profilesh), which `claude-backend-tmux.sh`, the operator walkthrough's `record-casts.sh` and the skill-scenario rig (`packages/pi-legion/scripts/skill-scenarios/rig.sh`) call.
The worker image packs on its own, as the release does:
`packages/daemon/docker/worker.Dockerfile`'s two plugin `RUN`s each rewrite `omp.extensions` with `jq` and run `bun pm pack`, and the prepack (`scripts/pi-plugin-prepack.sh`) refuses to pack any other `omp.extensions`, which holds all of them to the same manifest.

```sh
bun install --frozen-lockfile     # once, at the workspace root: it writes each package's node_modules and the root's node_modules/.bun store they link into
envoy=$(scripts/e2e/lib/pack-plugin.sh pi-envoy "$work/pack/pi-envoy")
legion=$(scripts/e2e/lib/pack-plugin.sh pi-legion "$work/pack/pi-legion")
```

The first argument is the package's directory under `packages/`, `pi-envoy` or `pi-legion`;
any other is refused, since the other workspace packages are not plugins.
`<out dir>` is created when missing, and refused inside the checkout (jj would snapshot the tarball) or when it already holds a `.tgz`.
A checkout without the root's `node_modules` or the package's own, the two `bun install --frozen-lockfile` at the checkout's root writes, is refused with exit 2 before anything is staged, naming the missing directory and that install as the remedy:
the prepack's build would otherwise fail on each import it cannot resolve.
Stdout is exactly one line, the tarball's path; every step's own output goes to stderr.

The steps are the release's, run in a staged copy of the checkout under the run's `mktemp -d` directory, never in the checkout itself:
a test of this checkout that reads the committed manifest while a pack runs beside it (`bun test --parallel`, where a skill-scenario rig row builds a profile from this checkout) would otherwise read the rewrite, as `packages/pi-legion/src/daemon-api-version.test.ts` did in two merge groups.

1. stage the package: its own files copied with their modes (the prepack takes group and other write from what it ships), its `node_modules` linked, its `dist/` left out, and every other top-level entry of the checkout and every other package a symlink to the checkout's, so the prepack's `../../scripts`, its `skills/` and the bundle's `@legion/*` imports resolve as they do in the checkout (this script's own need: the checkout is read, never written);

2. rewrite the staged manifest's `omp.extensions` to `["dist/<entry>.js"]` with `jq`, where `extensions/<entry>.ts` is the committed manifest's one entry, and for `pi-legion` its `legion.daemonApiVersion` to the tree's contract (`scripts/daemon-contract.sh`) (`.github/workflows/release.yaml`'s `pi_envoy_build` and `pi_legion_build` jobs, "Point extensions at the packed bundle", and the `jq '.omp.extensions = …'` line of `packages/daemon/docker/worker.Dockerfile`'s plugin `RUN` for that package);

3. `bun pm pack --destination <out dir>` in the staged copy, whose `prepack` builds the copy's `dist/` (the release's "Pack extension" step, `scripts/pi-plugin-prepack.sh`);
   the bundle inlines `package.json`, so it is built while the staged manifest names the packed bundle, as the release builds it.

Each step cites its source by what it runs, never by line number: the lines move with every edit above them.
The release's version bump (its "Set release version" step) is not a step: the tarball carries the checkout's own version.

The tarball holds the files, modes, manifest, notices and skills an in-place pack makes, and the bundles' code is the same.
Only bun's source-path comments above each inlined module differ: bun writes them from the stage to the module's real path, so they name the checkout by its absolute path.
The stage is removed on every way out, `SIGHUP`/`SIGINT`/`SIGTERM` included (each routed through `exit`), and the script ignores SIGPIPE, so this holds when whoever read its stderr has gone too.
The run's exit status is the pack's own: a stage the script cannot remove leaves a message on stderr and does not change it.
A staging step that fails (the stage's `mkdir`, an `ln` or a `cp`) first lists the stage and its `packages/` on stderr with `ls -la`, or prints the error of an `ls` that cannot list one;
the run still ends with that step's own status, and the stage is removed as on every other way out.
Nothing is written inside the checkout, so `jj status` is as it was before the run, and two runs in one checkout need no lock.
`packages/pi-legion/scripts/prepack.test.ts`'s row "packs from a copy" holds the checkout's manifest to its bytes and its change time across a pack.
Its row "refuses a checkout missing the root's or the package's node_modules" holds the refusal to its exit status and its words, and to nothing staged.

## lib/install-plugin-profile.sh

Installs one of this checkout's two plugins, `@sjawhar/pi-envoy` or `@sjawhar/pi-legion`, into a named OMP profile, packed the way the release packs it, so a stage proof runs the branch-built plugins and the user's own profiles are never touched.
A Legion pane needs both — the daemon's boot gate refuses `pi-legion` without `pi-envoy` — so every stage calls it twice, with a `--dest` of its own each time.

```sh
bun install --frozen-lockfile     # once, at the workspace root: it writes each package's node_modules and the root's node_modules/.bun store they link into
. scripts/e2e/lib/omp-home.sh && make_omp_home "$work/omp-home"
envoy_manifest=$(scripts/e2e/lib/install-plugin-profile.sh --package pi-envoy --profile legion-e2e-$$ --home "$work/omp-home" --dest "$work/pi-envoy")
manifest=$(scripts/e2e/lib/install-plugin-profile.sh --package pi-legion --profile legion-e2e-$$ --home "$work/omp-home" --dest "$work/pi-legion")
# → $work/omp-home/.omp/profiles/legion-e2e-<pid>/plugins/node_modules/@sjawhar/pi-envoy/package.json
# → $work/omp-home/.omp/profiles/legion-e2e-<pid>/plugins/node_modules/@sjawhar/pi-legion/package.json
```

Each item below names a flag, then what it means.

- `--package <pi-envoy|pi-legion>`

  the plugin to install, by its directory under `packages/`; any other value is refused, since the other workspace packages are not plugins.
  The listing below is checked by that package's npm name.

- `--profile <name>`

  the OMP profile to install into (`OMP_PROFILE=<name>`).
  Refused when OMP would read it as its default profile — empty, all whitespace, or `default` — since that is the profile every plain `omp` uses.
  Any other name goes to OMP as given, and OMP refuses one it cannot use.

- `--home <dir>`

  the `HOME` Oh My Pi runs under for the profile, which is then `<dir>/.omp/profiles/<name>`: the run's own home from [`make_omp_home`](#libomp-homesh).
  Refused when it is the caller's own `HOME`, when `HOME` is unset or empty (it could not be compared), and when `<dir>/.omp` does not exist.

- `--dest <dir>`

  where the tarball is unpacked.
  `omp plugin install` links this directory into the profile rather than copying it, so it **is** the installed plugin and must outlive the run.
  Refused inside the checkout (jj would snapshot it, symlinks resolved first) and when it exists and is not an empty directory (an unpack over an earlier build would keep that build's stale files).

- `--omp <mise tool spec>`

  optional: the Oh My Pi build steps 2 and 3 run (`github:cybermonklabs/oh-my-pi@<version>`), `.omp-pin`'s by default.
  Refused when empty.

- `--omp-path <binary>`

  optional: the Oh My Pi binary steps 2 and 3 run in place of a build, an absolute path to an executable file, run by its real path with no `mise` call at all, as the daemon runs `LEGION_OMP_PATH` (`ResolveInvocation`, `packages/daemon/internal/omplaunch`).
  [`claude-backend-tmux.sh`](#claude-backend-tmuxsh) passes `LEGION_OMP_PATH` here where it is set, as a Legion issue pod sets it to its own Oh My Pi: mise has no build of the pin there, and an install would download one for these two steps alone.
  Refused when empty, beside `--omp`, when it is not an absolute path, and when it is not an executable file.

The first four flags are required; each refusal names its flag and exits 2.
Stdout is exactly one line, the installed manifest's path as `HOME=<home> OMP_PROFILE=<name> omp plugin list --json` reports the plugin;
for `pi-legion` that is the manifest the daemon's contract gate reads under the same profile (`pluginManifestPath`, `packages/daemon/internal/daemon/bootgate.go`).
Every step's own output goes to stderr.

The plugin is packed by [`lib/pack-plugin.sh`](#libpack-pluginsh), the release's pack steps run in a staged copy of the checkout, into the run's `mktemp -d` directory (never beside `package.json`, so an interrupted run strands no `.tgz` in the checkout).
Then:

1. unpack the tarball into `<dir>` (`worker.Dockerfile`'s `mkdir -p /out/<package>` and `tar xzf ./*.tgz -C /out/<package> --strip-components=1`);

2. `OMP_PROFILE=<name> omp plugin install <dir>` (`worker.Dockerfile`'s `omp plugin install /opt/legion/<package>`);

3. `OMP_PROFILE=<name> omp plugin list --json` must show the package, by its npm name, at the tarball's version, enabled, and resolving to `<dir>`.

Steps 2 and 3 run the binary `--omp-path` names, else the Oh My Pi `--omp` names, else the one the daemon pins (`.omp-pin`), under `HOME=<home>`, from `<dir>`, as the daemon runs it:
the binary by its real path, or the build's own `bin/omp` by its absolute path (`mise where <pin>`) under `mise x <pin> --`, never an `omp` looked up on the caller's `PATH`.
An operator's wrapper there (the devbox's `~/.dotfiles/shims/omp`) reads its own files from `HOME`, which is the run's, and its own setup could rewrite the profile.

Each step cites its source by what it runs, never by line number: the lines move with every edit above them.

The script creates the profile and `<dir>` and removes neither;
the caller does, with its work directory, which holds both (the profile holds `plugins/` — the link and `omp-plugins.lock.json` — and OMP's `logs/`).

### The natives download

OMP's native module (`pi_natives.linux-x64-modern.node` or `…-baseline.node`, the one the CPU selects, 125 MiB at the pin;
builds before 18.11.0 wrote every variant they embed, about twice that) lives in `$HOME/.omp/natives/<omp version>-<digest prefix>/` (the version and the first 12 hexadecimal digits of the embedded addons' digest), and every profile under that `HOME` shares it; a profile has no natives of its own.
`getNativesDir` (`@oh-my-pi/pi-natives/native/natives-dir.js`) takes the first of `PI_NATIVES_DIR`, `$OMP_DOWNLOAD_ROOT/natives`, `$XDG_CACHE_HOME/omp/natives` when `$XDG_CACHE_HOME/omp` exists, and `natives/` under `OMP_CONFIG_ROOT`, else under `$HOME/$PI_CONFIG_DIR` (`$HOME/.omp` when it is unset); the pinned build reads all of them, and none of `PI_NATIVES_DIR`, `OMP_DOWNLOAD_ROOT` and `OMP_CONFIG_ROOT` is set by any Legion process.
OMP writes it on its first run under a `HOME` that has not run this OMP version, and in this script that run is `omp plugin install`.
The run's own home links `.omp/natives` to the operator's ([`lib/omp-home.sh`](#libomp-homesh)), so a fresh CI runner, a container, or a newly bumped OMP pin pays that once, into the operator's cache;
on a box where the pinned OMP has already run, a fresh profile pays nothing.
Measured on the devbox with OMP 18.2.2: build, pack, install and verify took 2 s into a new profile, the profile got no `natives/` directory, and `~/.omp/natives/18.2.2/` was untouched.

## lib/model-gateway-url.sh

Prints `LEGION_E2E_MODEL_GATEWAY_URL`, the model gateway's Anthropic endpoint, once it is one a stage proof can use.
[`lib/install-model-gateway.sh`](#libinstall-model-gatewaysh) reads the variable through it.
The repository carries no default: the operator sets it to the `baseUrl` of the `anthropic` provider in their own gateway route (`~/.omp/agent/models.yml`).

```sh
gateway=$(bash scripts/e2e/lib/model-gateway-url.sh)
```

The URL is written into an Oh My Pi `models.yml` as one plain YAML scalar, so the helper exits 1 when the variable is unset, holds a character other than letters, digits and `:/._~-`, ends in a colon (which YAML reads as a mapping key), or is not an `https://` URL.
Its refusal names the variable on stderr and never prints the value, which names production infrastructure;
the scripts that use it print that the route comes from the variable, not the URL.

## lib/install-model-gateway.sh

Routes a named OMP profile's model turns to the Hawk model gateway (middleman) on the operator's own hawk login, the route a devbox's agent sessions use when it is configured for the gateway (`~/.omp/agent/models.yml`:
`X-Api-Key: !hawk-token`), so the tmux stage proofs' panes reach Anthropic with no provider key.

```sh
export LEGION_E2E_MODEL_GATEWAY_URL=<gateway>/anthropic
key_command=$(bash scripts/e2e/lib/install-model-gateway.sh --profile legion-e2e-$$ --home "$work/omp-home" --dest "$work/model-gateway" --cache-dir "$work/model-gateway-cache")
# → $work/model-gateway/hawk-token
```

`LEGION_E2E_MODEL_GATEWAY_URL` is required:
the gateway's Anthropic endpoint, the one `hawk-token`'s default `HAWK_API_URL` mints keys for, read through [`lib/model-gateway-url.sh`](#libmodel-gateway-urlsh).

Each item below names a flag, then what it means.

- `--profile <name>`

  the OMP profile to route.
  Refused when OMP would read it as its default profile (empty, all whitespace, or `default`), and when its `agent/models.yml` or `agent/config.yml` already exists.

- `--home <dir>`

  the `HOME` Oh My Pi runs under for the profile, whose files then go under `<dir>/.omp/profiles/<name>/agent`:
  the run's own home from [`make_omp_home`](#libomp-homesh).
  Refused when it is the caller's own `HOME`, when `HOME` is unset or empty (it could not be compared), and when `<dir>/.omp` does not exist.

- `--dest <dir>`

  where the key command and its log are written; created `0700`.
  Refused when it exists and is not an empty directory, and when its path holds a character other than letters, digits, `/`, `.`, `_` or `-`, since it is written into YAML as one `!command` word.

- `--cache-dir <dir>`

  where the key command keeps the key it minted; created `0700`.
  Refused when it exists and is not an empty directory, so a key left there is never served.
  A private directory of the run, never its evidence: the key is a live gateway credential.

It writes `<dir>/hawk-token`, the key command:
`hawk-token` (resolved on `PATH`) run under the caller's `HOME`, `DBUS_SESSION_BUS_ADDRESS` and XDG base directories (a variable the caller has unset is unset for it), for that one command.
It appends one line per invocation, one per mint, one per call that got no key and why, and `hawk-token`'s own stderr to `<dir>/hawk-token.log`, and one line per call and its outcome to `<dir>/hawk-token.calls` ([`lib/model-gateway-unserved.sh`](#libmodel-gateway-unservedsh) reads it); stdout carries the key alone.
The profile's `agent/models.yml` points the `anthropic` provider at `LEGION_E2E_MODEL_GATEWAY_URL` with `apiKey` and `X-Api-Key` both `!exec <dir>/hawk-token` (Oh My Pi runs a `!command` through `/bin/sh -c`, and `exec` makes the key command the process it started, so the call's clock starts when Oh My Pi started it), and its `agent/config.yml` pins every model role, the roles Legion's task agents name included, to `anthropic/claude-opus-4-8`, sets `enabledModels: [anthropic/*]`, disables `amazon-bedrock`, `bedrock-mantle`, `google`, `ollama`, `llama.cpp` and `lm-studio`, and sets `startup.setupWizard: false`, so Oh My Pi opens no setup wizard in the fresh profile, whatever setup version its build counts to.
Stdout is the key command's path.

A pane cannot run `hawk-token` itself, which is why the command, and only it, gets the operator's environment.
Measured in a Go pane at `f1749048` whose profile named `!hawk-token` directly, by running `hawk-token` under that OMP process's exact environment: it fails on mise (`No version is
set for shim: uv`), because the pane's `XDG_CONFIG_HOME` is the daemon's own (LEGION-206 P1) and mise's global config is not there;
with the operator's XDG directories it fails on the login (`no
usable hawk login`), because the pane carries no `DBUS_SESSION_BUS_ADDRESS`, the only address the keyring client reads (`jeepney/bus.py`, `find_session_bus`); with both it mints.
A pane's `HOME` is the run's own ([`lib/omp-home.sh`](#libomp-homesh)), where neither mise's global config nor the hawk login is, so the command gets the operator's `HOME` too.
Panes run as the operator's uid and can reach `/run/user/<uid>/bus` anyway, so the command gains nothing a pane lacks, and every pane's environment stays as it is.

Oh My Pi falls back from a failing provider without a word, so the profile leaves it nowhere to fall.
In that same pane, OMP logged `model-config: !command value resolution failed` and answered from `amazon-bedrock/us.anthropic.claude-opus-4-8` on the devbox's instance role, and an earlier retro's scout subagent ran on Bedrock's `openai.gpt-oss-120b`.
`enabledModels` holds each session's own model to `anthropic`: a pane whose key command fails refuses to start (`No model
available matching enabledModels (anthropic/*) with usable credentials`), and the claim fails its launch budget.
Subagents and retries choose from every enabled provider rather than that list (OMP's `resolveModelOverride` reads `getAvailable()`), so every provider a pane can use without the gateway is disabled:
in a pane's environment with `GEMINI_API_KEY` set, `omp models` lists `amazon-bedrock`, `bedrock-mantle`, `google` and `anthropic` when the file sets only the default role, and `anthropic` alone with the file as written;
the three local servers are ones OMP uses with no key.
Every role is the one model because the gateway answers `claude-haiku-4-5`, the model OMP gave that scout once Bedrock failed it, with `404 model not found`.

Its first mint is the preflight, before any pane exists.
It exits 1 naming the cause when `hawk-token`, `flock` or `timeout` is not on `PATH`, when `DBUS_SESSION_BUS_ADDRESS` is unset, when `lib/model-gateway-url.sh` refuses `LEGION_E2E_MODEL_GATEWAY_URL`, when the keyring is locked (`the operator's keyring is locked, so hawk-token cannot read the hawk login: unlock it (the
unlock-keyring skill) and rerun`), when the key command gets no key (quoting its own reason:
the outcome and `hawk-token`'s last stderr line), and when `hawk-token` prints anything but one JWT; an argument refusal exits 2.
The installer runs that one call with `--preflight`, which exempts it from the key command's deadline (below):
on a machine where `hawk-token` has never run, its first-run build takes about a minute in the foreground, and it happens here rather than inside a pane's ten-second `!command`.
The key is never printed.

The key command mints once and keeps the key in `<cache-dir>/hawk-token.key` (`0600`) until 300 seconds before its JWT `exp`, or for 300 seconds when the key has none.
Each `hawk-token` run reads the hawk login from the keyring over the session bus, and the devbox's keyring daemon died serving such a read at 09:33Z on 2026-09-24, relocking the keyring mid-run.
A run invoked the command 29 times, once per pane launch plus the preflight, and each was a mint before the cache.
Every call inside the window gets the kept key.
A key the gateway refuses before then is not re-minted: the proof's model turns fail, loudly, which is right for a proof.
(A call's parent is a helper the Oh My Pi process starts for each call, on 18.2.9 a child of the agent's own `omp`, so the record names the agent by the Legion pane's role and generation instead.)

One call mints at a time: a wave of agents that starts as the kept key expires calls the command at once, and concurrent mints on a loaded devbox run past `hawk-token`'s 9000 ms budget.
A call that finds no kept key takes an `flock` on `<cache-dir>/hawk-token.key.lock`, looks at the cache again, and mints only when the key is still missing;
every other call waits on the lock and serves the key the holder kept.
The mint runs with the lock's descriptor closed, since `hawk-token` can start a detached refresh that would otherwise hold the lock for minutes.

Oh My Pi kills a `!command` 10 s after it starts it, so every call but the preflight gives up at 9500 ms of a clock that starts with its own process (under load bash can take half a second to reach its first line), whether it is waiting on the lock or minting under `timeout`, and logs why.
A waiter that takes the lock with under 2000 ms left starts no mint:
the fastest mint measured on the devbox took 2006 ms, and each attempt is another keyring read.
A waiter's wait is bounded by one mint, since it started no earlier than the call it waits on, so a wave served by a mint that succeeds is served inside every caller's ten seconds.

Every agent's call appends one tab-separated line to `<dir>/hawk-token.calls`, and to the caller's `MODEL_GATEWAY_CALLS_FILE` when its environment names one:
the time, the caller's pid, the directory Oh My Pi ran it in, the agent, the outcome, and a detail.
The fields, and the values the agent and outcome take, are stated once, in the header of [`lib/model-gateway-unserved.sh`](#libmodel-gateway-unservedsh), the file that reads them.
The installer's preflight is no agent's and is left out;
a call that gets no key also says why on stderr, which is where the installer reads the preflight's reason.
The key command tells a spent budget from a refused login only by `hawk-token`'s own sentence (`in <spent> ms of a <budget> ms
budget`, spent at least the budget), since the wrapper exits 1 either way;
a `hawk-token` that words it otherwise has a spent budget recorded as `failed`, never as a starve.
A harness that gives each agent its own file can judge one run from that run's directory alone.

The script creates the profile's two files, `<dir>` and `<cache-dir>`, and removes none of them; the caller does, with its work directory and `<cache-dir>`.

## lib/install-key-file-model-route.sh

Routes a named OMP profile's model turns straight to a model endpoint, Anthropic's own unless `--base-url` names another, keyed from a local file:
the key-file alternative to [`lib/install-model-gateway.sh`](#libinstall-model-gatewaysh)'s Hawk route, for a devbox that has no Hawk gateway at all.
Mirrors the model-route pattern in [`deploy/kubernetes/operator-route/models-key-file.yml`](../../deploy/kubernetes/operator-route/models-key-file.yml):
an operator-supplied key, read fresh on every call, never minted and never written into the tree.

```sh
scripts/e2e/lib/install-key-file-model-route.sh --profile <name> --home <dir> --dest <dir> --key-dir <dir> --key-file <file> [--base-url <url>]
# → <key-dir>/anthropic-key
```

`--base-url` (default `https://api.anthropic.com`, so a caller that names none gets Anthropic's own endpoint) is the `anthropic` provider's `baseUrl`:
an Anthropic-compatible model gateway (a LiteLLM proxy, say) whose gateway key `--key-file` holds, as [`claude-backend-tmux.sh`](#claude-backend-tmuxsh) passes `LEGION_E2E_MODEL_BASE_URL`.
It must be an `http://` or `https://` URL of letters, digits and `:/._~-` alone, so no user or password, ending in neither a colon nor a slash, refused otherwise ([`lib/model-endpoint.sh`](#libmodel-endpointsh)'s `model_base_url_refusal`).

`--key-file` names a file holding the plaintext key that endpoint takes, alone (one line;
a trailing newline is read past), refused unless it is a regular file only its owner can read (no group or other permission bit)
— checked once, here, before any pane exists, never read beyond that check, so a key a caller rotates mid-run takes effect on the very next call with no restart.

`--dest` and `--key-dir` must be different directories (refused otherwise), and the caller gives them different lifetimes.
`--dest` gets only the call record (`<dest>/anthropic-key.log`, `<dest>/anthropic-key.calls`), which carries no secret and is what a stage proof keeps as evidence after every outcome.
`--key-dir` gets the key command itself (`<key-dir>/anthropic-key`):
a plain file read, with `--key-file`'s resolved path baked into it, so anyone holding that script can read the key for as long as `--key-file`'s path still holds one
— the caller must give `--key-dir` a path its own cleanup removes unconditionally, on every exit, not the evidence directory or a workspace a failing run keeps for debugging, the same rule [`lib/install-model-gateway.sh`](#libinstall-model-gatewaysh)'s `--cache-dir` already follows for its own minted token file.
Unlike `hawk-token` there is nothing to mint and no login to lose to a relocked keyring, so there is no cache and no budget:
every call is a plain, fast file read, `served` or `failed` (there is no `timeout` or `killed` here, since nothing is minted or waited on).
It appends one tab-separated line per call to `<dest>/anthropic-key.calls`, and to the caller's `MODEL_GATEWAY_CALLS_FILE` when its environment names one, in exactly the record shape [`lib/model-gateway-unserved.sh`](#libmodel-gateway-unservedsh) reads
— the installer's preflight (`--preflight`) is no agent's and is left out, the same rule `hawk-token`'s own key command follows.
The profile's `agent/models.yml` points the `anthropic` provider at `--base-url` with `apiKey` and `X-Api-Key` both `!exec <key-dir>/anthropic-key`, and its `agent/config.yml` pins every model role to `anthropic/claude-opus-4-8` and disables every other provider a pane could reach without the key file, the same shape [`lib/install-model-gateway.sh`](#libinstall-model-gatewaysh) writes, `startup.setupWizard: false` included.

The script creates the profile's two directories, `<dest>` and `<key-dir>`, and removes neither;
the caller does, with its work directory, `<key-dir>` unconditionally and `<dest>` only when it keeps no evidence.

## lib/model-endpoint.sh

The model endpoint a Claude Code backend proof's key file is for, sourced by [`claude-backend-tmux.sh`](#claude-backend-tmuxsh), whose own `note` and `fail` it calls, by [`lib/install-key-file-model-route.sh`](#libinstall-key-file-model-routesh), and by [`nats-callout-sessions.sh`](#nats-callout-sessionssh), which also holds Codex's route to its key with `responses_key_preflight`.
`anthropic_base_url` is Anthropic's own endpoint, the one a run with no `LEGION_E2E_MODEL_BASE_URL` calls.
`model_base_url_refusal URL` prints why `URL` cannot be a model base URL, and nothing when it can:
an `http://` or `https://` URL of letters, digits and `:/._~-` alone (so it carries no user or password, and stays a plain YAML scalar), ending in neither a colon nor a slash.

`model_key_preflight BASE KEY HEADER WHAT` holds the endpoint `BASE` (Anthropic's own when empty) to the key in `KEY`, the run's 0600 copy of the key file `WHAT` names:
`GET /v1/models` with the key must answer 200, or the run fails naming the endpoint and the code.
With `BASE` named it also asks `GET /v1/models` with no key, which must not answer 200 (an endpoint that serves a caller with no key proves nothing about the key;
the code a refusal gave is noted), and `GET /key/info` with the key (a LiteLLM proxy serves key management at its root, not under `/v1`), whose `key_alias` (the proxy's non-secret name for the key, at the top level or under `info`) is noted as `the model key is <alias>`, or that the endpoint names no alias, never failing on it.
Every call sends `anthropic-version: 2023-06-01`;
the key reaches curl in `HEADER`, a 0600 header file removed before it returns (the callers' cleanup removes it too, after a `fail`), never an argv, and neither the key nor a response body is printed.

`responses_key_preflight BASE KEY HEADER WHAT MODEL` holds an OpenAI Responses-compatible endpoint `BASE` (a Codex model provider's `base_url`, its `/v1` included) to the key in `KEY` the same way, sent as a bearer:
`GET /models` with the key must answer 200 and list `MODEL`, and `GET /models` with no key must not answer 200.

## lib/codex-host.sh

The Codex CLI sessions of [`nats-callout-sessions.sh`](#nats-callout-sessionssh), which sources it; it keeps the Codex sessions' lifecycle, and the script keeps the checks and the one table of how each session is told its credential and what each control changes (`told`, `withholds`, `manifest_drops`), which it reads.
`codex_pack` builds and packs the Codex plugin as the release does (`scripts/build.ts --codex-out`, `bun pm pack`) into a marketplace of the run's own, takes the control's variables out of its manifest's `env_vars`, and in the default mode compiles the stand-in `codex` (`packages/pi-envoy/scripts/role-takeover/codex-client.ts`).
`codex_start` starts each Codex session and makes its first prompt: under the stand-in in the default mode, and as the pinned Codex CLI in a tmux server of its own with `--real-hosts`.
`codex_stop` keeps each real Codex's terminal in the evidence and quits it, and `codex_clean` keeps the stand-in transcripts and removes the real sessions' Codex homes and sockets.
Sourced, never run: it defines functions and starts nothing of its own.

## lib/model-gateway-unserved.sh

Says whether the key command [`lib/install-model-gateway.sh`](#libinstall-model-gatewaysh) or [`lib/install-key-file-model-route.sh`](#libinstall-key-file-model-routesh) wrote left an agent without a key, and why.
Oh My Pi answers a call that gets no key in one of two ways, and neither says why the key was missing, so the run itself cannot say why it never got a model turn.
A provider with no key at all gets `No API key found for anthropic.` and exit 1 (and for `omp -p` on 18.2.9 no session file at all).
A key command (`!exec …`, as both installers write it) that prints nothing is run again three times, about 30 s apart, and the call then exits 1 after about 105 s with `The apiKey command for provider anthropic produced no key`: measured on 2026-11-19 on `18.18.6-sami.20261119-162325` and on `18.18.6-sami.20261117-013345`, which behave the same.

```sh
bash scripts/e2e/lib/model-gateway-unserved.sh --record "$run/model-gateway-calls"                                # a scorer: one agent run
bash scripts/e2e/lib/model-gateway-unserved.sh --notes "$evidence/model-gateway" "$check_started" "$check"  # a failed stage proof's EXIT trap
bash scripts/e2e/lib/model-gateway-unserved.sh --fresh "$evidence"                                         # a stage proof's setup
```

An agent is a working directory and an agent field together, so a relaunched pane, with its new generation, is a new agent.
An agent's last call decides whether it went without a key: Oh My Pi retries a failed key command 30 s later and after a 401.

`--record` scores one agent run from the `MODEL_GATEWAY_CALLS_FILE` a harness named in that agent's environment:
a file of the run's own, which does not exist before the run, so every line in it is that agent's.
The skill-scenario rig runs one `omp -p` per run, which keeps its key for the life of the process, so a starved run has no model turn and the record agrees with the outcome.
It exits 0 when the last call was served or the file holds none (no file included), `75` (`STARVED, not scored`:
rerun it) when that call ran out of time or had its mint killed, and `77` (`KEY FAILED, not scored`) when the mint failed otherwise, which a rerun does not fix.
A run from a checkout whose key command predates the record carries the same signal without the reason: no session file at all.

`--notes` is a stage proof's diagnostic:
the `EXIT` trap runs it once it has decided the run failed, guarded so that it never changes the exit status, and not after a hangup, an interrupt or a termination (129, 130, 143), which stopped the run rather than failed it;
a child a signal killed is a failure and still gets them.
It prints, after the check's own failure, each agent that could have failed the check for want of a key: when it last got none, from where, and why.

- **An agent whose last call got no key is still without one.**
  It is listed whenever that call came, marked when it came before the check began: it had no key when the check asked it.

- **An agent served again after its last starve recovered.**
  It is listed, with when it was first served again, when that starve came at or after `<since>` less 30 s.
  The 30 s is the wait Oh My Pi keeps before it runs a failed key command again (`COMMAND_FAILURE_RETRY_MS`, 30 s in the Oh My Pi `.omp-pin` names):
  a request inside it fails with no key and runs no command, so it leaves no line, and a check's first calls can fail on a starve from just before the check began.

- **An agent served again before that window** held a key through the whole check, and is left out.

A person then sees whether starvation could explain the failure.

`--fresh` is the refusal a proof can make first, before it writes anything into its evidence directory or sets any trap, when the operator's evidence directory exists and is not empty, or cannot be listed:
whatever it holds is an earlier run's, whether or not that run got as far as its key command, and this run must neither overwrite it nor read it as its own.
An absent directory, or an empty one it can list (every default), passes.

Every form exits 2 on an argument refusal (a `--record` in a directory that does not exist included), and `--record` and `--notes` 1 on a record line they cannot read.

## lib/transcript.sh

The stage proof's transcript.
`claude-backend-tmux.sh`, `shared-clone-kind.sh`, `cache-remake-kind.sh` and `issue-pod-start-kind.sh` use it for their transcripts.

```sh
. "$root/scripts/e2e/lib/transcript.sh"     # sourced, never run
transcript_to "$evidence/transcript.log"
```

`transcript_to FILE` sends the calling shell's stdout and stderr to `FILE` as well as to whatever read stdout before.
It does this through a `tee` that ignores the signals a driver traps and SIGPIPE.
It opens `FILE` for append in the calling shell first, and returns that open's failure, which names `FILE`, before it moves either stream:
the `tee` opens `FILE` in a process of its own, whose failure no caller sees, so a run under `set -e` that could not open its transcript would otherwise go on to its PASS with none.

- A signal to the process group, a reader that goes first (a supervised launcher's own `tee`, stopped with the run), or a full disk under `FILE` each cost `tee` at most the outputs they break.
  The driver and its cleanup never fail on a write.
  Without it, a group TERM after the reader had gone would end a driver with a TERM trap before its `EXIT` trap ran:
  bash writes its `Terminated` notice for the interrupted command to the dead pipe first.

- GNU `tee` stops once every output has failed and never reopens one.
  `/dev/null`, an output that never fails, is what keeps it draining once both the reader and `FILE` have failed.

- busybox `tee` keeps writing every output and reports errors at EOF, so it picks `FILE` up again once its disk has room.
  It rejects `-p`, which is why the trap, not `-p`, carries SIGPIPE.

- The `tee` must outlive the run's sweeps, which end every process that carries the run's mark ([`marked_processes`](#libprocess-treesh)).
  A caller marks its run (`export LEGION_E2E_RUN=$work`) after `transcript_to`, so the `tee`, which takes the caller's environment as it stands at the call, carries no mark, whatever `FILE` and the caller's working directory are.

`lib/transcript.test.ts` (`bun test scripts/e2e/lib`) sources the helper under `set -euo pipefail` and runs two lines after it, one on standard output and one on standard error:
a file it can open takes both, which still reach the reader, and a file whose directory does not exist, or a directory in its place, ends the run before its line on standard output, naming the file.

## lib/run-verdict.sh

A proof's last line, and the mark it rests on: the one rule for every script here whose `EXIT` trap prints PASS.
Sourced by each of them, never run.
Every other `EXIT` trap here that prints a verdict prints FAIL only, from a mark of its own, and its script does not source the lib.
[`lib/live-daemon-proof.sh`](#liblive-daemon-proofsh) and [`lib/two-builds.sh`](#libtwo-buildssh) source it for the proofs that make their runs, and `burstable-kind.sh`, `controller-sweep-kind.sh`, `share-volumes-kind.sh`, `shared-clone-kind.sh`, `cache-remake-kind.sh`, `issue-pod-start-kind.sh`, `dispatch-claimant-delivery.sh`, `dispatch-served-addresses.sh`, `verification-results.sh`, `plan-pointer-drive.sh`, `dispatch-session-settings.sh`, `clean-session-stop-tmux.sh`, `envoy-session-states.sh`, `hook-prompt-two-builds.sh` and `tar-pin.sh` source it themselves.

```sh
. "$root/scripts/e2e/lib/run-verdict.sh"     # sourced, never run
cleanup() {
  local status=$?
  …                                          # the teardown
  run_verdict "$status" "<label>: PASS in …" "<label>: FAIL at $check after …"
}
trap cleanup EXIT
…                                            # the checks
run_end                                      # the statement after the last check
```

bash runs the `EXIT` trap of a shell that a signal ends (a closed pane's `HUP`, a Ctrl-C's `INT` or `timeout`'s `TERM`, none of them trapped) with `$?` at the status of the last command it finished, which is often 0.
A trap that reads the status alone then prints PASS for a run that never reached its last check.
So a run passes only when it also reached its end:
the script calls `run_end` as the statement after its last check, nothing else sets the mark, and nothing but the shell's end runs after it.
Past each `fi` of an `if` around it and each `else` branch, which does not run after it, the next line of code is none, the `)` that ends the subshell it runs in, or an `exit 0`.
Or it is the closing brace of a function, and then every call of that function, in the script and in each script that sources it, stands alone on its line and is held to the same rule in its own shell, as `live_daemon_proof` and `busy-relaunch-delivery.sh`'s `negative_control` are.
A run a signal ends never reaches that statement, so the mark alone keeps it from passing.

The lib sets no signal trap, and a script needs none for this rule.
bash runs a trapped signal's handler only once the foreground command returns, and a proof runs its driver in the foreground for up to an hour, so a trap would make a killed proof wait for its driver:
measured in a Legion pod, a `TERM` trap held a shell's exit for 6069 ms behind a 6 s `sleep`, against 1217 ms with no trap.
`dispatch-claimant-delivery.sh`, `dispatch-served-addresses.sh`, `verification-results.sh`, `plan-pointer-drive.sh`, `clean-session-stop-tmux.sh`, `envoy-session-states.sh`, `dispatch-session-settings.sh` and [`lib/two-builds.sh`](#libtwo-buildssh) trap `INT` and `TERM` for their own teardown, and pass the signal's status (130, 143) to `run_verdict`:
`dispatch-session-settings.sh` traps each to an `exit` with that status, which its `EXIT` trap reads, and the other seven trap each to their teardown with it.
A `HUP`, which none of them traps, reaches their `EXIT` trap as status 0 and reads FAIL by the mark.
`dispatch-session-settings.sh` starts each process it stops in a process group of its own, so in an issue pod those stops hang up none of its callers ([its section](#dispatch-session-settingssh)).
Its `EXIT` trap ignores `HUP` once it starts, so a second signal does not cut its cleanup or its verdict short.

Each item below names a function, then what it does.

- `run_end`

  marks the run as having reached its end

- `run_passed STATUS`

  answers 0 when STATUS is 0 and the run reached its end: the one rule the two below read

- `run_status STATUS`

  prints STATUS, or 1 for a status of 0 the run did not reach its end with, for a teardown that keeps evidence for a failure ([`lib/kind-sandbox.sh`](#libkind-sandboxsh)'s `kind_sandbox_teardown`, `share-volumes-kind.sh`'s `release_shares`), so a killed run keeps its evidence too

- `run_verdict STATUS PASSED FAILED`

  the `EXIT` trap's last command: prints PASSED on stdout and exits 0 for a run that passed;
  prints `the run stopped before its end, by a signal or an exit of its own: its status 0 is no pass`, then FAILED, on stderr and exits 1 for a status of 0 with no mark;
  prints FAILED on stderr and exits with STATUS otherwise.
  A shell a signal ended keeps that signal's status (129, 130, 143) whatever the trap exits with:
  bash ends it with the signal once the trap returns

The mark is the shell's own variable.
A subshell starts with the value the shell had when it forked, so a run made in a subshell (`lib/live-daemon-proof.sh`'s, inside `approved-version-news.sh` and `busy-relaunch-delivery.sh`'s negative control) sets its own mark, and the script around it calls its own `run_end`.

`lib/run-verdict.test.ts` drives the real lib with a fixture proof killed by `TERM`, `INT` and `HUP` between its checks, killed in its setup, ended by an `exit 0` of its own, and run to its end, and only the last prints PASS.
It also holds every script here to the rule: no `EXIT` trap prints PASS but through `run_verdict`, a script whose trap does reaches a `run_end`, and each `run_end` stands where nothing but the shell's end follows it, read as above.
A `run_end` put last in `controller-sweep-kind.sh`'s `left()`, which the script calls after the sweep's driver and again after the negative control's, fails that row at both calls, since more of the script runs after each.
A call of `busy-relaunch-delivery.sh`'s `negative_control` with `&& note x` after it on its line fails it too, since `note x` runs after the call.
A one-line `if …; then …; fi` in an `else` branch, with more after its `fi` or not, closes its own `if`, and so does a `fi` before a comment, so the line after the outer `fi` is still read.
`lib/live-daemon-proof.test.ts` and `lib/approved-version-news-runs.test.ts` drive the real `live_daemon_proof` and the real `approved-version-news.sh --part one` over stand-ins of `go`, the `nats-server`, `python3` and the driver (`lib/live-daemon-proof-fixture.ts`), killed in their setup and in their driver by a signal to the whole process group, and run to their end.
`lib/approved-version-news-runs.test.ts` drives the script's run of both parts over the same stand-ins too, from a scratch checkout whose first commit is its base and whose next commit adds a news mark.
It also drives the script, both parts and `--control`, from a branch merged forward past main's commit that adds the marks, where the base is that commit's parent and the merge base of `HEAD` and `origin/main` carries the marks, and from histories with no base, which the script refuses.

## lib/go-tests-passed.sh

The read a live proof makes of a Go test's own result line.
Sourced, never run: it defines `go_tests_passed`, sets no variable, and needs nothing of its caller's.

```sh
. "$root/scripts/e2e/lib/go-tests-passed.sh"     # sourced, never run
missing=$(go_tests_passed "$log" TestA TestB) || fail "no --- PASS line for $missing"
```

A run of `go test`, or of a test binary built with `go test -c`, exits 0 when its `-run` pattern matches no test, and exits 0 when the test it runs calls `t.Skip`.
So a proof that read the exit status alone would pass a renamed test, or one that skipped, having proved nothing.
A proof reads the test's own line instead: `go test -v` (a test binary's `-test.v`) prints `--- PASS: <name> (<seconds>s)` at the start of the line for a top-level test, and four spaces deeper for each level of subtest.

`go_tests_passed LOG NAME...` returns 0, printing nothing, when for each NAME a line of the file LOG starts with `--- PASS: NAME (`.
Otherwise it prints on stdout one line, the NAMEs that have no such line, in the order given and separated by single spaces, and returns 1, so the caller names them in its own FAIL line.
A LOG the shell cannot open counts every NAME as missing, and the shell names the file on stderr.
Called with no NAME, it prints `go_tests_passed: name at least one test` on stderr and returns 2, since an empty list must never pass.
Called with an empty NAME, it prints `go_tests_passed: a test name is empty` on stderr and returns 2 before it reads LOG, since that NAME's line, `--- PASS:  (`, is one no run prints, yet the missing list could not name it, so it would pass any run.

The line must start with that exact text at its first column, and the text is fixed, never a pattern:

- `--- PASS: TestFooBar (` does not satisfy `TestFoo`, since the ` (` after the name is part of the text

- a subtest's line, indented four spaces for each level, satisfies no NAME, so a caller names top-level tests alone

awk's `index` matches the text, which awk reads from the environment of its one command rather than from `-v`, which reads backslash escapes in a value; grep would read a pattern.
LOG reaches awk on stdin, never as an operand: awk reads an operand of `-` as its stdin, and one of the form `name=value` as a variable to set, after which it reads its stdin, so either would read the caller's stdin in place of LOG.

[`controller-sweep-kind.sh`](#controller-sweep-kindsh) (each driver's check), `dispatch-broker.sh` (each test its mode selects), [`dispatch-served-addresses.sh`](#dispatch-served-addressessh) (its two tests) and [`lib/live-daemon-proof.sh`](#liblive-daemon-proofsh) (the `proof` check) call it.
[`lib/go-tests-passed.test.ts`](lib/go-tests-passed.test.ts) (`bun test scripts/e2e/lib`) drives the function over the log of a run whose `-run` matched no test, a skip, a longer name's line and a subtest's line, over a LOG whose path awk would read as a `name=value` assignment while stdin holds the test's line and a LOG that does not exist, and over a call that names no test and one that names an empty test, and the code of the first two callers that reads its driver's output over a stand-in driver that exits 0: `drive` taken out of its script, and the whole of `dispatch-broker.sh` over stand-ins of `go`, `psql` and `python3`.

## lib/rig.sh

The host-side helpers a stage proof sources for its rig: bounded waits, ports, the processes the run starts, and their teardown.
Stage 1 and the Claude Code backend proof source it, as do the docs site's broker and operator-walkthrough recorders and pi-legion's skill-scenario rig.
Eight of the fifteen call sites [`lib/loopback-dsn.py`](#libloopback-dsnpy) counts source it too, for [`lib/loopback-dsn.sh`](#libloopback-dsnsh)'s two helpers, which this file sources for them: six of the first seven, the eighth ([`lib/two-builds.sh`](#libtwo-buildssh)) and the twelfth, pi-legion's skill-scenario rig.
`envoy-session-delivery.sh` is the sixth: it sources `lib/loopback-dsn.sh` and [`lib/port-file.sh`](#libport-filesh) on its own, and keeps an `await_port_file` and a `keep_port` of its own.
[`lib/live-daemon-proof.sh`](#liblive-daemon-proofsh) is the ninth: it sources `lib/loopback-dsn.sh` on its own, and sources no rig.
`busy-relaunch-delivery.sh` is the tenth and `approved-version-news.sh` the eleventh: each has those helpers through `lib/live-daemon-proof.sh`, which it sources, and sources no rig.
`hook-prompt-two-builds.sh` is the thirteenth: it sources `lib/loopback-dsn.sh` on its own, and sources no rig.
`left-session-claims.sh` is the fourteenth: it has those helpers through `lib/live-daemon-proof.sh`, which it sources, and sources no rig.
`merger-queued-conflict.sh` is the fifteenth: it has those helpers through `lib/live-daemon-proof.sh`, which it sources, and sources no rig.

```sh
. "$root/scripts/e2e/lib/rig.sh"     # sourced, never run
```

The caller sets `root` (the checkout), `work` (the run's scratch directory), `evidence` (each service started by `start_process` logs to `$evidence/logs/<name>.log`) and `timeout_hook` (empty, or a function a timed-out wait runs before it fails), and defines `note` and `fail`, which exits.
A caller that sweeps, or checks that no process of its run remains, also exports `LEGION_E2E_RUN=$work` once its transcript runs, and names it in every start that clears its environment: the processes that carry that mark, or a daemon pane's `XDG_CONFIG_HOME` under `$work`, are the run's ([`marked_processes`](#libprocess-treesh)), and no process that only works under `$work` or names it on its command line is.
Stage 1 calls `real_bin_path`, `keep_port`, `start_kept` and `held_only_by`.

Each item below names a function, then what it does.

- `until_true SECONDS WHAT CMD…`

  runs CMD every half second until it succeeds.
  After SECONDS of wall time, each poll's own run included, it runs `timeout_hook` and fails naming WHAT.
  A caller that sets `until_true_deadline`, a value of `$SECONDS`, bounds every wait by the time left until it instead of by SECONDS, and still polls once at that bound: a test row's shell sets it 20 s before the row's own bound ([`lib/row-waits.ts`](#librow-waitsts)), since how soon the kernel delivers an exit or a zombie is a loaded host's; no proof sets it.
  It says what it waits for on entry and every 60 s.
  A poll that never returns would hold the wait, so callers bound their remote calls.
  A guard that writes `$evidence/pane-endpoint-violation.txt` makes the next wait abort, naming the violation

- `start_process NAME CMD…`

  starts CMD in the background, appending to NAME's log, and sets `NAME_pid`, the leader of a process group of its own (monitor mode), with its start recorded (`record_start`).
  A service that has already exited when its start is read, or is a zombie, is recorded `gone`, so `stop_pid` and `signal_group` send it nothing and say nothing, and `start_process` still succeeds, so a driver's `set -e` never ends the run there with no line saying why: `await_start` names the service's log.
  A `setsid` in front of CMD would fork, since the job already leads its group, and leave `NAME_pid` a `setsid` that exits at once; `lib/unread-proc.test.ts` holds both, and that the broker walkthrough rig (`docs/site/media/broker/rig.sh`) starts no service through one

- `start_held NAME PORT_VAR FD_ENV [--env K=V]… -- CMD…`

  starts CMD as the service NAME through [`lib/held-port.py`](#libheld-portpy) `exec`:
  a socket listening on a port the kernel chose, held from that choice until CMD serves on it, handed over as descriptor 3 with `FD_ENV=3`;
  `{port}` in an `--env` value or in CMD is its port.
  It waits, bounded, for the helper's port file and sets PORT_VAR before CMD runs; `NAME_pid` is CMD's own pid.
  A CMD that clears its environment (`env -i`) names `FD_ENV=3` itself

- `keep_port NAME PORT_VAR`

  starts the keeper NAME (`held-port.py keep`, its socket `$work/NAME.sock`), which holds one socket on a port the kernel chose for the whole run, and sets PORT_VAR once it hands out copies.
  The caller's cleanup stops it (`NAME_pid`).
  A configuration can name the port before its service starts, and a restart cannot lose it.
  Between two servers the port listens unanswered, so every poll of it carries a timeout

- `start_kept NAME KEEPER FD_ENV [--env K=V]… -- CMD…`

  starts CMD as `start_held` does, on a copy of the socket the keeper KEEPER holds (`exec --from`)

- `report_port LOG PATTERN`

  prints the port a process that bound port 0 itself reported:
  the digits right after the first match of the extended regex PATTERN in LOG (`'Listening for client connections on [^ ]*:'` for `nats-server -p -1`).
  It fails while no line matches, so it is also the poll that waits for one

- `port_answers PORT`

  succeeds when something accepts a connection on `127.0.0.1:PORT`, through bash's own `/dev/tcp`.
  It is how a proof refuses a port of its own that is already answering, before it starts anything.
  It asks a different question from `listening_holders` below, which reads who holds a socket that is already listening

- `listening_holders PORT`

  prints the pid of every process holding the one socket listening on `127.0.0.1:PORT`, where every service of a rig listens (`held-port.py`'s default host, `port_answers`' address):
  its inode from the `LISTEN` row of `/proc/net/tcp` whose local address is `127.0.0.1:PORT`, its holders from `/proc/*/fd`.
  A socket on the same port of another address is none of it:
  the kernel's bind of port 0 on `127.0.0.1` hands out a port that another process already listens on at another loopback address, as a Go test on a devbox did on `127.162.56.110`, and a count of every `LISTEN` row with that port read two sockets and failed.
  The table writes an address in the host's byte order, so `127.0.0.1` is `0100007F` on a little-endian host, where `7F000001` is `1.0.0.127`, an address a socket can hold too (`IP_FREEBIND`): each call reads the byte order with `od` and takes the one spelling, and exits 2 when `od` does not tell it.
  The shell's glob hands every `/proc/<pid>/fd` to `find` on stdin, never as its arguments, which past ARG_MAX (about 80,000 processes) could not start, and the empty answer read as no holder.
  An fd directory this user may not read, or whose process ended during the walk, is none of the answer; any other complaint of the walk's prints and fails with 2.
  It fails when no socket, or more than one, listens on `127.0.0.1:PORT`

- `held_only_by PORT PID…`

  succeeds when the holders of the socket listening on `127.0.0.1:PORT` are exactly the PIDs given; otherwise it prints each holder's pid and command line and fails.
  Stage 1 runs it after each daemon start with the daemon and its keeper

- `await_start NAME PID SECONDS WHAT CMD…`

  waits, bounded, for CMD to succeed while PID lives, and fails naming NAME's log the moment PID exits

- `stop_pid PID` (in [`lib/process-tree.sh`](#libprocess-treesh), which this rig sources)

  TERM, then KILL after 10 s, each sent through `freeze_if` held to the start time recorded for PID when the run learned it (`record_start`; `start_process` records each service, and a script records each `$!` and pid file it reads), so a pid whose process ended and passed to another process since, another user's or another run's, gets no signal; best effort, so a failed cleanup never hides the check that failed.
  An empty PID does nothing, a PID with no recorded start is named and left alone, and a PID that cannot name one process of the run (0 however spelled, so any value with a leading zero, 1, a negative or non-numeric value, the calling shell or its process group's leader) is refused with a printed line ([`signalable`](#libprocess-treesh)), since `kill 0` signals the caller's whole process group

- `real_bin_path DEST NAME…`

  symlinks `DEST/NAME` to the real `NAME` binary `mise which NAME` resolves in the caller's own environment, for every `NAME`, and prints `DEST`:
  a devbox's own `jj` resolves through a shim chain that a pane's relocated `HOME` (`make_omp_home`) breaks, since mise has no pin for a directory whose global config a relocated `HOME` hides
  — `jj`'s own shim hands the call straight back to itself, exit 127.
  tmux also breaks for the daemon itself, which runs it with the pane environment's allow-list alone:
  under the daemon's tmux environment, which moves the XDG directories under the state directory (a relocated `HOME` has the same effect), a shimmed tmux run from a directory under the operator's real `HOME` finds that `HOME`'s mise config as a parent directory's config with no trust record, and exits 1, which the daemon's boot reads as a failed scrub of its private server's environment, not as no server, so boot refuses.
  Where mise pins no `NAME`, as on a host whose mise pins none of these tools, such as a Legion issue pod, `DEST/NAME` links to the first `NAME` on `PATH` that is the program itself ([`first_native`](#libprocess-treesh)), past the wrapper scripts such a host puts first (a pod's `/opt/legion/bin/gh` and `jj`), since the daemon's boot refuses a first `gh` that is a script;
  it refuses, naming both reasons, where no `NAME` on `PATH` is the program itself either.
  mise pins no `NAME` where `mise which NAME` fails saying `NAME is not a mise bin` and `mise ls --current --missing` names no pin mise has not installed, since mise says the same words for a pin it has not installed.
  Every other failure of `mise which NAME`, as under a config mise does not trust or cannot read, and a pin not installed each stop the run, naming `NAME` and mise's own words, with no link made, so a host whose mise pins `NAME` never takes another `NAME`; mise's stderr never reaches a link, whose target is what mise prints on stdout.
  Stage 1 prepends `real_bin_path "$work/realbin" tmux` to its daemon's PATH when its first tmux is a script or mise itself, and keeps a real tmux binary, such as CI's apt tmux, otherwise.
  The Claude Code backend proof prepends the directory returned by `real_bin_path "$work/realbin" gh jj tmux bun` to its daemon's PATH.

`lib/run-processes.test.ts` (`bun test scripts/e2e/lib`) runs `marked_processes` over a `/proc` root of its own processes, under an `ERR` trap that prints, with a `readlink` on `PATH` that records every call and answers nothing and a `grep` that counts its calls:
it names a process that carries the run's mark and a pane-shaped one whose `XDG_CONFIG_HOME` is under the run's state, leaves a process working in the run's directory, a `tail -f` of its transcript and an unrelated one alone, runs a handful of greps and no `readlink`, and trips no trap.
It names a marked process double-forked to pid 1, which no tree the run started holds, once the process's exec of `sleep` is done (`untilExecDone`): inside the exec its `/proc/<pid>/environ` reads empty while its exe link, and then its command line, already name `sleep`, so a walk then names nothing, and the sweep row waits on its escaped process the same way.
Every row of the file has the directory's row bound (`rowWaits(libRowBoundMs)`, [`lib/row-waits.ts`](#librow-waitsts)), whatever the runner's command line, and its waits on the kernel, `untilExecDone` among them, run until 20 s before it, then fail naming what they waited for; no shorter span decides a wait, since a loaded devbox held an escaped process inside its exec for more than the 3 s a fixed wait gave it.
`listening_holders` names only this test process, the holder of the socket on `127.0.0.1:PORT`, while another process listens on `127.0.0.2` with the same port, and while one listens on `1.0.0.127` with it, where `IP_FREEBIND` lets a socket bind there (a host that refuses it skips that row by name).
Each of those two rows has the other process take a port the kernel chooses first and listens on `127.0.0.1` at that port after, so the collision it is about cannot stop its setup.
A port the kernel gives the other address can already be listening on `127.0.0.1`, which no order removes, since the box's processes share one network namespace: the row then takes a fresh port until its waits end, and past that fails naming each port `127.0.0.1` refused (`no port free on both … by the end of the row's waits`), with `listening_holders` not run.
Under a 512 KiB stack (ARG_MAX 128 KiB) and an environment measured to fill it ([`lib/arg-max-force.sh`](#libarg-max-forcesh)), where `find /proc/[0-9]*/cwd` fails with E2BIG, it still names the run's process, and `listening_holders` still names the test process holding a listening socket; the forms they replaced name none.
Where the kernel does not hold an exec to ARG_MAX, as gVisor does not, those two rows are skipped by that name (`argMaxForceHolds`, [`lib/arg-max-force.sh`](#libarg-max-forcesh)).
A `find` or a `grep` that a signal ends after part of its output makes `listening_holders` and `marked_processes` exit 2, also in an `EXIT` trap after `exit 0`, a run that has not marked itself has no processes to read, and an empty run directory names none (`marked_processes`, `procs_naming` and `names_dir` exit 2).
A marked process whose name holds a newline and a `) ` is still named and ended.
`stop_marked_processes` ends the marked processes, an escaped one too, and leaves a shell and a `tail -f` under the run's directory running, not stopped;
it signals no pid whose start time is not the one its walk read, which the row reads from a record of every signal the sweep sends (`kill` shadowed), and a sweep given the pid's own start fills that record;
and it ends a child a marked process started under `env -i`, which carries no mark.
It still ends them from an `EXIT` trap that runs after a command exited 1, over a proc root that also holds an environment `grep` cannot read, as a walk of a machine with another user's processes does.
Every process a row signals, and every harness shell, runs in a process group of its own ([`lib/own-group.ts`](#libown-groupts)).

## lib/own-group.ts

`ownGroup(argv)` is `argv` run as the leader of a process group of its own inside the test runner's session, with the runner as its parent: a `perl` that calls `setpgrp(0, 0)` (setpgid) and then execs `argv`, so the pid `Bun.spawn` returns is `argv`'s own.
perl changes nothing else `argv` gets: no signal disposition and no environment variable.
A `python3` in its place ignored SIGPIPE and SIGXFSZ and, in a C locale, coerced `LC_CTYPE`, and its exec handed all three on, so a row ran with SIGPIPE ignored where the rigs do not.
A row that stops a process (SIGSTOP, through `stop_tree`, `freeze_if` or a sweep of [`lib/process-tree.sh`](#libprocess-treesh)) must not stop a member of the runner's own group: where that group is orphaned, as in a Legion pod, whose bash tool starts each command as the leader of a session of its own, gVisor sends SIGHUP and SIGCONT to an orphaned group with a stopped member whenever another member exits, and `bun test` dies of that SIGHUP without naming a row.
A Legion pod (`4.19.0-gvisor`) still did so when measured on 2026-11-18.
gVisor's commit 553528ee1034 (2026-10-07) sends them only when the group becomes orphaned, as Linux does: under runsc release-20260928.0 a stopped member of an orphaned group got SIGHUP when another member exited, and under release-20261012.0 and release-20261116.0 it did not.
A group whose parent, the runner, is in another group of the same session is not orphaned while the runner runs.
A session of its own (`setsid`, or `Bun.spawn`'s `detached`) is the wrong tool: its group is orphaned from the start.
`untilRunning(pid, program, end)` resolves once `pid` runs `program` (its `/proc/<pid>/exe`), and fails at `end`, the end of the row's waits ([`lib/row-waits.ts`](#librow-waitsts)), naming both and what the pid ran instead: a sweep row waits on it, since a sweep that stopped the perl before its `setpgrp` would stop a member of the runner's own group.
`untilExecDone(pid, program, end)` resolves once `pid` has finished its exec of `program` as far as a walk of the processes' environments reads it: its exe link names `program` and its `/proc/<pid>/environ` reads non-empty.
Linux names the program in the exe link before it lays out the environment, so a walk made after `untilRunning` alone can read an empty environment, name nothing, and leave the process running.
Each row of `lib/run-processes.test.ts` whose walk must name a marked process it started, and both `run_env_pids` rows of the skill-scenario rig, wait on it before the walk, and it fails at `end` as `untilRunning` does, naming the pid, what its exe link read and how many bytes its environment held.
`lib/own-group.test.ts` holds that a wrapped shell leads its own group under the runner and has the same traps, blocked and ignored signals and environment as a plain one, that `untilRunning` fails at the end it is given and not before, naming the pid, the program and what the pid runs, and that it looks once at an end that has passed.
It reads the ignored signals through the shell's own `trap -p` of each signal, and the blocked set through a perl the shell starts (`sigprocmask`; perl itself ignores SIGFPE, so its `%SIG` could not tell one it was handed), not `/proc/<pid>/status`, which a Legion pod's kernel writes no `Sig*` line to, and it fails where either shell's read prints no line.
It holds that `untilExecDone` resolves for a process whose environment reads, and that for a process whose environment reads empty, as one inside its exec does, it fails at the end it is given, naming what the exe link and the environment read.
`lib/run-processes.test.ts`, `lib/process-tree.test.ts`, `lib/leftovers.test.ts`, `lib/unread-proc.test.ts`, `lib/claude-backend-guards.test.ts`, the skill-scenario rig's sweep rows and `packages/pi-legion/scripts/skill-scenarios/rig-isolation.test.ts` use `ownGroup`.
The `lib/` files gate those rows on perl with `hostGate` (`@legion/test-fixtures/host-tools`): a host without perl skips them by name outside CI and fails them by name under `GITHUB_ACTIONS`; the skill-scenario rig's rows skip by name where the host has no perl

## lib/row-waits.ts

The waits a test row of this directory makes on what the kernel does: a process to run a program, to exec, to end.
No fake clock drives the kernel, and a loaded host took more than 10 s to deliver a zombie (2026-11-20, 8 busy loops on two CPUs), so each wait ends on its event, never on a count of polls, and its one bound is the row's own.
Bun ends a row at its bound and names no wait, so each wait gives up `rowWaitMarginMs` (20 s) before that bound, naming what it waited for and what it saw instead.
`rowWaits(rowBoundMs)` makes `rowBoundMs` the bound of every row of the calling file (`setDefaultTimeout`), whatever the runner's command line, and marks each row's start (`beforeEach`): its `end()` is that start plus the bound less the margin, and its `secondsLeft()` the whole seconds from now to that end, which each shell a row starts sets [`until_true_deadline`](#librigsh) from, so every wait of the row, the shell's own polls included, shares one end.
`libRowBoundMs` is 200 s, the bound `bun run test:e2e-lib` gives every row: about twice the slowest row of the directory measured with 8 busy loops on its two CPUs (98.5 s).
`untilTrue(what, end, look)` polls `look` every 50 ms until it answers true, looks once more at `end` itself, as `until_true` does, and then fails naming `what` and `look`'s last answer; `untilGone(pid, what, end)` waits so for `pid` to end, a zombie counting as ended, and refuses at once a pid that names no process at all, which would read as gone.
`lib/row-waits.test.ts` holds each of those; `lib/process-tree.test.ts`, `lib/run-processes.test.ts`, `lib/unread-proc.test.ts`, `lib/leftovers.test.ts`, `lib/own-group.test.ts`, `lib/multi-repo-second-owner.test.ts`, `lib/held-port.test.ts`, `lib/claude-backend-guards.test.ts` and the skill-scenario rig's sweep rows wait through it

## lib/arg-max-force.sh

`arg_max_force ENTRY ROOM SCRATCH OLD_FORM` puts a test's shell under the force where a row proves that a walk of every process hands the proc root's `<pid>/ENTRY` entries to no program as its arguments.
The walk reads `proc_root`, a proc root of the row's own processes ([`lib/proc-root.ts`](#libproc-rootts)), never the host's `/proc`, so the row's time is its own.
A 512 KiB stack makes ARG_MAX 128 KiB, and an exported `PADDING` fills the environment to ROOM bytes short of the largest that still lets a program of no arguments start, measured there and then.
An exec handed every entry as an argument then fails with E2BIG, as one does unforced at about 80,000 processes, while an exec of a few arguments still starts.
A root whose entries together are under twice ROOM gets more first: entries of its own at pids above the kernel's `pid_max`, which no process can hold, each an empty `environ` and empty `fd` and `cwd` directories, counted in the shell and made with one `mkdir`; each padding of the measurement is built in the shell too (`printf -v`), so the force starts the same few programs however many entries it needs.
The control it must pass runs there too: OLD_FORM, the command line the walk replaced, fails with E2BIG, and a program of no arguments still starts; a force that is not in force, or a shell with no `proc_root`, exits naming why.
`lib/run-processes.test.ts` and the skill-scenario rig's `run_env_pids` row (`packages/pi-legion/scripts/skill-scenarios/rig.test.ts`) source it.
`lib/arg-max-force.ts`'s `argMaxForceHolds()` says whether the kernel holds that exec at all: an environment of two 100,000-byte variables under a 512 KiB stack must stop a program of no arguments, as Linux does; gVisor starts it, so there the force cannot be in force, and those rows are skipped by that name rather than failed or passed

## lib/proc-root.ts

A proc root of a test's own processes, for code under test that reads `${proc_root:-/proc}`: a directory holding a link to the real `/proc/<pid>` of each process the test names (`procRootOf`), so that code reads those processes' own files and signals their real pids, and its work is the test's processes rather than the host's.
The walks of every process read it: `procs_naming` (and so `marked_processes`, the sweep and the skill-scenario rig's `run_env_pids`), `listening_holders` and `refuse_leftovers`.
A walk of the host's whole `/proc` held a row to the host's process count; on this devbox at 25,474 entries `refuse_leftovers` alone took 29 s.
Each row of `lib/run-processes.test.ts` walks a root of the processes it started and the test process, and its first row starts a marked process outside that root, which a walk that went back to the host's `/proc` would name.
A harness shell makes the same root for itself with one `ln -s` an entry, as `lib/unread-proc.test.ts`'s row for an agent's member that outlives its TERM does

## lib/process-tree.sh

How a live proof knows a process it started: by the pid it had when it started, read from what started it, and by the program the kernel records it runs (`/proc/<pid>/exe`), never by a walk of the machine's `/proc` for its name, its command line or its working directory.
On a devbox at load 469 one such walk of 29,613 entries took 504 s; every other Oh My Pi there runs under the same name, its own daemon broker child among them; an `omp_invocation`, a wrapper or `exec -a` gives `argv[0]` any name;
and an entry read through `tr | grep -q` under `pipefail` reads as absent whenever grep stops before tr has written the rest, which missed 2 to 4 reads in 100 of a devbox's own environment and every read of one with a mebibyte after the variable.
[`lib/rig.sh`](#librigsh) and [`lib/live-rig.sh`](#liblive-rigsh) source it, [`lib/leftovers.sh`](#libleftoverssh) sources it when no script has, and `packages/dispatch/e2e/acceptance/replace-blocks.sh` sources it on its own.
It needs nothing of its caller's.
Its walks of every process (`procs_naming`) read `${proc_root:-/proc}` ([`lib/proc-root.ts`](#libproc-rootts)) and hand the entries to `grep` through `xargs` in calls that fit ARG_MAX, and [`lib/rig.sh`](#librigsh)'s `listening_holders` and [`lib/leftovers.sh`](#libleftoverssh)'s `refuse_leftovers` hand them to `find` on stdin (`-files0-from -`), which needs GNU findutils 4.9 or later: on an older `find` (4.8, Ubuntu 22.04's) both always exit 2.
Both read their `find`'s stderr with `proc_walk_complaint ERRFILE PROC`, which prints its first line that is neither an entry of PROC this user may not read nor one whose process ended during the walk, and fails when there is none.
A walk or a read that cannot see the processes it reads says why and fails with 2, never reads as none: a proc root that lists no process, an `xargs` or a `find` a signal ended, an unreadable `/proc/net/tcp`, and a Linux `/proc` with no `self` (an empty tmpfs mounted there, `proc_unreadable`), where `proc_children`, `proc_descendants`, `stop_tree`, `kill_frozen`, `kill_held` and the sweep fail with 2.
Each walk's substitution exits with its reader's own status by name (`|| exit "$?"`): inside an `EXIT` trap a bare `exit` exits with the status from before the trap, so there a bare one gave the run's status for the reader's, and after `exit 1` the sweep stopped no process, while after `exit 0` a reader a signal ended read as a whole walk.

```sh
. "$root/scripts/e2e/lib/process-tree.sh"     # sourced, never run
```

- `proc_parent PID`, `proc_group PID`, `proc_children PID`

  print PID's parent, its process group, and each of its children, one a line, from that process's own `/proc/PID/stat` (read whole and past its last `) `, since a command name may hold both and a newline) and every thread's `/proc/PID/task/*/children`.
  None reads every process of the machine, as procps-ng's `ps -p` and `pgrep -P` do: one `ps -o args= -p PID` opened `/proc/<pid>/stat` 12,564 times at about 13,000 processes.
  Each prints nothing, and succeeds, for a process that is gone, so a caller under `set -e` may assign its answer bare; a host with no `/proc` asks `ps` and `pgrep`, and `lib/process-tree.test.ts` holds the `ps` path to the same answers.
  [`signalable`](#libprocess-treesh), `stop_tree` (below), `stop_pid` (below), the skill-scenario rig's `stop_env_processes` and `replace-blocks.sh` (`proc_group`, for its own shell's group and its Dispatch instance's) use them.
  `proc_children` asks `pgrep` as well where a process's `task/<tid>/children` file is missing (a kernel built without `CONFIG_PROC_CHILDREN`), so `stop_tree` never leaves the children of such a process running, and fails with 2 on a `pgrep` that exits above 1 and on a `/proc` that cannot be read

- `proc_start PID`

  prints PID's start time, field 22 of `/proc/PID/stat`, which the kernel sets at the fork and exec keeps, and nothing for a process that is gone, a zombie included:
  a pid and its start name one process even once the kernel has given the pid to another

- `record_start PID`, `record_pid_file FILE VAR`, `stop_pid PID`, `signal_group PID SIGNAL`

  `record_start` records PID's start time in `started_at`, read where the run learns the pid (right after its `&`, or from its own pid file), and fails for a pid with no live process.
  `record_pid_file` reads the pid and start a process wrote of itself before it ran (`record_pid_sh`) into VAR and `started_at`, so a read made late, in a cleanup after the process ended, still holds the pid to that process's start; the broker walkthrough rig reads its helper's pid with it.
  `stop_pid` sends TERM, then KILL after 10 s, and `signal_group` sends SIGNAL to the group PID leads, each through `freeze_if` held to that recorded start, so a pid whose process ended and passed to another since gets no signal; a pid with no recorded start is named and left alone, and one recorded `gone`, whose process ended before its start was read, is left alone with no word.
  A leader that has gone takes its group's signal with it: a `signal_group` after `stop_pid` of the same leader sends nothing.
  The Envoy session-states `stop_agent` reads its agent's descendants while the agent is held stopped and ends each that outlives the TERM by its start (`kill_held`), since Claude Code's mid-run stop is followed by a `--resume` of the same session id; otherwise a member that outlived its leader is the run's sweep's (`stop_marked_processes`), which the Envoy session-states and clean-session-stop cleanups run.
  `lib/unread-proc.test.ts` holds `stop_pid` and `signal_group` with a start that is not the process's own where the host has perl, since `ownGroup`'s perl starts that process; a host without perl skips that row by name outside CI and fails it by name under `GITHUB_ACTIONS`.
  It also holds them with a pid recorded `gone`, `stop_agent` with a member that ignores TERM, and, where `sudo -n` can make a pid namespace whose `pid_max` is 2400, `stop_pid` with a daemon that ended and a stranger that took its pid.
  That row runs only on Linux 6.14 or later, where a pid namespace's `pid_max` is its own: on an older kernel the write would set the host's, so there it is skipped by that name outside CI and failed by name under `GITHUB_ACTIONS`; and the row fails if the host's `pid_max` ever moves across it, naming the value it read, the restore's exit status and stderr, and the value it reads after the restore

- `signalable PID`

  is whether PID can name one process the run started, refusing with a printed line 0 however spelled, 1, a negative or non-numeric value, the calling shell and its process group's leader

- `stop_tree PID [PARENT]`, `proc_descendants PID [START]`, `kill_frozen PID`, `kill_held DIR NAME…`

  `stop_tree` stops a background loop with every process under it:
  it freezes the loop, stops each child the same way, then kills the loop, so the `kubectl`, `jq` or `sleep` the loop was waiting on goes with it.
  It signals a pid only while its parent is PARENT (default the calling shell), so a pid the watcher left and another process reused is never hit, and refuses the same pids `stop_pid` does:
  `kill -STOP 0` would freeze the whole driver and a later `kill -KILL 0` end it.
  It and the refusal read only the `/proc` entries of the processes they ask about (`proc_parent`, `proc_group` and `proc_children`), never every process of the machine as `ps -p` and `pgrep -P` do.
  `proc_descendants` prints `PID START` for every process below PID, each parent held to its process and not to its pid: with START, the parent's start must read START before its children are read and again after each child's parent check, and each child, taken only while its parent is that pid and its start reads the same before and after the check, has its own children walked held to its start; so a stranger that took a reaped pid under a running parent, and the stranger's children, are left out.
  `kill_frozen` ends a process a caller has stopped and held to its start and its mark (`freeze_if … STOP`) with every process under it, each child through `stop_tree` held to it as the parent, without reading its own parent again: a parent that exits after the freeze cannot leave it stopped and alive.
  `kill_held` reads `PID START` lines on stdin and ends each through `freeze_if … STOP` and `kill_frozen` while it is still that process and still carries one of the NAMEs under DIR.
  The run's sweep and the skill-scenario rig's `stop_env_processes` end their walks' processes with it, the one copy of that loop

- `incarnation_pid INCARNATION`

  prints the pid of a tmux claim's locator incarnation `<pid>:<start ticks>` while that pid is still the process that started at those ticks, and refuses a malformed incarnation, an ended process and a reused pid.
  Every rig that reads a pane from a claim's locator reads it through this, never through the pid before the colon alone

- `freeze_if PID START SIGNAL [CHECK…]`

  reads PID's start and runs `CHECK… PID` before it sends anything, and sends nothing to a pid that fails either; then it stops PID, reads both again, sends SIGNAL, and thaws it after any signal but KILL and STOP.
  On a mismatch at the second read it thaws PID only when its own SIGSTOP stopped it: a process that was stopped already stays stopped.
  A stopped process cannot end and hand its pid to another between the check and the signal

- `env_of PID NAME`, `env_has PID NAME`, `process_args PID ARRAY`

  read PID's environment or command line whole, in the calling shell, with no pipe between the read and the check: `env_of` prints every value of NAME, `env_has` is 0 when NAME is there, 1 when it is not and 2 when the environment cannot be read, so an absence holds only on 1.
  Each reader of an environment turns xtrace off for itself, so a run under `bash -x` writes no value of it into its transcript

- `environ_laid_out PID`

  succeeds once PID's environment holds a variable.
  Linux names the program an exec starts in `/proc/<pid>/exe` before it lays out that program's arguments and environment: the command line reads empty until the environment's bounds are first set, and the environment until its end is, so `env_of` and `env_has` answer 2 there for a process that will run with a full environment.
  It fails, too, for a process that has gone and for one started with an empty environment

- `names_dir DIR NAME… PID`, `procs_naming DIR NAME…`

  are whether PID's environment gives one of the NAMEs the value DIR or a path under it, and `PID START` for every process whose environment does, read from every process of the machine (one `grep` per `xargs` batch, then each match read whole), failing with 2 when the walk could not read the machine.
  Both refuse an empty DIR with 2: `NAME=` followed by any absolute path would match it

- `marked_processes DIR`, `stop_marked_processes DIR`

  are a stage proof's run's own processes and its sweep: each process that carries `LEGION_E2E_RUN=DIR`, which the run exports after its transcript starts, or the `XDG_CONFIG_HOME` under DIR that a daemon pane carries, its environment built from the daemon's allow-list (`paneEnvAllowList`, `packages/daemon/internal/runtime/tmux/environment.go`).
  `marked_processes` refuses an empty DIR and a run that has not marked itself.
  `stop_marked_processes` stops each through `freeze_if`, so a pid that passed to another process since gets no signal, and then ends it with everything under it (`kill_frozen`), so a child that cleared its environment goes with it.
  Every stage proof's sweep is this one, and a start that clears its environment (`env -i`) names `LEGION_E2E_RUN` itself.
  A fork of the driver that execs nothing, a background subshell or function such as a `pane_watcher`, carries the driver's environment from the driver's own exec, without the mark, so no sweep sees it: each is stopped by the pid it had when it started (the list is in `run_marks`'s comment)

- `proc_describe PID…`

  prints one line for each PID that runs, with its parent, process group, session, start time (from `/proc/stat`'s `btime`) and command line, the fields of `ps -o pid,ppid,pgid,sid,lstart,args -p`, and nothing for one that has ended.
  The live rig's teardown names each process a run left with it (`live_rig_leftovers`, [`lib/live-rig.sh`](#liblive-rigsh))

- `record_pid_sh`

  the POSIX sh a tmux pane's command runs as `sh -c "$record_pid_sh" record-pid FILE COMMAND…`:
  it writes its own pid and start time to FILE through a rename and execs COMMAND, so FILE names COMMAND's own process.

- `recorded_pid FILE EXE`

  prints the pid FILE names while that very process runs EXE (its `/proc/<pid>/exe`): it fails before FILE is written, once the process has ended, and for a pid the kernel has since given to another process, of EXE or not, whose start time is not the one FILE holds

- `launched PID EXE…`

  prints the one process below PID that runs one of the EXEs, going below no process that does: below a pane, the agent past its `sh -c`, its `legion worker-shim` and the `mise x` that execs, whatever helper the shim runs beside it (agent-secrets' keygen and renew).
  It refuses none and more than one, naming them, and on none it names each process it passed and the program it runs.
  The Claude Code backend and the clean-session-stop proofs find their agents with it

- `child_of PID`

  prints PID's one child, refusing none and more than one

- `child_running PID EXE`

  prints the one child of PID itself that runs EXE, refusing none and more than one:
  a pane's `legion worker-shim` is its process's child that runs the run's legion, and a Claude Code pane's `legion claude-bridge` is that shim's.
  The Claude Code backend proof reads a pane's backend this way before it looks for the agent, so an Oh My Pi that Claude Code runs as a tool is never taken for the agent.
  It takes Claude Code as the bridge's one child once that child runs the program the run's `claude` ends in (its own path when it is the program itself, else the first `claude` on PATH that is, which a devbox's dotfiles wrapper hands the call to), never while it is the bridge's own fork or the interpreter of any wrapper on the way

- `native_program FILE`

  prints FILE's real path, and refuses a script (`#!`) and a mise shim: a script's process runs its interpreter and a mise shim execs the version mise picks, so no process runs either by the kernel's record.
  `launched`, `child_running` and `omp_program` take their programs through it.
  The clean-session-stop proof refuses an Oh My Pi named in `LEGION_E2E_OMP_PATH` that is either, and with it unset takes the first `omp` on PATH that is neither, as a devbox's own omp wrapper takes the first `omp` on PATH that is no wrapper

- `first_native NAME`

  prints the first `NAME` on PATH that `native_program` takes, each `type -ap` line a whole path, spaces and all, and fails naming each candidate it passed.
  The clean-session-stop proof's default Oh My Pi and the Claude Code backend proof's Claude Code for a wrapper `claude` are found with it

- `omp_program PIN`

  prints the program a Legion process this shell starts runs for `omp_invocation: mise x PIN -- omp`: `LEGION_OMP_PATH`'s real path when it is set, since it outranks the invocation, and PIN's own `bin/omp` otherwise

`lib/process-tree.test.ts` (`bun test scripts/e2e/lib`) runs each against processes it starts, under an `ERR` trap that prints:
the pid file names the process the command execs into and nothing once it ends; a pid running another program, and one of the same program with another start time, are refused;
`launched` finds a program below `bash` and `sh -c`, and beside a helper child of its parent, which `child_of` refuses as two children, and refuses two matches, none, and a tree where only another program runs;
and the processes of the rows that start a line or a helper are gone when they end;
and `first_native` takes the first program itself on PATH, in a directory whose name holds a space, past a script and a mise shim.
Its process-scan rows put a `ps`, `pgrep` and `pkill` on `PATH` that log each call and run nothing: `signalable` refuses the calling shell and, asked from a child shell that does not lead its group, that group's leader, `stop_tree` leaves a process whose parent is not the one it is given and then ends a parent and its two children, `proc_describe` prints nothing for a pid that runs nothing, and none of them starts any of the three.
Where `strace` is on the host, a traced row holds that they open no other process's `/proc` entry, list no directory but the asked processes' `task` directories, and read no other `/proc` file than `/proc/stat` and bash's own `/proc/self/maps`; against the helpers before them each row fails.
`lib/claude-backend-guards.test.ts` finds a pane's Claude Code under its bridge when its path holds a space and when it runs under another name, which the lookup by `argv[0]` before it did not;
answers nothing while the bridge's child is still the bridge's own fork, the first wrapper of a chain of two (bash) or the second (sh), and then names the program the chain ends in;
and takes a pane's Claude Code for its agent where that Claude Code, under another name, runs an Oh My Pi below itself, an Oh My Pi the lookup before it took for the agent

## lib/two-builds.sh

The harness the two live two-builds proofs share: `dispatch-two-builds.sh` and `dispatch-search-two-builds.sh`, each of which runs the `envoy-dispatch` binary of an older commit beside this checkout's against one PostgreSQL, the way a rolling release serves both at once.
Everything both proofs do before their own cases is here, so a fix to the loopback guard or to the schema reset lands in one place: the `--base-commit` argument, the sweep of what a pane exports, the teardown, the HTTP call, the prerequisites, the build of both binaries, the reset of the database's `public` schema, the fake Envoy and the start of a server.
Each proof keeps its own header, its own ports, its own seed and its own cases.

```sh
. "$root/scripts/e2e/lib/two-builds.sh"     # sourced, never run
```

It sources [`lib/rig.sh`](#librigsh) and [`lib/run-verdict.sh`](#librun-verdictsh) itself, so a proof sources this file alone and gets all three.
Before it does, the caller sets what `lib/rig.sh` asks of it — `root`, `evidence` (empty; `two_builds_build` sets it to the work directory) and `timeout_hook` — defines `note` and `fail`, keeps `check` and `started`, which `cleanup` reads, and sets its three ports.
The proof's last statement is `run_end`, after its last check: `cleanup` prints PASS only for a run that reached it, so a `HUP`, which no trap of the harness catches, reads FAIL.

Each item below names a function, then what it does.

- `two_builds_setup LABEL ARGUMENT…`

  reads the run's `--base-commit` and its `DATABASE_URL`, drops every inherited `DISPATCH_*`, `ENVOY_*`, `NATS_*`, `PGHOSTADDR`, `PGSERVICE` and `PGSERVICEFILE`, and arms the teardown.
  LABEL is the run's name in `cleanup`'s last line (`dispatch two builds e2e: PASS in Ns`), which is the one thing the two proofs' teardown differs in

- `two_builds_prerequisites REFUSAL [CHECK…]`

  makes every check the two proofs share, in the order they make them: the required `DATABASE_URL`, the caller's own `--base-commit` refusal REFUSAL, the URL scheme, the tool list, the loopback guard ([`lib/loopback-dsn.sh`](#libloopback-dsnsh)'s `require_loopback_dsn`, which is why `python3` is in that list and why the guard runs after it), the `--base-commit` resolution into `base_sha`, the three ports and the `vector` extension.
  CHECK, when given, is the proof's own prerequisite, run after the shared ones and before the two notes, so what it notes lands where it did

- `two_builds_build NAME`, `two_builds_reset_database`, `two_builds_fake_envoy`

  make the work directory under `TMPDIR` named for the proof NAME and build both binaries into it, empty the database's `public` schema with [`lib/loopback-dsn.sh`](#libloopback-dsnsh)'s `empty_public_schema` so the base build migrates it from nothing and this build migrates it forward, and start the harness's fake Envoy listener

- `two_builds_identity`

  sets `agent_token`, `signin_key`, `base_url` and `head_url`: one agent token good against either build, and one sign-in key, since a process with a key of its own is refused registration by the one already live

- `start_server NAME BINARY PORT [VAR=VALUE…]`

  starts one build under `env -i` with the run's own environment and nothing else, taking any extra variable the proof needs — which is how only the search proof passes `DISPATCH_DEV_EMBEDDER=1`.
  Each build presents `packages/dispatch/e2e/fake-listener-account-token` as its identity at the fake listener, which checks no bearer, as `packages/dispatch/e2e/run-server.sh` does, since a Dispatch with no identity refuses every send before it calls the listener

- `call METHOD PATH [BODY]`, `json_field FIELD`, `cleanup RC`

  the HTTP call as an agent bearer against `target_url`, waiting `call_seconds` (20 here; a proof whose reads take longer sets its own), one string member of a JSON object on stdin, and the teardown the three traps run, which prints the last line through `run_verdict`

- `sign_in LOGIN`, `call_person METHOD PATH [BODY]`

  signs the person LOGIN, an email, in at the dev sign-in route of the build on `target_url` (`GET /auth/_dev/signin`, which `start_server`'s `DISPATCH_DEV_SIGNIN=1` mounts), which records them in `people` as a real sign-in does, and keeps their session cookie in the work directory;
  then `call` as that person, with the cookie and the build's own origin as `Origin`, which every cookie write needs, and no bearer, so Dispatch takes the write as the person's and the body names no actor.
  Every project names a person (its `default_assignee`), and the agent bearer acts for nobody, so each proof's seed creates its projects through these:
  `dispatch-two-builds.sh` creates CORE on the base build as the person, whose `project.created` event is what this build's migration fills CORE's default assignee from, since nobody holds its issues, and `dispatch-search-two-builds.sh` signs its person in and names them as `default_assignee` in the agent's create of SRCH and ALFA

Running the two proofs at once takes a database each: both reset their own `DATABASE_URL`'s `public` schema, so one database given to both leaves each build migrating a schema the other emptied.
Their ports differ, so nothing else collides.

## lib/nats-image.sh

Sets `nats_image` to the NATS server image every live proof that starts its own server runs: `testnats.HubImage`, the constant `packages/envoy/internal/testnats/nats.go` declares, which is the clustered hub's `nats:2.15.3-alpine` (`.github/ci-images.yaml`).
The listener and the Legion daemon refuse a nats-server below the floor `packages/envoy/natsversion` holds, every 2.10 among them, so a proof on any older image never brings its stack up; reading the Go tests' own constant keeps the two from drifting.
Needs `$root`; ends the script when it cannot read the constant, and says so on stderr under `set -e` too.
`claude-backend-tmux.sh`, the operator walkthrough's `record-casts.sh` and pi-legion's skill-scenario rig source it.
`lib/nats-image.test.ts` scans every tracked shell script, and holds each one with a `docker run` line that passes `-js` to starting `"$nats_image"` and sourcing this helper; the drivers above are a floor under that scan.
It also scans every tracked text file but dated plans and changelogs for the nats-server module's path followed by `@` and a version, in any command (`go install`, `go run`, `go get`), a literal version or `@$name` with a literal `name=<version>` in the same file, and fails on any version the floor refuses.
It holds no copy of the floor: it builds `packages/envoy/natsversion/cmd/natsfloor` once and asks it, so the verdict is `natsversion.Refusal`'s, the rule the listener and the daemon refuse a server by, and so it needs `go` on `PATH`.
It does not see a `docker run` continued over lines, `podman` or a launcher that is not a shell script, an `export name=` or `${name:-<version>}` assignment, or a version set in another file the script sources; none is used in the tree.

## lib/omp-home.sh

The run's own `HOME` for Oh My Pi, so a stage proof's isolated profile lives in its work directory and the operator's `~/.omp/profiles` is never written or deleted.
`claude-backend-tmux.sh`, the operator walkthrough's `record-casts.sh` and pi-legion's skill-scenario rig source it, and so do the two model-route libraries ([`lib/install-model-gateway.sh`](#libinstall-model-gatewaysh) and [`lib/install-key-file-model-route.sh`](#libinstall-key-file-model-routesh)) for `omp_setup_wizard_off`.

```bash
. "$root/scripts/e2e/lib/omp-home.sh"     # sourced, never run
make_omp_home "$work/omp-home"
omp_setup_wizard_off "$work/omp-home/.omp/profiles/$profile/agent/config.yml"
```

Oh My Pi places a profile under its config root: `os.homedir()/.omp/profiles/<name>` (`getProfileConfigRoot`, `@oh-my-pi/pi-utils` `dirs.ts`), or `profiles/<name>` under the directory `OMP_CONFIG_ROOT` names, which the pinned build reads and which the driver's own shell is taken not to set.
`XDG_DATA_HOME` moves only a named profile's data, and only once `$XDG_DATA_HOME/omp/profiles/<name>` exists, so the profile's `agent/models.yml` and `config.yml` would stay in the operator's home;
`PI_CONFIG_DIR` and `OMP_CONFIG_ROOT` reach no pane, since neither daemon's pane allow-list carries them.
So the driver runs every Oh My Pi process of the run under `HOME=<dir>`:
the daemon, and through the pane allow-list every pane, the controller, and each `omp` the libs run (`--home`).

`make_omp_home DIR` creates `DIR/.omp` and links `DIR/.omp/natives` to the operator's native module cache ([The natives download](#the-natives-download)), so the run downloads nothing and removing `DIR` removes the link, never the cache.
`omp_natives_dir` prints that cache's path: `$XDG_CACHE_HOME/omp/natives` when `XDG_CACHE_HOME` is set and `$XDG_CACHE_HOME/omp` exists, else `$HOME/.omp/natives`.
`make_omp_home` and the four scripts that link a home of their own (`clean-session-stop-tmux.sh`, `dispatch-session-settings.sh`, `envoy-session-delivery.sh` and `envoy-session-states.sh`) all link to what it prints, and `lib/omp-home.test.ts` holds its rows.
A second call on the same `DIR` replaces the link rather than writing one inside the cache through it (`ln -sfT`), and a real directory at `DIR/.omp/natives` fails the call.
It first exports `MISE_DATA_DIR` and `XDG_CONFIG_HOME` as the operator's own, the paths each already resolves to, so what the daemon itself runs under `DIR` finds what it did under the operator's `HOME`:
`mise` the same pinned Oh My Pi, `secrets` its secretsd config (the daemon resolves `provider_keys` with it), gh and jj their config.
Panes are unaffected, since the daemon moves their four XDG base directories under `<state_dir>/home` (LEGION-206 P1).

jj reads a leading `~/` in a config value against `HOME`, which is `DIR` once the daemon runs.
An operator's `signing.key = "~/.ssh/<key>.pub"` would then name a key inside `DIR`, where there is none.
With `signing.behavior = "own"`, the first commit of every workspace clone the daemon makes is authored by the operator, so it fails to sign, and no pane ever starts:
the daemon log shows each provision failing with `Couldn't load public key <dir>/.ssh/...`, and the run fails `panes-pinned-to-the-rig-before-any-agent-turn` waiting for the architect to register.
So `make_omp_home` pins every `~/` value of the operator's jj config, in `DIR/.jjconfig-operator-paths.toml`, to the path it names under the operator's `HOME`.
It exports `JJ_CONFIG` as the operator's own config files (`jj config path --user`, which names jj's default files when `JJ_CONFIG` is unset), with that overlay last, so the daemon's jj signs as the operator's does.
A second call leaves its own overlay out when it reads the operator's config.
A `~/` value it cannot pin, inside an array or a table or under a quoted key, fails the call, naming the key.
Panes commit as their App's identity (`JJ_USER` and `JJ_EMAIL`), which `"own"` never signs.

A proof's panes and controller therefore see none of the operator's `~/.gitconfig`, `~/.claude`, `~/.codex` or `~/.aws`, which is what a Sandbox pod sees.
The gateway key command alone runs under the operator's `HOME` ([`lib/install-model-gateway.sh`](#libinstall-model-gatewaysh)).

`omp_setup_wizard_off FILE` appends `startup.setupWizard: false` to `FILE`, the `agent/config.yml` of a profile the run writes.
Both model-route libraries call it.
An interactive Oh My Pi in a terminal, such as the one `legion controller start` runs in a tmux pane, opens its first-run setup wizard (`Setup step 1 of 5`, `Sign in to your providers`) while the profile's `setupVersion` is below the build's `CURRENT_SETUP_VERSION`, and on a fresh profile the wizard blocks the session's first command and normal editor interaction (`runInteractiveMode` in `packages/coding-agent/src/main.ts` and `selectSetupScenes` in `packages/tui/src/setup/wizard.ts`, at the pin).
`startup.setupWizard: false` shuts the wizard whatever setup version the build counts to; an Oh My Pi in `--mode rpc`, as every daemon pane runs, never opens it.
A named profile's own settings file is its `agent/config.yml`, and it inherits no other `config.yml` of the home (`getProfileConfigRoot`, `@oh-my-pi/pi-utils` `dirs.ts`).
Only the working directory's project settings and `PI_CONFIG_FILES` overlays merge over it, so each profile the run writes carries the line itself.
`lib/omp-home.test.ts` reads back, as one YAML document, what `omp_setup_wizard_off` writes, and each model-route library's own test reads `startup.setupWizard` from the `config.yml` it writes.

## lib/leftovers.sh

A driver that dies with no chance to clean up (SIGKILL, a crashed host) leaves its daemon, listener, agents and containers running.
`refuse_leftovers PREFIX` is how the next run of the same stage notices:
`claude-backend-tmux.sh` (`legion-e2ecc`) runs it before it starts anything.

```sh
. "$root/scripts/e2e/lib/leftovers.sh"     # sourced, never run
refuse_leftovers legion-e2ecc
```

Everything a run starts carries its driver's pid:
each container is named `<prefix>-<role>-<pid>`, and every process of the run holds its work directory, `/tmp/<prefix>.<pid>.<random>`, in its argv, its working directory (an agent) or its environment (a bridge handed the run's state directories).
The check fails, through the caller's `fail`, naming each container and process whose driver is no longer alive and the command that removes it (`docker rm -f -v <name>`, `kill <pid>`).
It lists containers only where `docker` is on `PATH`: a host with none, such as a Legion issue pod, has no container to leave, and its missing `docker` would otherwise fail inside the listing's process substitution, where a caller's `ERR` trap (`set -E`) prints a `FAIL` line.
A driver counts as alive only while its pid is a live, non-zombie process that started no later than the container or process it would own, since pids are reused.
Only processes in the caller's own pid namespace are read, since a pid means nothing across namespaces (an agent box's run is its own).
What a live run started is left alone, so two lanes may run at once.
It reads `${proc_root:-/proc}` (a test points `proc_root` at a proc root of its own, [`lib/proc-root.ts`](#libproc-rootts)), each process's command line and environment in the shell itself and the working directories of the processes neither names a run in through one `find`, so it starts no program for each process.
A proc root that lists no process, and a `find` that failed, that a signal ended or that is too old for `-files0-from`, are reported through `fail`, naming them, with 2, also from an `EXIT` trap after `exit 0`; a working directory of another user's process, or of one that ended during the walk, is no complaint ([`proc_walk_complaint`](#libprocess-treesh)).
`lib/leftovers.test.ts` holds each, and the reading of each of the three places a process names its run

## lib/operator-dispatch.sh

The operator's Dispatch, for a script run from the operator's shell.
`packages/pi-envoy/scripts/smoke-btw.sh` reads the Dispatch it asks as an agent through it.

```sh
. "$root/scripts/e2e/lib/operator-dispatch.sh"     # sourced, never run
operator_dispatch     # sets operator_dispatch_file, _url, _token and _notice
```

`operator_dispatch` runs `bun scripts/e2e/lib/operator-dispatch.ts <bearer file>`, which resolves Dispatch with `@legion/envoy-client` as every command does, so no script keeps its own copy of the which-file or the same-server rule:
the envoy.json `envoyConfigPath("command")` chooses (`ENVOY_CONFIG_FILE`, which the operator's own session sets, then a named omp profile's `PI_CODING_AGENT_DIR`, and `CLAUDE_CONFIG_DIR` only under `CLAUDE_CODE_CHILD_SESSION=1` (a Claude Code shell), then `${XDG_CONFIG_HOME:-~/.config}/legion/envoy.json`), the working directory's `.envoy/envoy.json`, and `dispatchSettings` over the environment as it is at the call (`DISPATCH_URL`, `DISPATCH_TOKEN_FILE`, `DISPATCH_TOKEN`;
a file's `dispatch.token` goes only with the server written beside it, and a `!` token runs).
With Dispatch on it sets the envoy.json's path, the URL and the bearer;
when nothing configures Dispatch or a file turns it off, the URL and bearer are empty and `operator_dispatch_notice` says why.
A relative path the rule would use, a file that cannot be read, or a URL or token that does not resolve fails the call through the caller's `fail`, naming it and never the token.
A checkout's `.opencode/envoy.json`, which is not read, is named on stderr with its rename while the working directory has no `.envoy/envoy.json`.
The TypeScript entry never prints the bearer, so an agent that runs it directly puts none in its transcript:
it prints `{"file","url"}` and writes the bearer to `<bearer file>`, which it creates owner-only (0600) and never over a file already there, and `operator_dispatch` passes a path in a private directory it makes with `mktemp -d`, reads the bearer from there and removes the directory.
The bearer then stays in the caller's unexported variable, so it reaches no argv and no process's environment.
The entry imports the checkout's `packages/envoy-client`, so the checkout's dependencies must be installed (`bun install`).

## lib/workflow.sh

The vocabulary of a stage proof that drives Dispatch issues through the Go daemon's workflow with real agents:
Dispatch, the daemon's state, each phase's worker, the smoke repository's pull request under the proof human, and the handoffs the daemon accepted.
The Claude Code backend proof sources it after [`lib/rig.sh`](#librigsh).

```sh
. "$root/scripts/e2e/lib/workflow.sh"     # sourced, never run
```

The caller sets `work` (holding `legion`, `legion.yaml`, `operator-token`, `dispatch-auth-header` and `dispatch-human-header`, the last two written by the caller), `project`, `repo`, `dispatch_base`, `dispatch_actor` (the session every proof-human write names as its actor, or empty), and `pg_container` (the daemon's Postgres).
It defines `note` and `fail`, and the runtime seam, the only reads that depend on where an agent runs:

| seam | the caller's definition |
| :--- | :--- |
| `assert_claim_endpoints ISSUE ROLE` | fails the check when the claim's process could reach a service outside the rig; every instruction runs it first |
| `claim_session_text ISSUE ROLE` | prints the claim's session file, and fails when there is none |
| `workspace_jj ISSUE ARGS…` | runs `jj ARGS…` in the issue's workspace |

`new_issue TITLE [PARENT] [SPEC]` creates each issue a proof drives.
A root carries the Dispatch label `legion`, which hands it to the Go daemon (the daemon admits no root without it), and `SPEC` as its primary document, `smoke_spec` when `SPEC` is omitted.
A child carries neither, since it runs under its root's tree.

`dispatch_human METHOD PATH [BODY]` is every proof-human write, over `dispatch-human-header`.

`claims_list` reads `legion claims list --json` with the daemon's configuration and the operator bearer from `$work/operator-token`.

`require_proof_human` is the proof human's precondition, which every stage proof that writes to GitHub as the proof human runs in `prerequisites` before its first `gh` call.
It asks the driver's `gh` which account it acts as, through GraphQL's `viewer` with `GH_REPO` naming `repo` (the owner the dotfiles shim routes by):
an App installation token answers `viewer` with the App's bot login, where REST's `GET /user` refuses one (403, "Resource not accessible by integration").
Unless the answer is `sjawhar-agent[bot]` it fails the check in one line:
the account it found ("no account" when `gh` gave none, and why when it gave no answer within the probe's 60 s), the requirement (the operator's own Oh My Pi session, not a Legion pane, or a Legion issue pod with `LEGION_E2E_PROOF_HUMAN_SECRET` naming the proof human's broker proxy profile, with no personal `GH_TOKEN` in its environment), and whatever `gh` wrote to stderr, where the shim names an inherited `GH_TOKEN`.
`lib/proof-human.test.ts` drives the check against a fake `gh` (`bun test scripts/e2e/lib`, which CI runs).

`read_app_logins` proves the run's two role Apps against GitHub and reads the bot login of each, as GitHub names it today, and every check that names an App compares with it:
no script carries an App's name or id, so an App renamed on GitHub changes what the run reads and no line of it, and a name another App takes over later is never mistaken for Legion's.
It runs [`check_github_apps`](#libgithub-appssh) over the run's `$work/github-apps.yaml`, whose `lib/app-logins.ts` runs each App's one credential command as the daemon runs that one (`sh -c`, stdin closed, the NATS seed variables dropped; for the implement App's `github_apps.implement.token_command` the owner, repositories and read-only flag set empty, and for the review App's `github_apps.review.private_key_command` none of those three touched, since the daemon sets none of them for a key command), reads the bot login from GraphQL's viewer under an installation token of the App — the first of the release the token command printed, or the one the key mints below — and reads the App's id and permissions from `GET /apps/<slug>` under the same token, so the login is `<slug>[bot]`, the one the daemon reads at boot for the identity each role commits, pushes and reviews as.
The review App's key stays in that process: it signs an RS256 App JWT there, `GET /app/installations` names an installation of the App under that JWT, and `POST /app/installations/<id>/access_tokens` mints the token the two observations above are made with, so the key path proves at least what the token path proves.
The two Apps resolving to one login fail it, as the daemon refuses at boot, and so does a read of either App whose credential command fails, whose release holds no live installation token, whose key signs no App JWT GitHub mints a token for, whose viewer is no App's bot, or whose answer names another App id or lacks the write permission the role's work needs, the run failing with the reason the helper names by the App's role and id:
a GitHub that never answered, an answer that is not 2xx (GitHub's 401 for a token it does not take), an answer naming another id (both ids named, never a token), or one without the role's permission (which refuses the two Apps configured the other way round).
A stage proof calls it once in `prerequisites`, after `require_app_inputs` and `write_github_apps` and before its first write anywhere and any check that needs a login.
`role_app ROLE` then prints the login of the App the role acts as (the implement App's for the implementer and the merger, the review App's for every other role, the controller's included), as REST and git name it;
it fails, saying so, when `read_app_logins` has not run.
`lib/app-logins.test.ts` runs the helper, and `read_app_logins` over it, against a stand-in GitHub, and `lib/github-apps.test.ts` runs the input checks over the same stand-in.

Every wait for an issue to reach one phase is `wait_for_phase ISSUE PHASE [SECONDS]`:
`phase_seconds` (600 s, the proof's budget for an agent's turn), unless the phase's worker runs a whole loop and the caller passes its own bound:
planning, whose planner runs its gap analyst and its plan-review rounds, which have no limit, before its handoff.
`wait_for_architect ISSUE` and so `architect_registers_gate` require that architect to be live.

The handoff checks read the daemon's phase record (the `phases` table joined to `issues`, and the same row as `legion state --json` shows it under `.workers[ROLE]`), not the ids of the facts it processed, so they hold whatever format a handoff event id takes.
A role's completion of a file-backed phase (planning, implementing, testing, reviewing) names the Dispatch handoff record it wrote with `dispatch handoff-write` (`handoffRecord`:
its id and version) and the head that record's body names under `head` (`handoff_commit`:
the head the work it reports was done against, which for the implementer in implementing the `legion` tool holds to be the commit the workspace stands on, pushed to `legion/<issue>@origin`, and for retro and the merger the commit the workspace stands on).
The daemon empties both when a transition starts that role on a new phase (`clearHandoff`, `packages/daemon/internal/workflow/effects.go`).
On an issue with no plan rows, the implementer's `rounds` counts the review rounds that requested changes.
An issue with plan rows counts them on its task (`plan_tasks.rounds`).
Read right after the transition a completion caused, a role's handoff is that phase's own:
`assert_round_handoff ISSUE ROUND` (testing reached on the implementer's completion of that round;
in the default steps, implementing moves to testing only on it), `assert_handoff_record ISSUE ROLE PHASE ROUND` (Dispatch's `GET /api/v1/handoffs/<id>` holds the record as the issue's handoff of the role's word
— `plan`, `implement`, `test`, `review` — at the version named, written by the session the role's claim registered;
for the implementer, its commit is authored and committed by its own App, read with `workspace_jj`).

## lib/github-apps.sh

Legion's two role Apps as a live proof takes them, sourced by `lib/workflow.sh` (so by every stage proof that sources it).
Each App is an id and one credential, which operator inputs give:
the implement App's credential is the name of a secrets broker profile of that App's github-app secret, and the review App's is a command that prints that App's private key.

Each item below names an input, then what it names.

- `LEGION_E2E_IMPLEMENT_APP_ID`, `LEGION_E2E_REVIEW_APP_ID`

  the App's numeric id

- `LEGION_E2E_IMPLEMENT_APP_SECRET`

  the profile of the implement App's github-app secret that `agent-secrets` releases that App's installation tokens from, as `{"installations":{"<login>":{"installation_id":…,"token":"ghs_…","expires_at":…}}}`;
  the broker's profiles file declares it and its read profile, the same name with `_READ` after it, each with `"value": "installations"` (`docs/deployment.md` gives the two)

- `LEGION_E2E_REVIEW_APP_KEY_COMMAND`

  shell text that prints the review App's PEM private key on stdout, which the run runs once, on the driver, in the operator's own environment, and the daemon never runs.
  It may therefore read the operator's `HOME`, their own gcloud or kubectl configuration and any variable of their shell:
  it is their command, run where they ran the script.
  What it prints goes to the run's own `review/key.pem`, mode 0600 in a directory of mode 0700, and the review App's `private_key_command` is `cat -- '<that file>'`, the shape a Legion reviewer pod is configured with (`deploy/kubernetes/daemon/legion.yaml.example`, `private_key_command: cat ./review-app.pem`).

  The key route requires this input and gives it no default.
  This repository is public (`AGENTS.md`), so it names no store that holds the key.
  [`claude-backend-tmux.sh`](#claude-backend-tmuxsh) alone reads its absence as a choice: that of its proxy route, on which no review App runs and the review role acts as the implement App (`write_github_apps --proxy`, below).

  `require_app_inputs review` refuses a value that is unset, empty or whitespace alone.
  A key command is arbitrary shell text — a `cat` of a file, an `awk` between two markers, a deployment's own secret-store client — so no shape every legitimate command has exists and no positive test can stand.
  The guard is therefore the refusal of the common pastes of the key where its command goes, and it takes every other value:
  it refuses a value that is a PEM, one that is base64 of a PEM, and one with three or more lines that are 40 or more base64 characters alone.
  Each test reads its text with the whitespace, the surrounding quotes and a leading byte-order mark taken out, and the line test one leading `>` as well, so an indented paste, a quoted one, one a mail client quoted line by line, one behind a mark an editor left and a key wrapped at the 76 columns `base64` prints by default are the same value here.
  The `>` earns its own strip: a key quoted with `> ` before each line holds no line that is base64 alone, so it passed, and `sh` then read each of its lines as a redirection and created an empty file named after that line in the working directory — key text on disk under names no relay can mask, which jj snapshots when a proof runs from the repository root.
  One `>` is taken off, not every one, so a paste quoted twice (`>> ` before each line) is still taken and still writes its lines to disk that way.
  Each refusal is its own message, which names the input and prints no part of the value.
  A command that names a PEM marker is still a command, `awk '/-----BEGIN/,/-----END/' <file>` among them, and so is one carrying a long base64 word.
  The PEM test is a prefix test — it refuses a value whose text, read that way, begins `-----BEGIN`, and that one begins `awk` — and the two base64 tests ask for base64 characters and nothing else: 200 or more of them as the whole value, or three lines of 40 or more apiece, which is a key's shape and no realistic command's, since a PEM body line is 64 such characters and a `base64` line 76.
  A paste none of the three catches is run: `sh` echoes back the lines of it that it cannot run, and the key relay below masks a PEM's armour and the body lines of a key at its usual width, but not every shape a key can arrive in.

The three other inputs default to this deployment's own Apps, `legion-implementer` (App ID 5341240, secret `LEGION_IMPLEMENT_APP`, agent tier: no person's grant) and `legion-reviewer` (App ID 5341243), which the lib holds in one place (`default_implement_app_id`, `default_implement_app_secret`, `default_review_app_id`), so a run here sets the key command alone.
The review App has no default credential, since the only credential it takes is a key.
The input that named a broker secret for that App is retired, and a run that still exports it is refused by name when the review role is read, with the key command to set in its place.
A deployment with its own Apps gives the two ids, stores the implement App's credential as a broker github-app secret, declares its two profiles and names the first, and writes a key command for the review App.
A deployment whose broker serves no profile under the default's name for the implement App must set `LEGION_E2E_IMPLEMENT_APP_SECRET`:
the broker otherwise serves nothing under the name the default gave, and the check fails naming that role and the input to set.

Two key commands an operator might give, as examples and not as values any script here holds:

- from the deployment's own secret store, whose names this repository keeps out, so they stand in angle brackets:
  `gcloud secrets versions access latest --secret=<secret> --project=<project>`

- from a Secret of the cluster's `legion` namespace, whose name and key this repository neither creates nor names anywhere, so they stand in angle brackets too:
  `kubectl -n legion get secret <secret> -o jsonpath='{.data.<key>}' | base64 -d`

Either prints the PEM on stdout, which is all the run reads of it.
The run runs that command once, in `prerequisites`, before it writes anything;
the key file it writes then lasts the whole run, because the daemon runs the `cat` of it at every load of a configuration whose App credentials it resolves, which is every daemon start and not `legion config check` or `legion state --config` (`internal/config`, `Load` and `LoadForValidation`).
The operator's own command is run neither then nor by the check, so a command that works once in their shell is enough, and no environment of theirs stands between what `check_github_apps` proves and what the daemon loads.

`require_app_inputs ROLE...` reads each role's inputs, taking the default for an id or the implement secret that is unset, and fails naming the input that is set but malformed:
an id that is not a number of at most 12 digits, or a secret name that is not letters, digits and underscores of at most 64 (so it is safe in a shell command and as a variable name, and a pasted token is refused by its length).
A refusal never prints the value.
For the review role it applies the key command's own refusals above, and refuses a run that still exports the retired `LEGION_E2E_REVIEW_APP_SECRET`, naming the key command to set in its place.
With both roles read it also refuses one id for both Apps.
The proxy route's caller reads the implement role alone, since both roles act as that App there, and every other caller's read is unchanged by that route.
`app_token_command NAME` prints the token command for the profile `NAME`, `P=NAME${LEGION_GITHUB_READ_ONLY:+_READ}; agent-secrets "$P" --ttl 12h --reason=legion-live-proof-github-app-token ${LEGION_GITHUB_OWNER:+--target "$LEGION_GITHUB_OWNER"} -- printenv "$P"`, whose `${…}` expansions the daemon's `sh` expands:
the daemon sets `LEGION_GITHUB_OWNER` to the owner it needs a token for (empty for every installation), which `--target` narrows the profile to, and `LEGION_GITHUB_READ_ONLY` to `1` for a read-only token, which asks for the read profile `NAME_READ` and holds what that profile names, cut to what the installation holds, and it asks for no narrowing by repository, so a release reaches every repository the owner's installation holds.
The `--ttl 12h` is the deployment example's (`docs/deployment.md`): a deployment may hold a role's github-app secret at human tier, a request of one naming no lifetime gets 15 minutes, and the daemon renews a lease about 40 minutes after it mints one, so without the flag every renewal of such a run would wait for a person again, where with it the approver reads the twelve hours on the card and decides them for one profile and target.
The broker reuses a live grant only for the same profile and target, so a human-tier profile on such a command needs one decision per profile and owner, up to 2N+1 every twelve hours for N owners, and while one waits, the request for another owner is refused `REQUEST_PENDING`, which the daemon retries as it retries exit 75.
It depends on nothing but `NAME`.
`write_github_apps [--key-dir DIR | --proxy OWNER/REPO] ROLE...` writes `$work/github-apps.yaml`, the `github_apps` block a run's `legion.yaml` includes as it is:
each role gets an `app_id` and exactly one credential field, which is what the daemon admits (`packages/daemon/internal/config/stage3.go`, `readGitHubApp`).
Without `--proxy`, the implement App uses `app_token_command` and the review App uses a `private_key_command` that reads the run's own key file, `cat -- 'DIR/review/key.pem'`, in any POSIX `sh` (busybox's included).
The daemon never runs the operator's own key command.
A call that writes the review role must take the proxy route, which has no key file, or give its key directory with `--key-dir`.
A call naming both routes is refused before it writes anything.
`--key-dir DIR` resolves the key here:
this call runs `LEGION_E2E_REVIEW_APP_KEY_COMMAND` once, on the driver, in the caller's own environment, into `DIR/review/key.pem` (0600, in a directory of mode 0700, through `app_token_mint_key`), before a line of the block is written, so a key command that fails leaves no block behind either, and the implement App's `token_command` still runs `agent-secrets`.
`DIR` must be a path the caller's cleanup removes unconditionally, on every exit, since the App's private key is in it:
not the evidence directory, and not a workspace a failing run keeps for debugging — the rule [`lib/install-key-file-model-route.sh`](#libinstall-key-file-model-routesh)'s own `--key-dir` states for the model key, and the reason is the same.
`--proxy OWNER/REPO` is the proxy route, for a run whose secrets broker serves no review App, as a Legion issue pod's serves none, which [`claude-backend-tmux.sh`](#claude-backend-tmuxsh) takes where no review App key command is given:
every role acts as the implement App, whose inputs alone the last `require_app_inputs` must have read, and with both roles written the block sets `one_app_for_both_roles: true`, the daemon's setting that takes one App for both roles and refuses two ids under it (`stage3.go`, `readGitHubApps`).
Each role's `token_command` is `app_proxy_token_command`'s: for the account `OWNER`, which `LEGION_GITHUB_OWNER` names in any case or leaves empty for every installation, it runs a nested `agent-secrets GITHUB_WRITE --target OWNER/REPO --ttl 1h` run, or `GITHUB_READ` under `LEGION_GITHUB_READ_ONLY`, and prints `{"installations":{"OWNER":{"installation_id":1,"token":<that run's placeholder>,"expires_at":<now + 50 minutes>}}}`, and for any other account `{"installations":{}}`, asking the broker nothing.
The daemon checks no form of a release's token, and in token mode an installation id only counts rate use and finds a stale lease, so the fixed id serves;
the daemon renews a lease once fewer than 20 minutes remain on it, 30 minutes in, while the nested grant still holds.
`jq` prints the release from its own environment, so the placeholder is in no argv, and a run that set none fails naming the profile.
A placeholder works only through the airlock proxy of a run that holds it, its own or one it is nested in, so the caller's daemon runs inside an `agent-secrets GITHUB_WRITE --target OWNER/REPO` run, and `check_github_apps` runs its proof inside one of its own (below).
`OWNER` must be a GitHub login and `REPO` a repository's name, since the command carries both in its shell text, and the call sets `github_apps_proxy` to `OWNER/REPO`.
It refuses, writing nothing, a role the last `require_app_inputs` did not read, and the block it writes names commands, never a token and never a key.

On the key route, [`claude-backend-tmux.sh`](#claude-backend-tmuxsh) writes `$work/app-key/review/key.pem` with mode 0600 in a directory of mode 0700, and `$work` is a `mktemp -d` under `$TMPDIR` when set, or `/tmp` otherwise.
Owner-only there is the operator's own uid, so every process of that uid can read the key, the proof's agent panes included:
a pane runs as the operator, and an agent's own bash can `cat` that file.
The proof's `EXIT` trap removes the key directory first and unconditionally, before anything slower in the teardown can hang, and `app_key_left`, which the trap calls at its end, is what holds it to that:
the lib's own check that the directory the removal was to take is gone, failing the run when it is still there — `FAIL cleanup: the review App's private key remains in <dir>` on stderr.
A private key never expires, so a run that leaves one behind leaves a usable credential on the driver whatever else its teardown did, and fails itself for it.
A run killed outright — `SIGKILL`, a crashed host — runs no trap at all, so the key stays where it was written until a person removes it:
nothing later in that run removes it, that check never runs, and no run after it removes it either, since [`lib/leftovers.sh`](#libleftoverssh) refuses an earlier driver's leftovers by naming what is still running and removes no directory.
An operator whose run died that way removes that run's `$work` themselves, the path the run prints when it keeps one.
The model key command under `$work/model-gateway-key` has had that same lifetime and that same reach all along ([`lib/install-key-file-model-route.sh`](#libinstall-key-file-model-routesh)):
it bakes in `--key-file`'s resolved path, so anyone who can run it reads that key, it sits in the same `$work` under the same uid, and the trap of each proof that installs that route removes it first and unconditionally, just above the key directory.
This is the same exposure an operator already takes for the model key, written here for the App key too.

The key passes from its command's `sh` child to a temporary file of the same directory, and `mv` renames it over the file, so a reader sees the whole old file or the whole new one;
a mint that fails or prints nothing leaves no temporary file, keeps the last good file, and fails the run naming the App by its role and id, the file the key was to be written to and what went wrong — never a byte of the key.
A `DIR` holding anything but letters, digits and `_ . / -` is refused by `write_github_apps --key-dir`, since the credential command carries it in its shell text.

`app_token_redact_key` relays the stderr of the key command `app_token_mint_key` runs, whole lines only and at most `app_token_release_limit` bytes.
A value that was a key itself rather than a command reaches `sh`, and `sh` echoes back the lines it cannot run.
It masks GitHub token forms, a PEM armour marker, `-----BEGIN…` or `-----END…`, whole or cut to its first word by the shell that echoed the line, and a run of base64 characters too long for an ordinary message to carry: 20 or more of them where the run holds an upper-case letter or a digit, as the base64 of a key does, and 40 or more otherwise, which leaves a lower-case path in a message as it is.
What is masked is settled by the text of a line and not by the shape of the value that produced it, and everything else of the line is passed on, so a command that failed still tells the operator what went wrong in its own words — a secret store's refusal, a missing file — which is all they have, since this script names no store of theirs.
A path or an identifier in a command's own error message can come back partly masked — `gcloud`'s `projects/1234/secrets/<name>` loses everything up to the name's first `-`, so `projects/1234/secrets/legion-review-key` reads `[redacted key]-review-key`, since `/` is a base64 character and the run holds a digit.
That is the relay doing its work on a run it cannot tell from a key's, not a value the run corrupted: the command received what the operator wrote, and the masking is of the message alone.

What the key relay does not mask is a run shorter than those bounds, and a key can end in one.
A PEM's last body line is `4*ceil((DER length mod 48)/3)` characters, so a key whose DER length leaves 12 bytes or fewer in its last group ends in a line of 16 characters or fewer, which this relay passes.
Measured, the RSA-2048 keys GitHub issues end in 24 characters (PKCS#8) to 56 (PKCS#1), RSA-3072 the same, RSA-4096 32 and 60, an EC P-256 key 36 (SEC1) or 56 (PKCS#8), and RSA-1024 PKCS#8 keys ended in 12 and in 16;
a key of its own carries a DER length of its own, which moves each of these a few characters.
A key re-wrapped below 20 columns, or broken up every 16 characters, passes line by line for the same reason.
A fragment that short rebuilds no key, and the bound stays at 20 rather than dropping lower, where the mask would take the ordinary words of a message instead.
So what a paste the guard misses costs the run is a masked line apiece for the lines a key is wrapped at — a PEM body line is 64 base64 characters and a `base64` line 76 — and, where that key ends in a line of 16 characters or fewer, that last line in the run's kept transcript.

When a line of the key command's stderr reaches the operator is decided by the stages between the command and the run's: where every stage is prompt — the probes below took their flags, or the awk refused one and reads a line at a time anyway — each line reaches the run's stderr as it is written, so a key command's first line reaches the operator while that command is still running, and otherwise it waits until the stage holding it fills its own buffer or the command exits.
`app_token_mint_command` builds the pipeline out of the `head -c` that cuts the stream at one byte past the limit, a NUL replacement, `app_token_stderr_bound` and `app_token_redact_key`, and each of those stages can hold a line it has already read until its own buffer fills or its writer closes:
`head` and `tr` write their stdout through stdio, which is fully buffered on a pipe, so each holds the first line until its buffer has filled or its input has ended, unless it is run under `stdbuf -o0`;
the bound and `app_token_redact_key` are awk, and mawk, which is awk on a Debian devbox and in this pod, reads a pipe a block at a time unless it is given `-W interactive`, the flag that has it read a line at a time and write each line out as it goes, where gawk and busybox awk read a line at a time already.
The buffers are in series, so one stage left buffered holds the line by itself, and each flag is taken by a probe of its own, `app_token_flag_taken`, which runs that flag exactly as the pipeline runs it, once where the lib is sourced, and takes it only when that run exits 0 and writes nothing at all to stderr — a warning is an answer that must be refused, since it would be a line of the relay's own in the channel it exists to keep readable.
Where a tool refuses its flag — an `awk` that answers `-W interactive` with a warning, as gawk and busybox awk do, or a host with no `stdbuf` for the probe to run — that tool is run bare and nothing says so: such an awk reads a line at a time anyway, and a `head` or `tr` left buffered holds a line until the stage holding it fills its own buffer or the command exits.
A `stdbuf` that cannot preload its libc shim into the host's libc (musl) is the quiet half of the same thing: it runs the program, exits 0, says nothing and leaves the stage buffered as before, so the probe takes a prefix that does nothing.

`app_token_stderr_bound` passes on whole lines while their bytes stay within the limit, drops the line that crosses it, reads nothing after it and leaves a marker, which `app_token_mint_command` turns into the status 123 the mint's refusal names (`app_token_mint_reason`).
The NUL replacement, a `tr '\000' '?'`, sits between that cut and the bound because mawk under `-W interactive` drops everything from a NUL byte to the end of its line and joins what is left to the next line:
without it the bound counts fewer bytes than arrived and reads a line that is two lines joined, so a command whose stderr holds NUL bytes writes far more than the limit with no overflow refusal, and the bound's promise that every line it passes is whole is not kept.
A credential command's stderr is not promised to be text, so those bytes are replaced rather than trusted to be absent, and that stage is unbuffered for the reason the cut before it is.

`check_github_apps ROLE...` runs [`lib/app-logins.ts`](#libworkflowsh) `--roles` over `$work/github-apps.yaml` and fails the check unless each App's one credential gives a token whose GraphQL viewer is an App's bot, `<slug>[bot]`, and GitHub's `GET /apps/<slug>`, under that token, answers the configured id and the write permission the role's work needs (the implement role's `contents`, the review role's `checks`):
a token GitHub does not take is refused by GitHub's 401, an answer naming another id is refused naming both ids, and an App without its role's write permission is refused by it.
Legion's own two Apps each hold `contents` and `checks` at write (GitHub's `GET /apps/<slug>` answered so for `legion-implementer` and `legion-reviewer`), so the configured id is what tells those two apart, and the implement App passes the review role's check where one App runs both roles.
Two roles on one App are refused, as the daemon refuses them at boot, unless the block sets `one_app_for_both_roles: true`.
Where `github_apps_proxy` is set, `lib/app-logins.ts` runs inside an `agent-secrets GITHUB_WRITE --target <that repository> --ttl 1h` run, since the placeholder each `token_command` prints works only through such a run's proxy, which Bun's `fetch` reaches by the run's `HTTPS_PROXY` and trust variables.
The implement App's `token_command` releases that token, and the review App's `private_key_command` prints the PEM that signs an RS256 App JWT, under which `GET /app/installations` names an installation of the App and `POST /app/installations/<id>/access_tokens` mints that installation's token, so a key-configured App is held to every observation a token-configured one is.
A broker that serves no github-app secret under the name the implement role gave refuses that role's token command outright (`UNKNOWN_SECRET`, `no agent secret has this name`), the one failure of this check whose fix is an input and not GitHub.
`lib/app-logins.ts` reads that refusal out of the run it already makes, asking the broker nothing of its own, since a probe of a human-tier secret would raise a person's approval card, and names the role and the input to set in place of its reason for that one failure:
`LEGION_E2E_IMPLEMENT_APP_SECRET` for the implement role, and for a review role, which a hand-written `github_apps.yaml` can still give a `token_command`, the key command `LEGION_E2E_REVIEW_APP_KEY_COMMAND` and the `private_key_command` that reads it, since that App asks the broker for nothing.
It reads the whole of the command's stderr, so a refusal the client prints under a line of its own is named the same way, and `agent-secrets`' own lines reach the run's output as they are written, redacted of every token form before anything sees one.
The key that command prints, and the App JWT it signs, stay in `lib/app-logins.ts`'s own memory: neither is printed, written to a file, or handed to another process.
No key enters the script's shell or an argv:
it passes from the command's stdout to an owner-only file under `$work/app-key`, and the command the block carries reads that file.
A run refuses before its first write anywhere:
the Claude Code backend proof checks both Apps (`read_app_logins`).
The checks run in the C locale whatever the caller's, so a UTF-8 locale does not admit fullwidth digits or accented letters.
`require_app_inputs` also fills `app_key_unsets`, the `env` argument list (`-u NAME` …) every proof passes to a process it starts, so no such process inherits an App credential, the proof human's included.
It strips the implement App's two profile names, the one the input names and its read profile, when that role is read — the review App has no broker secret — and the implement default's two;
`LEGION_REVIEW_APP`, the broker secret that released the review App's tokens before its key replaced them;
`GH_REVIEW_APP_PRIVATE_KEY_B64`, the variable an older recipe's `private_key_command` read that key out of;
`LEGION_E2E_REVIEW_APP_KEY_COMMAND`, which this lib alone reads and whose value may be a key itself, since the refusals above turn back the common pastes but a value that holds a key and still runs — a one-line `printf` of a PEM — is taken, and no process a run starts needs it;
and every exported variable whose name holds `PRIVATE_KEY`.
`lib/github-apps.test.ts` drives the functions under a stage script's shell options against a stand-in GitHub that serves GraphQL's viewer, `GET /apps/<slug>` and the two App-JWT routes a key proof takes, those two to a request signed with that App's own key, with a stand-in `agent-secrets`:
the defaults, an unset input taking its default, an empty one refused rather than read as a choice of the default, a malformed one refused by name with its value unprinted, the review App's key command required and an unset, empty or blank one refused by name, a run that still exports the retired review secret input refused by name, a key command that is the key itself refused with no part of the key printed and the same PEM behind a leading newline or space refused the same way, one that is the key as a single base64 word and one that is the key as `base64` wraps it at 76 columns each refused with no line of it printed, a command that reads the key between its PEM markers and one carrying a long base64 word each taken as the command it is, `app_token_command`'s text, the read profile it asks for and the `--target` it passes only when the daemon sets each variable, `write_github_apps` refusing an unread role and writing the daemon's block (the implement App's `token_command`, the review App's `private_key_command`), `app_key_unsets` leaving no App secret in a child's environment, an answer naming another App id refused naming both ids, a secret the broker does not serve failing the check by its role and its input, the same refusal below the first line of the command's stderr failing it the same way, no token and no key in any message, and a match accepted (`lib/app-logins.test.ts` holds the rows over the helper beneath them: a role's missing write permission refused, a failed token command named by its field, exit code and stderr, that command run without the NATS seeds and with owner, repositories and read-only empty, an App proved from its key, its two JWT routes asked before the viewer, refused there too for another id or a missing permission, and its key command named by its field, exit code and stderr when it fails or prints nothing, and two roles on one App taken where the block sets `one_app_for_both_roles: true` and refused where it sets it false or not at all; `lib/claude-backend-choices.test.ts` holds the proxy route's rows: its block, its token commands' releases, and its proof run inside a stand-in airlock run);
the six shapes a pasted key arrives in — quoted, behind a byte-order mark, its header line gone, behind `openssl`'s Bag Attributes, behind an `export`, and base64 in one word — each refused by name with no part of the key printed, a key quoted with `> ` before each line refused too with the directory the run ran from left empty, and the commands operators write taken whatever they mention, however many lines they have and whatever they redirect;
the same six put straight into the variable the key mint reads, as a guard that missed a shape would leave them, with no 20-character head of any line of the key, or of the key's `base64`, reaching the run's output or the file it wrote — 20 is the bound below which the key relay passes a run — and the key relay masking a line's PEM armour and base64 while the command's own words pass on;
the key command's first line reaching the run's stderr while that command is still running, read as it arrives rather than after the exit, with the key the command printed after it still reaching its file whole; the relay writing nothing of its own, the run's stderr holding the command's one masked line and nothing besides, proved behind a stand-in `awk` that warns when it is given `-W` and is the host's own awk otherwise, first on `PATH` for that row alone, since the awk here takes `-W interactive` without a word and a probe that wrongly accepted a warning would pass the row against it; and a key command whose stderr holds NUL bytes bounded at a megabyte all the same, refused with 123, leaving no key file, with the lines that fitted relayed and masked, no NUL byte in the run's stderr and the token the command wrote after them not relayed at all;
and `write_github_apps --key-dir` running the key command once, here, and writing a block that reads the file it wrote, a failed or empty key command leaving no file, a call that writes the review role without `--key-dir` refused naming the flag and writing nothing, the flag given twice refused, the key reaching its own file and nothing else, and a credential directory unsafe in shell text refused.
`app_key_left` names a key directory a teardown left behind on stderr, and says nothing once it is gone.

## lib/claude-transcript.sh

What a Claude Code backend proof judges in its implementer's transcript, Claude Code's own session JSONL.
[`claude-backend-tmux.sh`](#claude-backend-tmuxsh), whose transcript is a file on the devbox, sources it after [`lib/workflow.sh`](#libworkflowsh).

```sh
. "$root/scripts/e2e/lib/claude-transcript.sh"     # sourced, never run
```

The caller defines `transcript_since OFFSET`, which prints the transcript's bytes past OFFSET bytes (OFFSET 0:
all of it) and fails when it cannot read them:
the tmux proof `tail`s its local file.
Every predicate here reads the transcript through it alone.
The caller also sets `issue`, `repo` (the smoke repository), `transcript` (the implementer's transcript, which a failure of `legion_handoff_in` names) and `stall_offset` (the transcript's size when it told the implementer to stall), and defines `note` and `fail`;
`wait_for_phase`, `role_handoff`, `assert_round_handoff`, `assert_handoff_record` and `smoke_commit_files` are `lib/workflow.sh`'s.
The file sets `stall_reminder_needle`, a sentence of `owedReminder` in `packages/pi-shared/src/phase-stall.ts`, the only reminder text ("This reminder repeats at the end of every turn"), which the caller's notes name.

| function | does |
| :--- | :--- |
| `claude_entries OFFSET` | prints one line per entry past OFFSET: `assistant`, or `user <its text>` with its content's text and every run of whitespace squeezed to one space |
| `stop_hook_reminded OFFSET` | one user entry past OFFSET holds both `Stop hook feedback` and `stall_reminder_needle` |
| `reminded_turn_continued OFFSET` | an `assistant` entry follows that reminded entry |
| `reminded_or_completed OFFSET` | `stop_hook_reminded OFFSET`, or `handoff_recorded` |
| `report_stall_entries` | a `timeout_hook`: notes the first 200 characters of each entry since `stall_offset` |
| `legion_handoff_in` | the whole transcript holds a `tool_use` of a tool named `…__legion` whose input names `handoff_complete`, and a `tool_result` for it that is not an error |
| `resumed_reply_names OFFSET MARKER` | an assistant text block past OFFSET holds MARKER, as a fixed string |
| `implementer_handoff` | prints the commit of `issue`'s implementer's handoff, with the issue in `implementing` or `testing` (`role_handoff`): the completion of implementing moves the issue to `testing` in the same step |
| `handoff_recorded` | `implementer_handoff` prints a commit |
| `assert_implementer_handoff SECONDS` | the checkpoint after the instruction to open a pull request and complete implementing: waits SECONDS for `testing` with `wait_for_phase`'s own bound, sets `commit` to the implementer's handoff read in `testing`, and holds `assert_round_handoff` and `assert_handoff_record` for round 0, no path under `.legion/` in the commit, exactly one pull request open on `legion/<issue>` (the daemon refuses a completion of implementing with none, `HANDOFF_NO_PULL_REQUEST`) and `legion_handoff_in` |

## lib/kind-sandbox.sh

A throwaway kind cluster running Agent Sandbox's controller under gVisor, for a live proof of the Sandbox runtime on an amd64 Linux host.
`burstable-kind.sh`, `controller-sweep-kind.sh`, `share-volumes-kind.sh`, `shared-clone-kind.sh`, `cache-remake-kind.sh` and `issue-pod-start-kind.sh` source it.

```sh
. "$root/scripts/e2e/lib/kind-sandbox.sh"     # sourced, never run
```

The caller defines `note` and `fail`, which exits, and calls `kind_sandbox_teardown` from its `EXIT` trap, with the status [`lib/run-verdict.sh`](#librun-verdictsh)'s `run_status` gives the run, so a run a signal ended keeps the cluster's evidence as a failed run does.
`LEGION_E2E_KIND` names the kind binary when it is not on `PATH`.

Each item below names a function, then what it does.

- `kind_sandbox_install_kind WORK`

  downloads kind v0.33.0 into `WORK`, checks it against its sha256 and makes it the kind the lib runs (`kind_bin`), with that release's default node image, `kindest/node:v1.37.0`, as `.github/ci-images.yaml` copies it by digest (`kind_node_image`), which `kind_sandbox_create` then names;
  `shared-clone-kind.sh`, `cache-remake-kind.sh` and `issue-pod-start-kind.sh`, which e2e.yaml runs on a GitHub-hosted runner, call it, and the other kind proofs use the kind on `PATH` and its default node image

- `kind_sandbox_create NAME WORK [VOLUMES]`

  creates the cluster `NAME`, its kubeconfig a file of `WORK` (`kind_kubeconfig`) and its context `kind-NAME` (`kind_context`);
  creates the `legion` namespace and checks kind's `standard` storage class.
  `VOLUMES`, where given, is a host directory that holds the node's local-path volumes, the ones that class makes: a kind `extraMounts` entry puts it at `/var/local-path-provisioner`, where kind's provisioner writes each volume, so a proof whose volumes outgrow the disk of docker's own storage puts them on a disk with room (`issue-pod-start-kind.sh`).
  `kind delete cluster` leaves the volumes' files there, for the caller to remove; without `VOLUMES` the cluster is made with no configuration file, and its volumes are on the node's own disk

- `kind_k ARGS…`

  `kubectl` against that kubeconfig and context alone, so the caller's kubeconfig and its current context are never read

- `kind_sandbox_install_agent_sandbox WORK`

  applies Agent Sandbox v1.0.3's release manifest, pinned by sha256, and waits for its controller's rollout

- `kind_sandbox_install_gvisor WORK`

  installs gVisor's dated release, pinned by sha512, into the node's containerd as the `runsc` handler with a `gvisor` RuntimeClass, and fails unless a `runtimeClassName: gvisor` pod's `dmesg` says `Starting gVisor`.
  The pod's whole log is read before it is matched: kubectl writes a log in several writes, so under the caller's `pipefail` a `grep -q` that exits at its first match lets kubectl die of `SIGPIPE` and fails the check on a log that holds the line

- `kind_sandbox_load_image IMAGE`

  pulls `IMAGE`, which must be named by digest, into the node's containerd, so a pod's start never waits on a registry

- `kind_sandbox_internal_kubeconfig FILE`

  writes the kubeconfig a container on the kind network reads, whose server is the node's address on that network

- `kind_sandbox_on_kind NAME WORK OPTION… -- COMMAND…`

  runs `COMMAND`, a static binary of `WORK`, in a busybox container named `<the cluster>-NAME` on the kind network beside the node, with `--cpus 2 --memory 2g`, `WORK` mounted at its own path, the caller's user and each `docker run` `OPTION`:
  the pods reach the kind network's containers, while a host firewall can drop what they send the host at the network's gateway.
  The container is busybox as `.github/ci-images.yaml` copies it by digest (`kind_busybox`), and the caller's `EXIT` trap removes it by its name;
  `shared-clone-kind.sh`, `cache-remake-kind.sh` and `issue-pod-start-kind.sh` run their launch drivers in it

- `kind_sandbox_worker_image COMMIT`

  prints the worker image of `COMMIT` by digest: the digest the registry gives `ghcr.io/cybermonklabs/legion-worker:sha-<the first 12 hex of COMMIT>`, which `worker-image.yaml` publishes, read with an anonymous pull token that reaches `curl` on its standard input, never on an argv.
  It fails where ghcr.io gives no token, and returns 1, printing nothing, where the registry has no such tag, so the caller fails naming the tag and what publishes it:
  `shared-clone-kind.sh` and `cache-remake-kind.sh` ask it for `HEAD` where `LEGION_E2E_IMAGE` is unset, and `issue-pod-start-kind.sh` for each arm's commit

- `kind_sandbox_teardown STATUS EVIDENCE`

  when `STATUS` is not 0, writes the cluster's pods, the `legion` namespace's Sandboxes, volume claims, events and container logs to `EVIDENCE/cluster-at-failure.txt`; then deletes the cluster.
  It does nothing before `kind_sandbox_create` named a cluster, or once kind lists the cluster as gone;
  a listing that fails says neither, and the cluster is deleted all the same.
  kind's whole cluster list is read before the name is matched, for the reason the gvisor check's log is: kind writes a line per cluster, and a lookup that killed kind before its last line would leave the cluster running as one already gone

## lib/live-daemon-proof.sh

The run a whole-daemon live proof makes around its driver.
Every entry script that sources this file differs from the others only in what its driver proves, so each sets its own values and makes this run.
[`approved-version-news.sh`](#approved-version-newssh) makes it twice, once for each of its parts, each in a subshell rather than as its last command, since it reads each run's outcome and the driver's output to count the checks and the runs and to judge its negative control.
`busy-relaunch-delivery.sh --base-commit <rev>` makes it once over a `git archive` of that commit instead, in a subshell whose `root` is that tree, so the run's exit trap is the subshell's and the script goes on to read the run's `proof.log`.
`left-session-claims.sh --base-commit <rev>` and `production-check-look-id.sh --base-commit <rev>` make it the same way.
[`merger-queued-conflict.sh`](#merger-queued-conflictsh) makes it once, under the label `merger queued conflict runs`, in a subshell rather than as its last command, and hands it the driver its `plan` check built, since it reads the run's outcome and the driver's output to count the runs and judge each scenario's control.
[`lib/live-rig.sh`](#liblive-rigsh) sources this file too, and makes a run of its own rather than this one: it takes this file's `begin`, `note`, `pass`, `refuse` and `fail`, `build_daemon_driver`, `require_test_pg_dsn` and `require_nats_server` (below), and the helpers this file sources (`transcript_to`, `run_verdict`, `run_end` and `go_tests_passed`).

```sh
. "$root/scripts/e2e/lib/live-daemon-proof.sh"     # sourced, never run
live_daemon_proof LABEL SLUG TEST EVIDENCE [TIMEOUT [DRIVER [STAMP]]]    # the script's last command, or a subshell's, as above
```

An entry script whose driver runs this checkout's `dispatch` CLI (`handoff-records.sh`, `left-session-claims.sh`, `step-records.sh`, `plan-ratings.sh`, `merger-queued-conflict.sh`) calls `require_dispatch_cli` between the two lines above: it refuses a host with no `bun` on PATH or no `node_modules` at the checkout's root with `FAIL prerequisites: …` and exit 1, before the run builds or starts anything, and exports `LEGION_E2E_REPO_ROOT`, the checkout the driver builds Dispatch from and runs the CLI out of.
`left-session-claims.sh --base-commit <rev>` calls it inside the subshell of its base run, once `root` names the base tree, so the base run builds Dispatch and the listener from that tree and runs its CLI.

`check_jj` fails the run with `FAIL <check>: …` and exit 1 unless the jj the daemon runs, `LEGION_JJ_PATH` where it is set and the `jj` on `PATH` otherwise, is 0.38 or later, read from `jj --version` as the daemon's boot reads it.
[`approved-version-news.sh`](#approved-version-newssh) and [`merger-queued-conflict.sh`](#merger-queued-conflictsh) call it in their `arguments` checks, since each of their runs boots the whole daemon, whose boot refuses an older jj.

`key_leaks KEY_FILE EVIDENCE` prints how many times the key in the file `KEY_FILE` occurs in the evidence directory `EVIDENCE`, and nothing of the key: `grep` reads what it looks for from a pipe, and only the count of matches leaves it.
It looks for the key's first 8 characters, or, where the key is a JWT (three base64url parts joined by dots), for its header, the part before its first dot, since a JWT's first 8 characters are those of every JWT whose header names its algorithm first.
It turns the shell's xtrace off for itself (`local -`) before it reads the file, so a run under `bash -x` traces no part of the key, and it fails, printing no count, where the key file cannot be read or holds nothing.
[`approved-version-news.sh`](#approved-version-newssh) and [`merger-queued-conflict.sh`](#merger-queued-conflictsh) call it in their `key-leak` checks, the first for a key file's key alone.

`build_daemon_driver OUT [STAMP]` builds every proof's driver, the daemon package's `-tags e2e` test binary, from `root`'s `packages/daemon` into `OUT` (`go test -c -tags e2e ./internal/daemon`).
With a `STAMP`, the merge order `scripts/daemon-contract-order.sh --stamp` prints, it adds `-ldflags "-X github.com/sjawhar/legion/daemon/internal/api.contractOrder=<STAMP>"`; with none, or an empty one, it adds no flag and the binary numbers its entries by id.
The `driver` check builds with it, and so does a caller that builds the driver before the run and hands it over as `DRIVER`.

`require_test_pg_dsn` and `require_nats_server` are the two parts of `prerequisites` that [`lib/live-rig.sh`](#liblive-rigsh)'s run makes too, so both runs make them in the same words.
Each caller hands `require_test_pg_dsn` its own list of the tools that must be on PATH, `python3` among them, since the loopback guard runs it.
`require_test_pg_dsn TOOL...` refuses, through `refuse` (exit 2), a `LEGION_TEST_PG_DSN` that is unset, fails, through `fail` (exit 1), for each `TOOL` that is not on PATH, and then, once it has unset `PGHOSTADDR`, `PGSERVICE` and `PGSERVICEFILE`, refuses one whose host is not loopback (`require_loopback_env`), in the order each run made those checks before.
`require_nats_server` sets the caller's `nats_bin` to `LEGION_E2E_NATS_BIN`, or, when that names none, to `nats_version` installed with `go install` into the run's own GOBIN, `$work/bin`, by the toolchain's own `go` under its own `GOROOT`, since mise's go shim replaces a caller's `GOBIN` and an activated shell exports mise's Go's `GOROOT`.
It fails, through `fail` (exit 1), when it can install none or `nats_bin` names no executable, and notes the server's `--version`.

The caller sets `set -euo pipefail` and `root`, the checkout.
`live_daemon_proof` starts the transcript ([`lib/transcript.sh`](#libtranscriptsh)) in the evidence directory, then runs the four checks each script's section lists
— `prerequisites`, `broker`, `driver` and `proof` — each printing `== <check>`, what it observed and `ok <check> (<s>s)`, and the first that fails `FAIL <check>: <why>`.
That failure ends the run with exit 2 when it refuses an input of the caller's, and with exit 1 otherwise.
`prerequisites` refuses two inputs: a `LEGION_TEST_PG_DSN` that is unset, and one whose host is not `127.0.0.1`, `localhost` or `::1`, which [`lib/loopback-dsn.sh`](#libloopback-dsnsh)'s `require_loopback_dsn` reads before the driver is built and before the broker starts.
It also unsets `PGHOSTADDR`, `PGSERVICE` and `PGSERVICEFILE` before that call, so nothing the run starts reads one.
Exit 2 covers one fault of the host as well: [`lib/loopback-dsn.py`](#libloopback-dsnpy) refuses every DSN where the machine has no libpq, and this file answers that refusal as it answers the other two.
The refusal line tells that case apart, and names libpq and the package to install.
That guard reads the caller's DSN in the shell, and it reaches no further.
The `driver` check then builds the test binary (`build_daemon_driver`, with `STAMP` when the caller gives one), or notes the one `DRIVER` names and builds nothing.
That binary reads every DSN it builds from `LEGION_TEST_PG_DSN` back with pgx before anything connects or creates, which is the second of the two frames that hold the run to the server its caller named.
`DatabaseURL` in `packages/daemon/internal/testpg/testdb/testdb.go` is where that frame is written, and the comment above `require_loopback_dsn` in [`lib/loopback-dsn.sh`](#libloopback-dsnsh) is where this one is.
On any exit it stops the `nats-server`, removes the work directory and prints its last line through [`lib/run-verdict.sh`](#librun-verdictsh).
That line is `LABEL e2e: PASS in <n>s (evidence: <dir>)` only when `live_daemon_proof` reached its own last statement, `run_end`, and the shell exits 0.
Every other exit prints `LABEL e2e: FAIL at <check> after <n>s (evidence: <dir>)` on stderr.
A run that ended before its last check with status 0 says so on the line before, and exits 1, or with the signal's status when a signal (TERM, INT or HUP) ended it: bash runs the exit trap with status 0 then, so the status alone would read such a run as a pass.

| argument | is |
| :--- | :--- |
| `LABEL` | the run's name in its last line: `busy relaunch delivery`, or `busy relaunch delivery at <sha12>` for its negative control's base run, `child adoption`, `conflict no takeover`, `behind entry fence`, `phase entry converge`, `handoff records`, `left session claims`, or `left session claims at <sha12>` for its negative control's base run, `register gate basis`, `parent waits`, `review range`, `merge wait readable`, `step records`, `plan ratings`, `plan guidance control` and then `plan guidance`, `owner steps`, `owner steps client`, `experiment`, `approved version news part one`, `approved version news part two`, `merger queued conflict runs`, `provider error retry`, `claim compaction`, `role prompt rule`, `late completion`, `sub architect`, `production check look id`, or `production check look id at <sha12>` for its negative control's base run |
| `SLUG` | the name of the run's own files under `TMPDIR` (or `/tmp` when it is unset): the work directory `legion-e2e-SLUG.<pid>.*`, which holds the broker's store and, where the `driver` check builds one, the driver binary `SLUG.test`, and the evidence directory `legion-e2e-SLUG-evidence.*` when `EVIDENCE` is empty |
| `TEST` | the one test the driver runs (`-test.run '^TEST$'`); `proof` fails unless the driver prints its own `--- PASS: TEST (` line, read by `go_tests_passed` ([`lib/go-tests-passed.sh`](#libgo-tests-passedsh)), so a driver that skipped, or a pattern that matched nothing, is no pass |
| `EVIDENCE` | the evidence directory the script's own variable names (`BUSY_RELAUNCH_DELIVERY_EVIDENCE_DIR`, `CHILD_ADOPTION_EVIDENCE_DIR`, `CONFLICT_NO_TAKEOVER_EVIDENCE_DIR`, `CONFLICT_MERGER_EVIDENCE_DIR`, `BEHIND_ENTRY_FENCE_EVIDENCE_DIR`, `PHASE_ENTRY_CONVERGE_EVIDENCE_DIR`, `HANDOFF_RECORDS_EVIDENCE_DIR`, `LEFT_SESSION_CLAIMS_EVIDENCE_DIR`, `REGISTER_GATE_BASIS_EVIDENCE_DIR`, `PARENT_WAITS_EVIDENCE_DIR`, `REVIEW_RANGE_EVIDENCE_DIR`, `MERGE_WAIT_READABLE_EVIDENCE_DIR`, `STEP_RECORDS_EVIDENCE_DIR`, `PLAN_RATINGS_EVIDENCE_DIR`, `PLAN_GUIDANCE_EVIDENCE_DIR`'s `control/` and `run/`, `OWNER_STEPS_EVIDENCE_DIR`, `OWNER_STEPS_CLIENT_EVIDENCE_DIR`, `EXPERIMENT_EVIDENCE_DIR`, `PROVIDER_ERROR_RETRY_EVIDENCE_DIR`, `CLAIM_COMPACTION_EVIDENCE_DIR`, `ROLE_PROMPT_RULE_EVIDENCE_DIR`, `LATE_COMPLETION_EVIDENCE_DIR`, `SUB_ARCHITECT_EVIDENCE_DIR`, `PRODUCTION_CHECK_LOOK_ID_EVIDENCE_DIR`, a `part-one.*` or `part-two.*` directory inside `APPROVED_VERSION_NEWS_EVIDENCE_DIR`, and a `runs.*` directory inside `MERGER_QUEUED_CONFLICT_EVIDENCE_DIR`), or empty for a fresh one; kept and printed, it holds `transcript.log`, the broker's `nats.log`, the daemon's own `daemon.log`, which the driver writes through `LEGION_E2E_DAEMON_LOG`, and the driver's `proof.log` |
| `TIMEOUT` | the driver's own deadline (`-test.timeout`), `20m` when it is not given or is empty; `approved-version-news.sh` gives part two 9 minutes for each run its pick makes and 20 more, since the driver bounds each run at eight minutes, and counts no base run of `a4` or `answers` in a run that picks no arm; `merger-queued-conflict.sh` gives 22 minutes for each run its pick makes and 20 more, since the driver bounds each run at twenty minutes |
| `DRIVER` | a driver the caller built with `build_daemon_driver` before the run, which the `driver` check notes and does not build again, and which the run does not remove; not given, or empty, the check builds one into the work directory; `approved-version-news.sh` hands both its parts the driver its `plan` check built, in a run of both parts, `merger-queued-conflict.sh` hands its run the driver its `plan` check built, and every other entry script gives none |
| `STAMP` | the merge order the check builds the driver with (`build_daemon_driver OUT STAMP`); not given, or empty, the driver numbers its entries by id; [`owner-steps-client.sh`](#owner-steps-clientsh) alone gives one, and a handed `DRIVER` is built with the order its caller chose |

The drivers share their Go harness the same way:
`internal/daemon/live_proof_test.go` (no build tag, so the package's ordinary `go test` builds it too) holds the broker and log variables (`LEGION_E2E_NATS_URL`, `LEGION_E2E_DAEMON_LOG`);
the configuration the daemon boots with (`newLiveProof` reads `LEGION_E2E_NATS_URL`, skips when it is unset, and builds the workflow configuration around it);
the stream the daemon's intake consumes;
the Dispatch board stand-in (`liveDispatch`, in `internal/daemon/dispatch_board_test.go` beside it, which holds each issue's status, parent and labels and 404s an issue it does not hold), which the drivers of `handoff-records.sh`, `review-range.sh`, `late-completion.sh`, `step-records.sh`, `plan-ratings.sh`, `plan-guidance.sh`, `owner-steps.sh`, `owner-steps-client.sh`, `approved-version-news.sh` and `merger-queued-conflict.sh` replace with the real Dispatch server;
the store; the seeding of a tree into the next free admission slots (`admit`);
and the envelope, `processed_events` and notice reads and writes a step makes, the notices read by the issue whose architect they tell (`architectNotices`), and GitHub's merge of a pull request (`publishMergeOf`).
`register-gate-basis.sh`'s driver takes the two variables alone from that file and runs on the person-handover rig of `internal/daemon/person_handover_scratch_dispatch_test.go` instead, which `newPersonHandoverRigOn` points at the script's broker and checkout.
`left-session-claims.sh`'s driver runs on that rig too, beside the Envoy listener `startSessionsListener` starts (in `internal/daemon/approved_version_news_sessions_setup_live_test.go`), and runs the CLI through `handoff-records.sh`'s `liveCLICheckout`, `cliShell` and `dispatchCLI`.
The drivers of one issue on an open pull request (`behind-entry-fence.sh`'s, `conflict-no-takeover.sh`'s, `conflict-merger.sh`'s, `phase-entry-converge.sh`'s and `parent-waits.sh`'s) share more of it (`liveIssueProof`), in `internal/daemon/live_issue_proof_test.go`, which carries `//go:build e2e` because no untagged test calls it: that issue's seed and the daemon's boot over the fake runtime, each role's registered session and the turns a step plays on its connection (`liveSession`, `liveClaimant`), GitHub's stand-in for the pull request at the head last pushed (`liveGitHub`), and the envelopes of a push to the issue's branch, GitHub's synchronize and a push onto the base.
`conflict-no-takeover.sh`'s and `conflict-merger.sh`'s drivers share more again (`conflictLive`), in `internal/daemon/conflict_live_test.go`: the daemon's log kept in memory as it is written, what each role topic of the issue took since a step's baseline, the merge-forward messages the daemon logged, the wait for the outbox to have published every message of the issue, the read of a role's connection that must stay silent, the pull request's record of its conflict and its merge forward, and the base branch's rules GitHub answers for a conflicting head.
`review-range.sh`'s driver embeds `handoff-records.sh`'s rig, in `internal/daemon/handoff_records_live_test.go`: Dispatch started and its project made (`startOnDispatch`), the issues created and seeded (`createIssue`, `seedIssues`), the daemon booted (`boot`), and each claim brought to ready and driven over the worker stream (`handoffClaimant`).
`merge-wait-readable.sh`'s and `review-range.sh`'s drivers publish the review App's review, the implementer's push and GitHub's synchronize through one copy of each envelope (`publishReviewAs`, `publishPushOf`, `publishSynchronizeOf`), and `merge-wait-readable.sh`'s and `conflict-merger.sh`'s publish CI's settlement through one (`publishSettlementOf`), in `internal/daemon/github_envelopes_live_test.go`, which carries `//go:build e2e` because no untagged test calls it.

## lib/live-rig.sh

The run a live proof on the daemon's rig ([`RIG.md`](../../packages/daemon/internal/daemon/RIG.md)) makes around its driver: the run [`lib/live-daemon-proof.sh`](#liblive-daemon-proofsh) makes, but with the Envoy listener release production pins, built from its own commit, the NATS grants production renders, and the panes' model the proof asks for.
[`live-rig-smoke.sh`](#live-rig-smokesh) makes it.
It sources `lib/live-daemon-proof.sh`, for `begin`, `note`, `pass`, `refuse`, `fail`, `build_daemon_driver`, the two parts of its `prerequisites` that `live_daemon_proof` makes too (`require_test_pg_dsn` and `require_nats_server`), and `go_tests_passed`, which that file sources, and [`lib/process-tree.sh`](#libprocess-treesh), for `marked_processes`, `stop_marked_processes` and `proc_describe`.

```sh
. "$root/scripts/e2e/lib/live-rig.sh"     # sourced, never run
live_rig_proof LABEL SLUG PATTERN EVIDENCE [EXPECT [MODEL]]    # the script's last command
```

The caller sets `set -euo pipefail` and `root`, the checkout, and calls `live_rig_proof` as its last command ([`lib/run-verdict.sh`](#librun-verdictsh) says why).

| argument | is |
| :--- | :--- |
| `LABEL` | the run's name in its last line: `live rig smoke` |
| `SLUG` | the name of the run's own files under `TMPDIR` (or `/tmp` when it is unset): the work directory `legion-e2e-SLUG.<pid>.*`, which holds the run's own git repository, the two pinned trees, the listener binary, the driver and the driver's own `TMPDIR`, and is removed on any exit, and the evidence directory `legion-e2e-SLUG-evidence.*` when `EVIDENCE` is empty |
| `PATTERN` | the driver's `-test.run`; the top-level test it names is the one `proof` reads |
| `EVIDENCE` | the evidence directory the script's own variable names (`LIVE_RIG_SMOKE_EVIDENCE_DIR`), or empty for a fresh one; kept and printed, it holds `transcript.log`, the driver's `proof.log`, `model.txt`, `listener.txt` (both pins, the image, where each commit was fetched from and the binary's build information), `listener-build.log` (every fetch and build of `pinned-listener`), `grants.json`, and what the driver writes beside `daemon.log`: the daemon's log, the nats-server's `nats.log` and each pane's log under `panes/` |
| `EXPECT` | `pass`, the default, holds that the driver exited 0 and printed the test's own `--- PASS` line; `fail` only that it ran the test |
| `MODEL` | the model the proof's panes take their turns from, `standin`, `gateway` or `either`, the default (`live_rig_model`) |

Each of its five checks prints `== <check>`, what it observed and `ok <check> (<s>s)`, and the first that fails prints `FAIL <check>: <why>` and ends the run, with exit 2 for an input of the caller's and exit 1 otherwise.
`proof` is the one exception: its failure is printed, `teardown` still runs, and the run then exits 1, so a driver that failed is read for the processes it left too.

| check | what it holds |
| :--- | :--- |
| `prerequisites` | `go`, `git`, `bun`, `awk` and `python3` on PATH; `LEGION_TEST_PG_DSN` set and on a loopback host (`require_test_pg_dsn`, exit 2 otherwise), with `PGHOSTADDR`, `PGSERVICE` and `PGSERVICEFILE` unset first; the checkout's `node_modules`, which the driver packs the panes' two plugins through; an executable `LEGION_OMP_PATH` (exit 2 otherwise); `EXPECT` `pass` or `fail` (exit 2 otherwise); the model (`live_rig_model`), which it exports as `LEGION_E2E_RIG_MODEL` and writes to `model.txt`, with a gateway run's key file readable; and the nats-server `LEGION_E2E_NATS_BIN` names, or `nats_version` installed with `go install` into a GOBIN of the run's own (`require_nats_server`); it notes `go version`, `$LEGION_OMP_PATH --version` and `nats-server --version` |
| `pinned-listener` | the five pins of `packages/daemon/internal/testenvoy/pinned.go` (`live_rig_pin`), each revision a full commit; each pinned commit fetched into a git repository of the run's own (`live_rig_fetch`) and checked out detached in a directory of its own; in the listener's tree, `bun install --frozen-lockfile --ignore-scripts --filter './' --filter './packages/contracts'` at its root and `bun run gen:go` in its `packages/contracts`, the image's order, which must leave its tracked files as they were, then `CGO_ENABLED=0 go build` of `./cmd/listener` in `packages/envoy`, stamped with its commit (`testenvoy.PinnedBuild`), each go command of a pinned tree with `GOWORK` unset; `listener.txt`; the binary's build information held to `vcs.revision=<PinnedRevision>` and `vcs.modified=false`, as `testenvoy.CheckPinned` holds the driver's listener, since Go reads `vcs.modified` from the tree's whole status, its untracked files among them; and `lib/live-rig-grants.go` copied into the grants tree's `packages/envoy/infra` and run there for the machine `legion-rig`, into `grants.json` with its `revision` added |
| `driver` | the daemon package's `-tags e2e` test binary (`build_daemon_driver`) |
| `proof` | the driver, with `-test.run PATTERN`, `-test.timeout` `LIVE_RIG_TEST_TIMEOUT` (`90m` when it is unset), and an environment that holds none of the caller's own Envoy, Dispatch, NATS or Oh My Pi session variables, since the run may be inside an agent's session; it fails when the pattern matched no test or the test skipped, and with `EXPECT` `pass` when the driver exited non-zero or printed no `--- PASS` line for the test (`go_tests_passed`) |
| `teardown` | after the driver exits, whatever its status: no process of the run is left (`live_rig_leftovers`); it waits up to 10 s for one the driver's cleanup has just signalled, and one still there then fails the check, each named, and is ended (`stop_marked_processes`), that sweep run with SIGHUP ignored (`live_rig_cleanup`'s comment in [`lib/live-rig.sh`](lib/live-rig.sh) says why) |

Once its transcript runs, the run exports `LEGION_E2E_RUN`, its work directory, so every program it execs after carries the run's mark ([`lib/process-tree.sh`](#libprocess-treesh)'s `run_marks`): the driver and, through it, the listener, the nats-server and every pane.
The EXIT trap (`live_rig_cleanup`) ends every process of the run still alive (`stop_marked_processes`), removes the work directory, and prints the last line through [`lib/run-verdict.sh`](#librun-verdictsh): `LABEL e2e: PASS in <n>s (evidence: <dir>)` only for a run that reached `run_end`, and `LABEL e2e: FAIL at <check> after <n>s (evidence: <dir>)` for every other.
That sweep runs with SIGHUP ignored, for the reason `live_rig_cleanup`'s comment in [`lib/live-rig.sh`](lib/live-rig.sh) gives.

- `live_rig_model MODEL`

  prints the model a run of a proof that asks for MODEL takes, `standin` or `gateway`.
  `either` is the gateway when `LEGION_E2E_MODEL_KEY_FILE` or `LEGION_E2E_MODEL_KEY_COMMAND` is set, and the stand-in when neither is.
  It refuses with exit 2, the reason on stderr, a gateway run that names no base URL (`LEGION_E2E_MODEL_BASE_URL`, else `ANTHROPIC_BASE_URL`) or no key, a stand-in run that names a key, which nothing would read, and any MODEL but the three.
  `prerequisites` unsets both key variables for a stand-in run.

- `live_rig_fetch_source ROOT SHA`

  prints where the run fetches the commit SHA from: `checkout` when the git of ROOT, the checkout, holds it, else the public repository, `https://github.com/cybermonklabs/legion.git` (`live_rig_repository`).
  A hosted checkout is one commit deep, so there it is the public repository.

- `live_rig_fetch REPO ROOT SHA DIR`

  fetches SHA, one commit deep, into REPO, a git repository of the run's own, from where `live_rig_fetch_source` says, checks it out detached at DIR, a worktree of REPO, and prints that source.
  A fetch from the checkout names its git directory by path, so it only reads it, and asks protocol v2, whose upload-pack hands over a commit that no ref names.
  No credential helper runs and no prompt is shown, and REPO runs no background gc or maintenance, so no process of the run outlives the fetch.

- `live_rig_leftovers DIR`

  prints one `proc_describe` line for each process of the run under DIR still alive (`marked_processes`), nothing when none is, and fails with 2, saying why on stderr, when the machine's processes could not be read, which is never the same as none.

- `live_rig_pin NAME`

  prints the value `pinned.go` gives the constant NAME, read from its line of a const block.

`live_rig_render_grants`, `yes` as this file sets it, is `no` for a caller that sets it after sourcing this file and before `live_rig_proof`, as `live-rig-smoke.sh --leave-out grants` does: `pinned-listener` then writes no `grants.json` and still names its path to the driver, which refuses it.
Either way, `pinned-listener` first removes any `grants.json` an earlier run left in the evidence directory, and fails with `rm`'s reason where it cannot, so the driver reads this run's own or none.

[`lib/live-rig.test.ts`](lib/live-rig.test.ts) (`bun test scripts/e2e/lib`) takes `live_rig_model`, `live_rig_fetch_source`, `live_rig_fetch`, `live_rig_leftovers` and `live_rig_cleanup` out of the library by name and runs each under the entry scripts' `set -euo pipefail`, in an environment of `PATH` and the row's own variables alone:
`live_rig_model` takes the stand-in for `either` with no key, the gateway for `either` with a key file or a key command, and `ANTHROPIC_BASE_URL` where no base URL is named, and refuses with exit 2 the gateway with no base URL or no key, the stand-in with a key, and a model it does not know;
the fetch's source is the checkout for a commit its git holds and the public repository for one it does not, and a fetch from a scratch checkout checks the commit out detached, one commit deep, in the run's own repository, and leaves the checkout's refs, objects and every file under its `.git` as they were;
`live_rig_leftovers` names a process started with the run's mark and none once it has ended;
and `live_rig_cleanup`, the EXIT trap, run with [`lib/process-tree.sh`](#libprocess-treesh) and [`lib/run-verdict.sh`](#librun-verdictsh) sourced, in a shell that leads a session of its own (`setsid --wait`), as an agent's bash tool starts an entry script, ends two processes that carry the run's mark, one in the shell's own process group and one in a session of its own, and prints the run's `FAIL at proof` last line, though the row's own `kill` sends the shell's group SIGHUP and then SIGCONT after the sweep stops the first, as an issue pod's kernel does and Linux does not.
No row reaches the network.

## lib/h2-settings.ts

Whether a front proxy in front of Dispatch advertises HTTP/2 extended CONNECT (`SETTINGS_ENABLE_CONNECT_PROTOCOL`, RFC 8441).
Dispatch's live updates ride one WebSocket per tab on a connection of its own;
a proxy that advertises it lets a browser open that socket as a stream of the page's shared HTTP/2 connection instead, where the never-ending request dispatch://INFRA-258 fixed can come back.
Run it against a deployment's front proxy:

```sh
bun scripts/e2e/lib/h2-settings.ts https://<dispatch host>/     # exit 0: not advertised
```

It offers `h2` and `http/1.1` over TLS as a browser does and prints one JSON line:
`url`, `alpn` (the protocol the server chose, `false` for none) and `settings` (the server's SETTINGS as Node's HTTP/2 client reads them, `null` without HTTP/2).
It exits 1 when `settings.enableConnectProtocol` is true, naming the origin on stderr;
0 when it is false or the server speaks no HTTP/2; 2 on a usage error, or when it has no answer: a TLS or certificate failure, or no SETTINGS within 10 s.
Certificates are verified, so a proxy behind a private CA needs `NODE_EXTRA_CA_CERTS`.
`h2-settings.test.ts` (`bun test scripts/e2e/lib`) runs it against a TLS server that writes a SETTINGS frame advertising extended CONNECT by hand (the pinned Bun's `http2.createSecureServer` sends none), against a local `http2.createSecureServer` that does not advertise it, against an https server with no HTTP/2, against a certificate it cannot verify, and against two servers that answer nothing
— one that chooses h2 and sends no SETTINGS, one that never finishes the handshake — which it leaves after the 10 s deadline with exit 2.

## lib/dispatch-live-events.ts

A Dispatch deployment's event feed as a page reads it, for the production check after a deploy.
It opens `/ws/live`, subscribes the event feed and writes one JSON line per frame until an event matches `--until` (exit 0) or `--timeout` seconds pass (exit 1);
Dispatch's refusal of the feed is printed on stderr (exit 1), a usage error exits 2:

```sh
bun scripts/e2e/lib/dispatch-live-events.ts --url https://<dispatch host> \
  --bearer-file <token file> --since <event id> --until '"state":"answered"' --timeout 70
```

`--user <email>` takes the place of `--bearer-file` against a server in header identity (the e2e harness), and `--cookie-file <file>` against one in cookie identity:
the file holds the `Cookie` request header a browser signed in to the deployment sends it, copied from the developer tools' Network panel.
`--from-whoami` starts the feed where a page starts its first one (INFRA-292):
it reads `GET /auth/whoami` as that person, prints `{"whoami": {"event_head": <id>, "login": …}}`, waits `--subscribe-after <s>` seconds (`{"subscribing_in": <s>}`) and subscribes from that `event_head`, so a write committed in the wait - after whoami answered, before the socket opened - is replayed to it;
whoami names a person, so it takes `--cookie-file` or `--user` and no `--since`.
The lines are `{"event": …}` for each event, `{"close": <code>, "reason": …}` and `{"resubscribed": <cursor>}` around each reopen - a socket closed at its age (`4001`) or a restart (`1012`) reopens at once, anything else after a backoff - `{"ended": <reason>, "resubscribed":
<cursor>}` where Dispatch drops the feed and leaves the socket open, and `{"duplicate": <id>}` for an event at or below the cursor, which is written once as an event and never again.
The cursor is Dispatch's own `events_start.since` at every subscribe, since Dispatch starts a feed at what it was asked or below it, never above:
a `--since` past its head, and a resume across a reset of its event log, both start lower, and the events after that start are new rather than duplicates.
So an audit that counts the `event` lines counts each event once, however often the feed reopened.
`dispatch-live-events.test.ts` (`bun test scripts/e2e/lib`) runs it against a Bun websocket server that rotates, ends the feed, repeats events, clamps a start and answers whoami a head under a cookie.

## lib/dispatch-keyed-comment.ts

The production check of Dispatch's keyed writes: a comment whose first answer is lost lands once.

```sh
bun scripts/e2e/lib/dispatch-keyed-comment.ts --url https://<dispatch host> \
  --bearer-file <token file> --issue <scratch issue key> [--cli]
```

It reads `/healthz` and fails unless the body says `idempotency_keys: true` (a 503's body included:
the field is a fact of the build), then posts one comment on the issue it names as the bearer's session (`--session <id>`, `deploy-check-<uuid>` by default).
Without `--cli` it posts the comment twice under one `Idempotency-Key`, as a page whose first answer was lost asks again, and requires the repeat to be Dispatch's stored `201` with `Idempotency-Replayed: ?1`, the same comment id and the key echoed on both.
With `--cli` this checkout's `dispatch comment` (`packages/envoy-client/bin/dispatch.ts`, under `DISPATCH_HOST=omp` and a scratch `HOME`) posts it through a proxy on `127.0.0.1` that forwards everything and hands the command a gateway's `502` page in place of Dispatch's answer to its first comment POST;
the command must ask again under that POST's key, be answered the replay and exit 0.
Either way the issue must then hold exactly one comment with the check's body.
Each step prints one JSON line (`healthz`, `post` or `proxy` and `cli`, `comments_with_body`), then `{"ok":true}` and exit 0;
a failed check prints `{"failed": "<why>"}` and exits 1, a usage error exits 2.
The comment stays on the issue, so name a scratch one.
`dispatch-keyed-comment.test.ts` (`bun test scripts/e2e/lib`) runs it against a stand-in Dispatch that keys comments, one that makes every POST, a `/healthz` without the field and a `503` with it, and with `--cli`.

## lib/dispatch-thread-pages.ts

The production check of an issue's thread pages, `order=activity` on `GET /api/v1/issues/{key}/comments`, `/messages` and `/asks`, and of a reply's quote: Verification's `c-production` runs it once production serves the merge.

```sh
bun scripts/e2e/lib/dispatch-thread-pages.ts --url https://<dispatch host> \
  --bearer-file <token file> --issue <scratch issue key> \
  --walk <issue key> [--walk <issue key>...] --weigh <issue key> [--weigh <issue key>...] \
  --time-comments <issue key> --time-messages <issue key> --time-asks <issue key> [--session <id>]
```

The probe names no issue of its own: every key comes from a flag, since this repository is public.
Every flag but `--session` is required, `--walk` and `--weigh` may each be given more than once, and every other flag is given once.
It runs four steps in this order and stops at the first that fails.

The walk reads, on each `--walk` issue, every page of `comments?order=activity&person=in`, `messages?order=activity&person=in`, `messages?order=activity&person=none` and `asks?order=activity&thread=1`, following each `before` until it is null.
It requires the walk to hold the threads that R2, R4 and R5 select from the issue's lists read with no `order` (the ask list with `thread=1`), in their order, each with the `last_activity_at` R2 gives it: the newest `created_at` of its entries, and for an ask also the `at` of the answer and of the resolution it holds now, in UTC and cut to microseconds.
It requires each page's `remaining` to be the number of threads the walk reads after that page, and 0 exactly on the page whose `before` is null.
On the comment page, a thread is held where a person (an author of the kind `user`) wrote in it, where its first comment has an anchor, or where a reply in it shows `reply_block.quote`.
A reply to a block of a post since deleted shows no `quote`, since every answer leaves it out (R8) while the page reads the stored one.
So where such a reply, whose `reply_block.deleted_at` is set, is all that could put a thread on the comment page, the probe cannot tell, accepts the thread on the page or off it, and counts such threads as `either_way`.
On the message pages, a thread whose root the issue's daemon wrote, `legion-daemon:` and the issue's project key, is on neither page.

The weigh reads, on each `--weigh` issue, All's three first pages, `comments?order=activity&person=in`, `messages?order=activity&person=in` and `asks?order=activity&thread=1`, with `Dispatch-Trees: 1`.
It requires each to hold `threads`, `before` and `remaining` and no other member, and each row to equal the row R2 builds for its thread from the lists read with the same header, but for `last_activity_at`.
It prints each page's bytes, and their total against R7's 630,000 bytes as a measurement that fails nothing (`over_bound`), beside the bytes of `GET /api/v1/issues/{key}` and `GET /api/v1/issues/{key}/events?order=desc&limit=200` read with the same header.

The walk and the weigh judge each read against the issue's lists read before the step's reads of that issue and again after them, and only where the two agree, since a busy issue gets writes while it is read.
The two agree for a walk where they select the same threads, and for a page where they give its threads the same rows.
A read whose lists differ is made again, up to three tries, the lists read after one try's reads being the lists read before the next try's, and a read with no try whose lists agree fails its step.

The timing makes the seven first-page reads of R7, each with `Dispatch-Trees: 1`: All's three, Mine's three with `author=` a person's login, and Agents' `messages?order=activity&person=none`.
The comment reads are of the `--time-comments` issue, the message reads of the `--time-messages` issue and the ask reads of the `--time-asks` issue.
Mine's login is the person with the most entries on that issue's list of the route, or, where no person wrote on that one, on the first of its other lists, in the order comments, messages, asks, that a person wrote on, the smaller login at a tie;
an issue no person wrote on fails the step.
An ask's entries are R2's: the ask, each comment whose `ask_id` names it, and the answer and the resolution it holds now.
Each read makes 5 warm-up reads and 30 timed ones, and the step fails where the nearest-rank 90th percentile of the time to the first byte is above 200 ms.
That time includes the network from where the probe runs, so it is more than the time at the server.

The quote step writes on `--issue`, as the bearer's session (`--session <id>`, `thread-pages-check-<uuid>` by default), a comment and an issue message whose one block holds the word `quokka` twice.
It replies to each block with `quote` `quokka` and `occurrence` 1, and requires both values back in `reply_block` from `GET /api/v1/comments/{id}` and `GET /api/v1/issues/{key}/messages/{id}` of each reply.
The four posts stay on the issue, so name a scratch one.

Each step prints one JSON line per read it judges (`walk` per page, `weigh` per page and one total line per issue, `time` per read with its `p90_ms`, `quote` per read-back), then `{"ok":true}` and exit 0.
A failed step prints `{"ok":false,"step":"<step>","read":"<method and path it read>","why":"<why>"}` and exits 1, and a usage error exits 2.
A build before the pages answers the bare list to `order=activity`, so against it the probe prints `{"ok":false,"step":"walk","read":"GET /api/v1/issues/<key>/comments?order=activity&person=in",…}` at its first page read.
A step fails where a read answers other than `200`, or `201` for a write, where a page read answers the bare list or no page, where a walk leaves out, adds, reorders or misdates a thread, and where a page's `remaining` is not the number of threads after it.
It fails too where a page holds another member or a row the lists do not give, where no try's lists agree, where a timed read's percentile is above 200 ms, and where a reply's read-back holds no `quote` or another one.
`dispatch-thread-pages.test.ts` (`bun test scripts/e2e/lib`) runs it against a stand-in Dispatch whose pages agree with its lists, one whose comment page leaves out the thread the lists cannot tell, one that answers the bare list, one whose page leaves out a thread, one whose page's `remaining` is one too many, one whose first comment list misses a reply, one whose first pages weigh over 630,000 bytes, one whose pages hold another member or another row, one whose Agents page answers late and one whose read-back holds no `quote`, and without each required flag.

