#!/usr/bin/env bash
# cluster.sh: the Dispatch load test on a full-size copy of Dispatch, its Postgres, the Envoy
# listener and a three-pod NATS JetStream hub in a Kubernetes namespace, driven from a Legion
# worker pod (INFRA-598). It installs the copy from manifests/, seeds it, runs loadgen steps from a
# runner pod inside it, samples every copy container's cgroup, collects, and removes the copy.
#
#   cluster.sh up --namespace NS --storage-class SC --dispatch-commit SHA --pg-major 18
#                 --production-repo OWNER/REPO [--pg-volume 100Gi] [--listener-image REF]
#                 [--stored-order-source SHA | --stored-order-checker-commit SHA]
#                 [--browsertype-commit SHA] [--dispatch-memory 32Gi]
#       Refuses, before it creates anything, a commit with no ghcr.io envoy:<commit> image (naming
#       the newest first-parent ancestor that has one), a --pg-major other than 18 or one that
#       differs from production's dispatch/main.go databaseVersion, an image tag that does not resolve to a
#       digest, a stored-order checker it cannot build (below: a --dispatch-commit that this
#       checkout's git store does not hold; a dispatch tree without the stored-order command and
#       no --stored-order-source, or with it and a --stored-order-source; a source without
#       INFRA-707's files or registration; a dispatch subcommand table without the registration's
#       anchor; a build failure, naming the commits and the compiler's first error), and a
#       --browsertype-commit that the git store does not hold, whose tree has no
#       packages/envoy/loadtest/browsertype or whose built browsertype has no -protect or no
#       -person flag (below), a loadgen that does not build or whose oidc-mint -h lists no
#       -sub <subject>=<file>, a prebuilt one's too (Dispatch's identity at the copy's listener,
#       and Prebuilt binaries, below), a
#       --pg-volume that is not a whole number of Gi
#       or is above the 240Gi the namespace's quota leaves beside NATS's three 20Gi claims, a
#       --dispatch-memory that is not a whole number of Gi from 1 to 96, and a session id that is
#       no Kubernetes label value (The session label, below).
#       Refuses with exit 2 while the lock ConfigMap
#       dispatch-loadtest-lock exists. Then takes the lock, mints the copy's own token issuer
#       (Dispatch's identity at the copy's listener, below), installs the copy (Postgres 16 CPU /
#       60Gi on a --pg-volume data volume, default 100Gi, Dispatch 16 / --dispatch-memory, default
#       32Gi, which state.json keeps as dispatch_memory for every later render, listener 500m /
#       512Mi, the token issuer 50m / 64Mi, NATS 3 × 2 / 4Gi, runner 8 / 16Gi), checks that the
#       listener admits Dispatch's token and takes a send's role mark from it, copies the
#       loadgen and (with --browsertype-commit) the static browsertype of that commit for browser
#       typing (below) that it built before the lock into the runner, starts the heartbeat and
#       the sampler, and prints each copy container's requests and limits and the size of the
#       Postgres data volume.
#   cluster.sh seed --namespace NS            loadgen seed, seed-refs and seed-finish, then the template
#                                             database dispatch_seed.
#   cluster.sh step --namespace NS NAME FACTOR [--duration 10m | --schedule 0.5x:60s,10x:60s,...]
#                   [--reads-only] [--typing [--typing-peers 2] [--typing-rate 5] [--typing-docs 20]]
#                   [--open-docs M]
#       Reset, then one loadgen run at FACTOR × (4 events/s, 60 requests/s) with the
#       series-sessions count (--reads-only: 0 events), then the crash check, the stored-order
#       check, cgroup-merge, tables. --typing adds browser typing, and --open-docs M the
#       open-documents drive beside the load (both below).
#       --schedule changes the rate inside the window (loadgen run -schedule: each segment's
#       factor multiplies FACTOR's rates, and the window is the segments' total, so it takes no
#       --duration); summary.json then carries the recovery after the last drop.
#       FACTOR may be fractional (8.5). Postgres's write-out counters (pg_stat_bgwriter, and
#       pg_stat_checkpointer from Postgres 17) go into pg-stats-before.json and pg-stats-after.json.
#   cluster.sh series --namespace NS [--duration 10m]   1x 2x 3x 5x 7x 10x, then 10x-reads, then
#       the refinement: loadgen curves over the series writes refine.txt (one factor per knee whose
#       bracket it can narrow, at most two per knee); each factor F runs as step <F>x for
#       --duration, then curves again, until refine.txt is empty.
#   cluster.sh soak --namespace NS [--duration 60m]     the step 10x-hour.
#   cluster.sh db-size --namespace NS CPU MEMORY        Postgres resized to the Cloud SQL tier of
#                                                       CPU and MEMORY (Gi), on the same PVC.
#   cluster.sh redeploy --namespace NS --dispatch-commit SHA   Dispatch's image only, then a reset.
#       With LOADTEST_CLUSTER_CHECKER set, that file becomes the run's stored-order checker for SHA
#       (Prebuilt binaries, below), so the steps after the redeploy check with SHA's renderer.
#   cluster.sh replay-prepare --namespace NS [--manifest FILE] [--from-dir DIR]
#       INFRA-639's LINUX replay inputs (default manifest ../replay-2026-10-26.json) into the
#       template database dispatch_replay. Refuses, before it touches the copy, a manifest whose
#       seed is null (INFRA-639's seed is not uploaded yet) or whose seed check failed (check.passed
#       not true, version_size_mismatches or anchors_outside_logged_block not 0), and an unset
#       LOADTEST_REPLAY_ISSUE, which names the issue the parts are file artifacts of (the manifest
#       names none), even with --from-dir. Then downloads
#       (or copies from --from-dir) and verifies the parts with stack.sh replay-get's code
#       (common.sh replay_get_bundle, replay_fetch_parts) under <run>/replay/; streams the dump into
#       the Postgres pod and restores it (pg_restore --no-owner --no-privileges) into a fresh
#       database dispatch; starts the listener, then Dispatch, which migrates it; waits for /healthz
#       (its schema_version), the block-index backfill and the quiet check (Dispatch below 0.05
#       cores over 30 s in the sampler's cgroup reads); stops both, runs vacuum analyze and
#       loadgen replay-checksum, and renames the database to dispatch_replay. Writes
#       <run>/replay-prepared.json, and keeps the manifest as <run>/replay-manifest.json. A
#       template of the same seed dump is reused.
#   cluster.sh replay --namespace NS NAME [--from 0] [--to 39m] [--typing [--typing-peers 2]
#                     [--typing-rate 5] [--typing-docs 20]] [--open-docs M]
#       The reset from dispatch_replay (refused without it), the bundle into the runner, then
#       loadgen run -allow-foreign -source replay at rate 1 over the sub-window, then the step's
#       after-work and loadgen codepaths beside the outage (11.1-13.8 cores, 13.8 GiB, the
#       residual <run>/replay-residual.md: replay-residual.md's lines, then the seed check's anchors
#       by placement rule and sign-flipped versions from <run>/replay-manifest.json). --typing
#       adds browser typing, and --open-docs M the open-documents drive beside the replay (both
#       below).
#   cluster.sh open-docs --namespace NS NAME --multiple M [--warmup 5m] [--duration 1h]
#                        [--updates-per-minute 1]
#       The open-documents drive alone (below), into steps/NAME: the reset, a container snapshot,
#       loadgen open-docs in the drive's Job at M × the reading's documents in project LGD, a
#       second snapshot and the crash check, then on this pod loadgen open-docs-series and
#       open-docs-judge with the target M × the reading's rows: open-docs.json, open-docs.log,
#       drive-cgroup.jsonl, series.json, judge.txt, open-docs-judge.json and REPORT.md. A drive
#       exit status other than 0, and a drive that recorded none within its wait (wait_s) and
#       needed the SIGTERM fallback, are open_docs reasons of step-failed.json. Its exit status is
#       the judge's, once every file is written: 0 on a pass, 1 on a miss; a SIGTERM that ends the
#       hold one cadence (15 s) or more before the window's end is a miss too. Refuses,
#       before it touches the copy, an M that is not a whole number from 1 to 100, a --warmup
#       that is not 0 or a whole number of s, m or h, a --duration that is not a whole number of
#       them, an --updates-per-minute not above 0, a step directory that exists, and a pod whose
#       metadata server names no GCP project.
#   cluster.sh collect --namespace NS [--upload-issue KEY]
#       Every step in the order the steps ran (meta.json start): the cross-step STORED-ORDER.md
#       (with each step's browser typing) and TABLES.md, loadgen curves into <run>/curves over
#       every step but the phase replay's, those that ran browser typing and those the
#       open-documents drive ran in (the phase open-docs, and each step with an open-docs.json),
#       loadgen codepaths in each step directory (a replay step's beside the outage, as replay
#       runs it); then each
#       phase's step directories, and the results (curves/, TABLES.md,
#       STORED-ORDER.md, each step's CODEPATHS.md and codepaths.json), as zstd tar parts under
#       24 MiB in <run>/upload/; with --upload-issue, each part goes to that Dispatch issue. A
#       failure is reported, the rest still runs, and collect exits 1. It reads the run's
#       directory on this pod and touches nothing of the copy, so --run may name a run the lock
#       does not.
#   cluster.sh status --namespace NS          the lock, the run, its hold, its daemons and its pods.
#   cluster.sh down --namespace NS [--run ID] deletes everything labelled with the run id and the
#       lock, removes the run's hold, and waits until nothing of the run is left. A lock of
#       another run is deleted only when --run names that run. A run another PID namespace
#       started keeps its daemons: down says so, and they stop on their own (below).
#   cluster.sh hold --namespace NS [--for DURATION]   holds the run that is up for DURATION
#       (default 2h), starting its daemons again when they stopped: while the hold lasts its
#       heartbeat renews the lock with no command of the run running, so no other worker's up
#       calls it stale. Refused when no run is up.
#   cluster.sh all --namespace NS <up's flags> --profile quick|full [--manifest FILE]
#                  [--upload-issue KEY] [--keep [--keep-for DURATION]]
#       up, seed, the series, the refinement (full only), soak, replay-prepare, replay r16,
#       db-size 4 15Gi, step 1x-db4, replay r4, collect, down; any exit runs down unless --keep.
#       quick: 2 min steps, a 5 min hour, replays over 0-5m; full: 10 and 60 min, replays over
#       0-39m. A manifest whose seed is null or fails its check skips the replay phases, one
#       line each. all runs no browser typing; with --browsertype-commit and --keep, the run
#       stays up for typing steps and replays named by the caller, held (--keep-for, default 2h,
#       valid only with --keep) so it does not go stale while they are typed; cluster.sh hold
#       extends that hold.
#
# The session label: every pod of the copy -- each Deployment's and StatefulSet's pod template and
# the bare runner pod -- carries theorem.dev/omp-session=<session> (SESSION_LABEL) beside
# dispatch-loadtest/run=<run id> and dispatch-loadtest/role, so the compute spend accounting
# (agent_spend) charges its cost to the session that ran up. The session is the first of
# OMP_SESSION_ID, DISPATCH_SESSION_ID and PI_SESSION_ID that is set and not empty, the order this
# repository's builds Jobs take for their own (up_session). up records it in state.json (session),
# and every render of a manifest takes it from there, so the pods a later command of the run makes
# (db-size's Postgres, redeploy's Dispatch) carry the session that ran up, whoever runs them. up
# refuses, before it creates anything, a value that is no Kubernetes label value (at most 63
# characters, letters, digits, '-', '_' and '.', beginning and ending with a letter or digit),
# naming the variable. With none of the three set (a person running cluster.sh by hand), up says
# so in one note, state.json records session null, and no pod carries the label.
#
# The stored-order checker: up builds a static envoy-dispatch from --dispatch-commit's own tree
# (git archive of this checkout's git store, built in a scratch directory), so the checker's
# renderer is the one Dispatch runs. A dispatch tree without the stored-order command
# (packages/envoy/cmd/dispatch/storedorder.go) needs --stored-order-source SHA, refused otherwise:
# that commit's INFRA-707 files (internal/dispatch/docs/storedorder.go,
# cmd/dispatch/storedorder.go) are copied into the scratch copy, and its stored-order entry of
# cmd/dispatch/subcommands.go's table is inserted after the dispatch tree's table opener `var
# subcommands = []subcommand{` (refused when that line is not there exactly once). The escape
# --stored-order-checker-commit SHA builds the checker wholly from SHA instead; up warns that its
# renderer may differ from Dispatch's and records renderer_matches false. state.json stored_order
# records dispatch_commit, built_from (the commit whose tree was built), overlay_source (or null),
# overlay_files, registration (the file the overlay edited, or null), renderer_matches and the
# binary's sha256; up builds the checker before it takes the lock.
#
# Prebuilt binaries: a build is heavy work for the pod that drives the copy, so two variables let
# the caller build elsewhere (a cluster Job) and name the results. LOADTEST_CLUSTER_LOADGEN names a
# static loadgen, which up copies to the run's loadgen in place of its go build of ./loadtest, and
# checks before the lock as it checks the one it builds (loadgen_mints).
# LOADTEST_CLUSTER_CHECKER names a static envoy-dispatch built from the tree the checker would be
# built from (above), which up copies in place of build_at_commit and redeploy installs as the
# checker of the commit it deploys. up refuses, before it creates anything, a variable that names
# no executable file. The caller vouches for the tree a prebuilt checker came from, so state.json
# stored_order records prebuilt true beside the commits up was given.
#
# The stored-order check (INFRA-707's oracle): after each step's and each replay's loadgen run,
# while Dispatch still runs, the runner runs the checker's `stored-order --since <meta.json
# window_start>`, with the copy's DATABASE_URL on its standard input (never on a command line),
# within STORED_ORDER_SECONDS. A step that typed runs it twice inside that bound: first over the
# typed documents alone (one --artifact of each), into <step>/stored-order-typed.txt and
# stored-order-typed.json, so their result stands even when the run that follows times out; then
# over every document, into <step>/stored-order.txt and <step>/stored-order.json (the checker's
# fields and its summary line, renderer_matches false when Dispatch was redeployed
# to another commit), with the bound's rest. Each call names its counts in one line. A non-zero
# exit is a correctness finding,
# not a step failure. Before the next reset drops the database, the rows of each mismatched or
# refused document (artifacts, doc_checkpoints, artifact_versions, doc_updates, doc_snapshots),
# its issue's events since window_start (issue-events-in-window), and its doc_checkpoints,
# artifact_versions, doc_updates and doc_snapshots in the template database the step was reset
# from (start-<table>) go into <step>/stored-order-evidence/<artifact uuid>/ as gzipped CSVs,
# with version-<n>.md for each mismatched version's stored markdown, through psql \copy to stdout
# in the Postgres pod, within 600 s; stored-order.json evidence names them. A failed export is
# reported, never a step failure, and the evidence is never uploaded. collect writes
# <run>/STORED-ORDER.md.
#
# Browser typing (step and replay --typing, INFRA-707's race of agent writes and browser typing):
# INFRA-707's browsertype of --browsertype-commit, refused without it, types into the K
# (--typing-docs) documents the step writes most, --typing-peers peers each at --typing-rate
# keystroke updates per second, through Dispatch's document websocket as people: each peer is a
# person of its own, browsertype-<peer>, named in the X-Dispatch-User header the copy's Dispatch
# reads a person from (manifests/dispatch.yaml's DISPATCH_IDENTITY), since Dispatch admits only
# a person into a document room (sjawhar/legion#2541). browsertype is given no token of the
# copy: its peers are the people the header names, and all it holds of the step is the document
# list under /work/typing, removed when typing stops. (The runner does hold the copy's tokens:
# loadgen run is given them on its command line.) A
# replay's documents are the artifacts with the most agent
# writes (artifact.version events the replay sends) in the bundle's window.jsonl over the
# sub-window, mapped to the copy's ids through public.loadtest_replay_ids; a load step's are the K
# documents `loadgen plan-docs` names from seed.json and the step's own loadgen run flags, those
# its in-window edits and uploads plan the most versions for, and browsertype.json records each
# one's planned count (planned_versions); a Kth document under 10 planned versions, which
# INFRA-707's acceptance 2 needs, is one warning line. It starts detached in the runner just
# before loadgen run, so its peers connect during loadgen's warm-up, with a -duration that
# outlasts loadgen's window, grace and the stored-order check, and stops with SIGTERM right after
# the last stored-order command. Its output goes into
# <step>/browsertype.txt, and its exit and per-peer sums into <step>/browsertype.json; a peer
# error is reported, never a step failure.
#
# The open-documents drive (open-docs, and step and replay --open-docs M; README "Open
# documents"): loadgen open-docs holds M × the documents of the reading open-docs-2026-11-30.json
# (packages/envoy/loadtest) open on the copy's Dispatch at its Service, each of its row's size with
# its row's sockets, each socket typing at --updates-per-minute. It runs in a batch/v1 Job of the
# copy's namespace, the Job drive (manifests/drive.yaml: 4 CPU / 8Gi, its container asleep until
# the Job's deadline, the drive's warm-up and measured time and 30 minutes more), never in this
# pod and never in the runner pod, so its CPU and memory are its own and no load's. cluster.sh
# creates the Job, waits for its pod to run, copies the run's loadgen and the reading file into it
# (kubectl cp), and starts loadgen open-docs there detached, as runner_start starts a runner job,
# its output in /work/logs/drive.log. The copy's Dispatch agent token reaches it on that exec's
# standard input, and the pod's sh writes it into /work/secrets/drive.<random>/dispatch-token
# (mode 600, in a directory of mode 700 that the drive's own shell removes once the drive has
# ended), so it is an argument of nothing there or here. While the Job runs, its container is
# sampled as the role drive into the step directory's drive-cgroup.jsonl, never into the run's
# cgroup.jsonl, whose every role cgroup-merge judges: a later step with no drive would have no
# sample of it. The drive's report (/work/out/open-docs.json) and log come back into the step
# directory as open-docs.json and open-docs.log, whatever its end, and only then is the Job
# deleted, until its pod is gone; a command that exits while its drive runs ends the drive so
# first. Alone (open-docs), the drive seeds its issues into LGD, the seed's smallest project, and
# runs for its --warmup and --duration. Beside a step or a replay (--open-docs M), it starts after
# the reset and before loadgen run, with a 5 min warm-up and a -duration of that load's warm-up,
# window and grace and 10 min more, in LGD for a step and in the project of the replay bundle's
# state.json for a replay; loadgen run starts only once the drive's log holds its holding line
# (`open-docs: holding ...`). A drive that ends before it, or prints none within its warm-up and
# 15 min more, fails the step (step-failed.json kind open_docs) with no load sent, its log named.
# Once the load has ended the drive is sent SIGTERM (it closes its sockets and writes its
# report), copied back and deleted, before the stored-order check; after that check loadgen
# open-docs-series reads it over the load's window (meta.json window_start and window_end) and
# open-docs-judge judges it, and a miss is a step failure of kind open_docs, never a silent pass.
# open-docs-series reads the copy's access lines from Cloud Logging in this pod's GCP project,
# which the metadata server names, never a committed name. REPORT.md sets out the series against
# the target, each Dispatch process's peak against its limit, the drive's own peak from
# drive-cgroup.jsonl, and the documents and sockets the drive held by the reading's size and
# socket bands, beside the reading's own.
#
# Dispatch's identity at the copy's listener: the listener takes a send's role mark from
# Dispatch's verified principal alone (ENVOY_DISPATCH_PRINCIPAL), and verifies Dispatch's token
# against the issuer it discovers (ENVOY_OIDC_ISSUER). A listener that cannot read that issuer's
# discovery document takes no mark from Dispatch: an older one exits, and a newer one starts and
# answers that issuer's tokens 503 until it can read it. The namespace's NetworkPolicy lets the
# copy's pods reach each other and DNS and nothing else, the cluster's own token issuer among the
# rest, so up makes the copy's own issuer (mint_identity): loadgen oidc-mint generates a P-256 key
# and signs Dispatch's token with it (iss http://oidc-issuer.<namespace>.svc:8080, sub
# system:serviceaccount:<namespace>:default, aud ACCOUNT_TOKEN_AUDIENCE, living
# ACCOUNT_TOKEN_LIFETIME), and keeps the private key in its memory alone. state.json keeps the
# issuer (oidc_issuer), the key's public half (oidc_key) and the token (secrets.account_token);
# manifests/oidc-issuer.yaml serves the discovery document and the key set inside the namespace,
# and manifests/dispatch.yaml mounts the token from the run's Secret as Dispatch's
# ENVOY_ACCOUNT_TOKEN_FILE. Once the copy is up, up checks that the listener admits that token and,
# where its build reads role marks, takes a send's role mark from it (check_dispatch_identity), and
# stops naming the listener's answer when it does not: the replay's role-routed issues need it.
# The mint runs once the lock is taken, so up checks before the lock that the loadgen it will run
# answers oidc-mint -sub (loadgen_mints), and the issuer it renders is this namespace's exact one.
#
# The Postgres data volume (up --pg-volume, default 100Gi; db-size keeps the same claim): a
# replay with browser typing on the reference seed filled a 20Gi volume, and Postgres crash-looped
# with "No space left on device" with the step's load still running. So each step and each replay
# reads the volume (df -B1 of /var/lib/postgresql/copy in the Postgres pod, a read) after its
# reset and before its load, every PG_DISK_POLL_SECONDS (30 s) while the load runs, and once more
# when the load ends. Free space below PG_DISK_MIN_FREE_PCT (15 percent of the volume;
# LOADTEST_PG_DISK_MIN_FREE_PCT overrides it) refuses the step before any load, or, from the
# watcher, stops the step's loadgen run and its browser typing. Either way the step is a failed
# one (step-failed.json kind pg_disk, with the reading), never a crash, so the series goes on and
# shows it, and the step's after-work still runs. Each step and replay writes <step>/pg-disk.json:
# size_bytes, used_before, used_after, used_peak, free_min, samples (each reading with its time)
# and threshold_pct; a read that failed is a sample with error and no number.
#
# A read-only kubectl exec (psql reads, nats-box reads, the runner's file reads) that fails on a
# transient API server error (error dialing backend, a refused or reset connection to the API
# server) is retried once, 5 s later; a write is never retried.
#
# The run's two daemons, started under setsid: the heartbeat renews the lock every 60 s while a
# command of the run is alive or a hold holds it, and the sampler reads every copy container's
# cgroup. The sampler ends with the heartbeat (no live heartbeat of the run for 60 s, or no run
# directory), so a killed or torn-down run leaves neither kubectl execs nor growing cgroup.jsonl
# error lines; the run's next command starts both again. up records its PID namespace in
# state.json (pid_ns); a command of the run from another PID namespace is refused before it
# registers anything or starts a daemon, because the pids of one namespace mean nothing in
# another (a Legion pod gives each role its own over one CLUSTER_ROOT). status and down are not
# refused: neither registers a command, and down deletes the run's objects and the lock.
# The daemons stop on their own; a step's runner jobs do not. A step whose command is killed
# (SIGKILL, an OOM, an interrupted worker turn) leaves loadgen run (job step-NAME, or
# replay-NAME) and, with --typing, browsertype (typing-NAME) running in the runner pod until they
# end by themselves after the step's window, grace and drain, still loading the copy. down ends
# them with the runner pod; to keep the copy, stop each by the pid it recorded before the next
# step: kubectl -n NS exec runner -c runner -- sh -c 'kill -TERM "$(cat /work/logs/JOB.pid)"'
# (README.md, "Clean up after a killed run"). What the killed step leaves on this pod ends on its
# own and stops no job: its disk watcher (pg_disk_watch) and the wait on its runner job
# (runner_wait, a command substitution the kill does not reach either) are given the step shell's
# pid and start time, and each ends at its next poll once that shell is gone, recording nothing
# and stopping nothing -- step names, job names and pods repeat across runs, so an orphan of one
# run must never TERM another run's job of the same name.
#
# Every name the copy answers to is fixed -- the pods runner and postgres-0, the deployments
# dispatch and listener, the lock ConfigMap -- so each of them reaches whatever run holds the
# namespace now. Everything that writes into, kills in or removes from them goes through six
# helpers, each of which reads the lock first (copy_is_ours) and does nothing unless that read
# names this run or finds no lock: runner_exec and postgres_exec (every kubectl exec that
# writes, kills or removes in the runner or in postgres-0, the replay's two long streams among
# them, which carry the bound kube's 300 s would cut them at: runner_exec -t and postgres_exec
# -t, and the copy's credentials written for a job, by runner_start -c and replay_checksum),
# psql_write (through postgres_exec), runner_put (the kubectl cp into the runner), scale_to
# (the deployments dispatch and listener) and runner_stop (a runner job sent SIGTERM, or
# SIGKILL, by the pid it recorded). The open-documents drive's Job is named drive in every run
# too, so its create reads the lock the same way, and so does every write into its pod: drive_put
# (the kubectl cp into it) and drive_exec (through copy_exec: the drive's start, with its token,
# and its SIGTERM); its pod is found, and its Job deleted, by the run's label. The guard fails
# closed: a read of the lock
# that fails is tried LOCK_READ_TRIES times, LOCK_READ_RETRY_SECONDS apart, and once every try
# has failed the caller stops and removes nothing, since a lock no read answered may name
# another run; the note that says so carries kubectl's own words for that last failed read.
# Failing closed is to act on nothing this time, not to stop watching: copy_is_ours tells a lock
# that names another run (1) from one no read answered (2), and the two pollers that come back,
# a step's disk watcher and its wait on a runner job at the deadline, record nothing and stop
# nothing at a poll that answered 2 and read the lock again at the next one, while a lock that
# names another run ends them. runner_stop answers both pollers in the lock's own terms -- 1 and
# 2 as copy_is_ours answered, 0 once kubectl has delivered the signal and 3 when kubectl itself
# failed -- so each poll of either reads the lock once and acts on that one answer: no second
# read can fail where the first answered and leave the job running.
# Reads are unguarded, the retried ones (psql_at, the kube_read execs that cat, test or
# sha256sum) and the streams that read a pod (a step's files and its heap.txt copied back, the
# bundle verified, the stored-order check) alike, and so is every path
# that is this run's by construction: up before and at kube_lock_take, down's label-scoped
# delete and its refusal of another run's lock, the heartbeat's JSON-patch test op, the
# sampler's and stop_daemon's own processes, nats_box, which picks its pod by the run label,
# apply_manifest, whose three callers run after kube_lock_take (up_run), after stop_copy
# (resize_postgres) and after scale_to dispatch 0 (redeploy). A command
# whose --run names a run other than the one the lock names is refused outright, naming both;
# status (which reads), collect (which reads this pod's run directory) and down (whose deletes
# are scoped to the run's label) run then.
#
# No credential of the copy is an argument of anything, here or in the runner pod, where every
# argument of every process is readable by every user of the machine (/proc/<pid>/cmdline). up
# makes them (random_hex, and the token loadgen oidc-mint writes to a file of mode 600) and gives
# each to the jq that writes state.json as a file it reads (--rawfile), never as a value. The
# Dispatch agent token, the listener token and the
# Postgres URL with its password reach the runner on the standard input of the kubectl exec that
# starts the loadgen job reading them (runner_start -c, replay_checksum), whose sh writes them
# into /work/secrets/<job>.<random>, a directory of mode 700 that one start alone claims (mkdir
# fails on one that is there) with each file mode 600, and loadgen is given their -…-file forms
# (endpoints). Once the job has ended, however it ended, the sh that waits on it removes that
# directory, and on a HUP or TERM of that sh too, so none outlives the job that read it and no
# start removes another's (a detached job's sh ignores INT, as sh does in every background job, so
# an INT leaves it running with its job); loadgen refuses -token, -listener-token and a -pg that
# sets a password outright (guard.go). Each manifest's credentials go into its sed script on sed's
# standard input (render_manifest), the stored-order check takes its URL on standard input too
# (STORED_ORDER_SCRIPT), browser typing is given none, and the open-documents drive the Dispatch
# agent token alone, on its start's standard input (DRIVE_START).
#
# Every subcommand needs --namespace (no default; a Legion pod's own namespace is builds), and
# every kubectl call names it. Subcommands after up find the run from the lock's `run` and its
# directory ${LOADTEST_CLUSTER_ROOT:-$TMPDIR/dispatch-loadtest-cluster}/<run id>/ (state.json, mode
# 600, holds the digests and the run's random credentials; cgroup.jsonl; steps/; logs/); --run ID
# names the run instead. Needs kubectl, jq, curl, gh, go, setsid, timeout, tar, gzip, base64,
# sha256sum, uv (collect), git (up), dispatch (collect --upload-issue), and LOADTEST_REPLAY_ISSUE
# with DISPATCH_URL and DISPATCH_TOKEN_FILE (replay-prepare's downloads; the issue even with
# --from-dir, since the manifest names none).
set -euo pipefail

here=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)
SELF=$here/cluster.sh
MANIFESTS=$here/manifests
ENVOY_DIR=$(cd -- "$here/../.." && pwd)
REPO_DIR=$(cd -- "$ENVOY_DIR/../.." && pwd)
# shellcheck source=packages/envoy/loadtest/common.sh
source "$here/../common.sh"
export LC_ALL=C TZ=UTC

CLUSTER_ROOT=${LOADTEST_CLUSTER_ROOT:-${TMPDIR:-/tmp}/dispatch-loadtest-cluster}
# The lock's name and data keys are a contract with prove-loadtest (INFRA-690), which refuses to
# run while it exists: holder-pod, holder-uid, issue, run, started, heartbeat.
LOCK=dispatch-loadtest-lock
STALE_SECONDS=900
# What the guard (copy_is_ours) gives a read of the lock that fails: how many tries in all, and
# how long it waits between two of them. A guarded write that reaches this many failed reads
# stops, since a lock that cannot be read may name another run.
LOCK_READ_TRIES=3
LOCK_READ_RETRY_SECONDS=2
# How long runner_wait gives a runner job to record an exit status after the SIGTERM it sent at
# its deadline, before it sends one SIGKILL and goes on polling: a job that ends on the TERM
# (loadgen's drain, browsertype's summary) is well inside it, and a job that ignores it leaves
# the wait with the load still running, which is what the KILL ends. It is also what each step
# of that stop is given when kubectl cannot reach the runner pod at all: no TERM delivered
# within it of the deadline, no SIGKILL within a second one of the TERM, or no exit status
# within one of the SIGKILL ends the wait non-zero, naming the pod it could not reach.
RUNNER_STOP_GRACE_SECONDS=120
# The slack a step's and a replay's wait gives its loadgen run over the bound that run was
# started with (its warm-up, window, grace and drain): a job that is slow to come back is still
# the step's to measure, and past it the wait stops the job at its deadline.
RUNNER_RUN_SLACK_SECONDS=900
RUN_LABEL=dispatch-loadtest/run
ROLE_LABEL=dispatch-loadtest/role
# The label that names the session that ran up on every pod of the copy (The session label, above).
SESSION_LABEL=theorem.dev/omp-session
LEGION_REPO=cybermonklabs/legion
ENVOY_IMAGE_REPO=ghcr.io/cybermonklabs/legion/envoy
# PostgreSQL 18 with pgvector and pg_textsearch 1.3.1 preloaded (.github/ci-images.yaml).
PG_IMAGE=ghcr.io/cybermonklabs/legion/ci@sha256:f3132e7720936689d36686dec48fda7c61e39e159391d729b5f3bd314caba3e2
SOCAT_IMAGE=mirror.gcr.io/alpine/socat:1.8.0.3
RUNNER_IMAGE=mirror.gcr.io/library/debian:bookworm-slim
# Dispatch's identity token at the copy's listener (mint_identity): its audience, the listener's
# ENVOY_OIDC_AUDIENCE in manifests/listener.yaml, and its life. The life outlasts any run: the
# runner pod, which every step needs, ends 12 h after up creates it (manifests/runner.yaml), and
# the token verifies at no listener but this run's, the one that reads this run's key.
ACCOUNT_TOKEN_AUDIENCE=envoy-listener-loadtest
ACCOUNT_TOKEN_LIFETIME=168h
MANIFEST_TYPES='application/vnd.oci.image.index.v1+json,application/vnd.docker.distribution.manifest.list.v2+json,application/vnd.docker.distribution.manifest.v2+json,application/vnd.oci.image.manifest.v1+json'
# The copy containers the sampler reads and the crash check compares, by role (cgroup.go).
SAMPLE_ROLES=(dispatch pprof postgres nats-0 nats-1 nats-2 listener runner)
# The Postgres data volume: where postgres.yaml mounts the claim (PGDATA is under it), the
# default and the largest --pg-volume, and what the namespace's ResourceQuota leaves for it.
# The quota allows requests.storage 300Gi over 10 claims, and NATS takes three claims of 20Gi, so
# the Postgres claim may ask for at most 300 - 60 = 240Gi. db-size keeps the claim it finds.
PG_DATA_MOUNT=/var/lib/postgresql/copy
PG_VOLUME_DEFAULT=100Gi
PG_QUOTA_STORAGE_GI=300
NATS_VOLUME_GI=60
PG_VOLUME_MAX_GI=$((PG_QUOTA_STORAGE_GI - NATS_VOLUME_GI))
# Dispatch's memory request and limit when up is given no --dispatch-memory, and the one a
# state.json that records no dispatch_memory renders.
DISPATCH_MEMORY_DEFAULT=32Gi
# The disk guard (pg_disk): the free space, as a percent of the volume, that a step needs before
# it sends load and keeps while it does (LOADTEST_PG_DISK_MIN_FREE_PCT overrides it), and how
# often the watcher reads the volume while the load runs. A step with less is a failed step
# (kind pg_disk) that sends no load, or whose load the watcher stops: a Postgres that fills its
# volume crash-loops, which loses the step and every later one until the copy is reset.
PG_DISK_MIN_FREE_PCT=${LOADTEST_PG_DISK_MIN_FREE_PCT:-15}
[[ $PG_DISK_MIN_FREE_PCT =~ ^[1-9][0-9]?$ ]] ||
  { printf 'cluster.sh: LOADTEST_PG_DISK_MIN_FREE_PCT must be a whole percent from 1 to 99, not %s\n' "$PG_DISK_MIN_FREE_PCT" >&2; exit 2; }
PG_DISK_POLL_SECONDS=30
# How long pg_disk_watch_stop waits for the watcher to leave after the TERM it sends, before it
# kills it outright. A watcher that is acting takes the TERM as a flag (so it never stops half
# way through recording the failure or stopping the job), and that act is the longest wait here:
# the guard's 3 tries, the failure record, the kill in the runner and typing_stop's wait of up
# to 120 s. Past this bound the watcher is stuck, and no path out of a step may hang on it.
PG_DISK_STOP_SECONDS=300
# Most watchers leave as soon as TERM ends their nap, so check sooner at first.
# Count short naps because the harness's fake clock advances only on whole-second naps.
PG_DISK_STOP_FINE_POLLS=20
PG_DISK_STOP_FINE_SECONDS=0.05
# The last reading of the volume (pg_disk_sample), in bytes, each empty when that read failed,
# and the pid of the step's watcher while one runs, with the step it watches, for the line
# pg_disk_watch_stop writes when it has to kill it.
PG_DISK_SIZE="" PG_DISK_USED="" PG_DISK_FREE=""
PG_DISK_WATCHER="" PG_DISK_WATCH_STEP=""
# The LINUX replay: INFRA-639's manifest, the template database replay-prepare makes,
# where the dump goes in the Postgres pod (on its claim), and the outage's Dispatch figures that
# loadgen codepaths sets a replay beside (production profile §5: 11.1-13.8 cores, 13.8 GiB).
REPLAY_MANIFEST=$here/../replay-2026-10-26.json
REPLAY_TEMPLATE=dispatch_replay
REPLAY_POD_DUMP=/var/lib/postgresql/copy/replay-seed.dump
OUTAGE_CORES=11.1,13.8
OUTAGE_MEMORY_GIB=13.8
# The stored-order checker (INFRA-707's command): the file whose presence in a tree means the tree
# has the command, the files an overlay copies from --stored-order-source into a dispatch tree
# without it, the subcommand table the overlay registers it in, and the table's opener, after
# which the overlay inserts the source's stored-order entry. CHECKER_TMP is up's scratch
# directory for the checker until the run directory exists (removed on every exit), and
# STORED_ORDER_STATE the checker's state.json stored_order (stored_order_build).
STORED_ORDER_COMMAND=packages/envoy/cmd/dispatch/storedorder.go
STORED_ORDER_FILES=(packages/envoy/internal/dispatch/docs/storedorder.go "$STORED_ORDER_COMMAND")
STORED_ORDER_REGISTRY=packages/envoy/cmd/dispatch/subcommands.go
STORED_ORDER_ANCHOR='var subcommands = []subcommand{'
CHECKER_TMP="" STORED_ORDER_STATE=""
# The stored-order check's bound, in seconds (its timeout's exit status is 124). A step with browser
# typing gives each typed document thousands of stored updates: at 10x with 20 typed documents the
# check took 1800 s for 976 of 1000 documents (run lt-20261029t115927-655c), so the bound is 7200 s.
# LOADTEST_STORED_ORDER_SECONDS overrides it.
STORED_ORDER_SECONDS=${LOADTEST_STORED_ORDER_SECONDS:-7200}
[[ $STORED_ORDER_SECONDS =~ ^[1-9][0-9]*$ ]] ||
  { printf 'cluster.sh: LOADTEST_STORED_ORDER_SECONDS must be a whole number of seconds, not %s\n' "$STORED_ORDER_SECONDS" >&2; exit 2; }
# The stored-order evidence export's bound for all of one step's documents, in seconds, and the
# tables it exports for each document at the step's end, as table:key column[:order]: every table
# that `envoy-dispatch stored-order` reads of a document (INFRA-707's
# internal/dispatch/docs/storedorder.go), and doc_snapshots. STORED_ORDER_START_TABLES are the ones
# it exports again from the template database the step was reset from, as start-<table>.csv.gz.
STORED_ORDER_EVIDENCE_SECONDS=600
STORED_ORDER_TABLES=(artifacts:id doc_checkpoints:artifact_id artifact_versions:artifact_id:number doc_updates:artifact_id:version doc_snapshots:artifact_id:name)
STORED_ORDER_START_TABLES=(doc_checkpoints:artifact_id artifact_versions:artifact_id:number doc_updates:artifact_id:version doc_snapshots:artifact_id:name)
# Browser typing: the login prefix of the people INFRA-707's browsertype peers are (peer n of
# every document is <prefix>-<n>), the header the copy's Dispatch reads a person from -- the one
# manifests/dispatch.yaml's DISPATCH_IDENTITY=header:X-Dispatch-User names, trusted there
# (DISPATCH_IDENTITY_HEADER_TRUSTED=1) -- and the runner's directory, which holds each step's
# document list. browsertype is given no token of the copy: the header's people are its peers.
TYPING_PERSON=browsertype
TYPING_IDENTITY_HEADER=X-Dispatch-User
TYPING_DIR=/work/typing
# The text browsertype must never type into: loadgen's edits replace the spec's "Revision token
# rN" and its uploads read it, so one keystroke there fails every later edit and upload to the
# document (404 TARGET_NOT_FOUND). browsertype -protect skips each paragraph that holds it; up
# refuses a browsertype without that flag.
TYPING_PROTECT="Revision token"
# A step's --typing settings (typing_parse); TYPING is empty for a step without --typing. The
# step's documents (TYPING_LIST), a load step's planned versions of each of them (TYPING_PLANNED,
# typing_plan_step; null for a replay, whose documents come from its bundle) and, once
# browsertype runs, the step's name and directory for typing_stop_at_exit (TYPING_STEP).
TYPING=""
TYPING_PEERS="" TYPING_RATE="" TYPING_DOCS=""
TYPING_LIST=()
TYPING_PLANNED=null
TYPING_STEP=()
# The open-documents drive (above): its Job's name, the reading file whose rows it holds open (and
# where its pod holds it), and the project a step's and open-docs' drive seeds its issues into
# (LGD, the seed's smallest: seed.go seedProjects). The Job's deadline is the drive's warm-up and
# measured time and DRIVE_DEADLINE_SLACK_SECONDS more, for its seeding and its close. A drive
# beside a load warms up for DRIVE_BESIDE_WARMUP and holds DRIVE_BESIDE_EXTRA_SECONDS past that
# load's warm-up, window and grace. The wait for its pod gives the cluster DRIVE_POD_SECONDS to
# schedule it (a node added for it, the image's pull); the wait for its holding line gives its
# seeding DRIVE_HOLD_MARGIN_SECONDS beside the warm-up; the wait for its end after a SIGTERM gives
# it DRIVE_STOP_GRACE_SECONDS to close its sockets and write its report; those waits poll every
# DRIVE_POLL_SECONDS, and every DRIVE_STOP_POLL_SECONDS once the drive has been sent SIGTERM.
# GCP_PROJECT_URL is the metadata server's answer for this pod's GCP project, whose Cloud Logging
# open-docs-series reads the copy's access lines from.
DRIVE_JOB=drive
DRIVE_MIX=$here/../open-docs-2026-11-30.json
DRIVE_MIX_POD=/work/open-docs-2026-11-30.json
DRIVE_PROJECT=LGD
DRIVE_DEADLINE_SLACK_SECONDS=1800
DRIVE_BESIDE_WARMUP=5m
DRIVE_BESIDE_EXTRA_SECONDS=600
DRIVE_POD_SECONDS=900
DRIVE_HOLD_MARGIN_SECONDS=900
DRIVE_STOP_GRACE_SECONDS=300
DRIVE_POLL_SECONDS=10
DRIVE_STOP_POLL_SECONDS=1
GCP_PROJECT_URL=http://metadata.google.internal/computeMetadata/v1/project/project-id
# The drive of this command once its Job exists: the step directory it reports into (DRIVE_DIR,
# empty while no Job of this command is up), its pod, the epoch second its Job's deadline expires
# (DRIVE_ENDS_AT, counted from before its create), the pid of its sampling loop, its exit status
# ("gone" when its pod disappeared, "timeout" when it recorded none), whether its end needed a
# SIGTERM (DRIVE_TERMED, drive_finish) and the cached row count of DRIVE_MIX (DRIVE_ROWS).
# A step's or a replay's --open-docs (open_docs_parse): OPEN_DOCS is its multiple (empty without
# it), OPEN_DOCS_GCP the GCP project open-docs-series reads, and the step or the replay sets
# OPEN_DOCS_PROJECT, the project its drive seeds into, and OPEN_DOCS_SECONDS, its -duration.
DRIVE_DIR="" DRIVE_POD="" DRIVE_ENDS_AT="" DRIVE_SAMPLER="" DRIVE_RC="" DRIVE_TERMED="" DRIVE_ROWS=""
OPEN_DOCS="" OPEN_DOCS_GCP="" OPEN_DOCS_PROJECT="" OPEN_DOCS_SECONDS=""
# What down deletes and then lists: the kinds of `kubectl get all` that the load-test Role may
# read (it may not list replicationcontrollers, daemonsets, horizontalpodautoscalers or
# cronjobs, so `get all` itself is refused), and the claims, ConfigMaps and Secrets.
COPY_KINDS=pods,services,deployments,statefulsets,replicasets,jobs,persistentvolumeclaims,configmaps,secrets
DELETE_KINDS=deployments,statefulsets,jobs,pods,services,persistentvolumeclaims,configmaps,secrets
SSA=(apply --server-side --force-conflicts --field-manager=dispatch-loadtest -f -)
# The nats-box pod that reset_copy looked up for nats_box; empty outside a reset.
NATS_BOX_POD=""
# The transient API server errors on which kube_read retries a read-only kubectl call once: the
# API server could not dial the kubelet ("error dialing backend: dial timeout, backstop", or a
# refused dial), or the connection to the API server was refused or reset.
TRANSIENT_RE='^(Error from server: error dialing backend: |The connection to the server .* was refused|Unable to connect to the server: |error: .*(connect: connection refused|connection reset by peer))'
TRANSIENT_RETRY_SECONDS=5

utc_now() { date -u +%Y-%m-%dT%H:%M:%SZ; }

# now: the epoch second check_dispatch_identity, the drive's waits and deadline, and
# replay_prepare_start_dispatch read their bounds by, and heartbeat_age a lock's age by.
# cluster.test.sh replaces it with a clock that its fake sleep moves, so a long bound costs a test
# no real second, and an age the test asserts is the age it wrote the lock at, however long a
# loaded machine took between that write and this read.
now() { printf %s "$EPOCHSECONDS"; }

# timer_now WHAT: sets NOW to the second, $EPOCHSECONDS, that a bounded wait of a step's stop
# (runner_wait, pg_disk_watch_stop) judges its bound by; each of those reads its clock only
# through this, once per judgment, and WHAT says which wait reads it and what it judges. A test
# that sources this file replaces it to keep each reading, so it holds a wait to its bound by the
# wait's own clock rather than its own (cluster.test.sh's (dd) and (ee)).
timer_now() { NOW=$EPOCHSECONDS; }

# kube ARGS: kubectl in the copy's namespace, bounded by timeout (never --request-timeout, which
# drops a pod's in-cluster config: kubernetes/kubernetes#93474). kube_for SECONDS ARGS: the same
# with its own bound.
kube() { timeout 300 kubectl -n "$NS" "$@"; }
kube_for() {
  local seconds=$1
  shift
  timeout "$seconds" kubectl -n "$NS" "$@"
}

# kube_read ARGS: kube ARGS for a call that only reads (an exec that reads a file, a psql query,
# a nats-box listing), retried once TRANSIENT_RETRY_SECONDS later when it fails with a
# TRANSIENT_RE line on its standard error, saying so. Its standard output and error are those of
# the last try (held in files until then, so a failed try leaves nothing on them); its exit
# status is the last try's. Never for a write: a write's failure is never retried.
kube_read() {
  local out err rc try
  out=$(mktemp "${TMPDIR:-/tmp}/cluster-read.XXXXXX") || return 1
  err=$(mktemp "${TMPDIR:-/tmp}/cluster-read.XXXXXX") || {
    rm -f -- "$out"
    return 1
  }
  for try in 1 2; do
    rc=0
    kube "$@" >"$out" 2>"$err" || rc=$?
    if ((rc == 0 || try == 2)) || ! grep -qE -- "$TRANSIENT_RE" "$err"; then break; fi
    note "kubectl $1 failed on a transient API server error ($(grep -m1 -E -- "$TRANSIENT_RE" "$err")); retrying once in $TRANSIENT_RETRY_SECONDS s"
    sleep "$TRANSIENT_RETRY_SECONDS"
  done
  cat -- "$out"
  cat -- "$err" >&2
  rm -f -- "$out" "$err"
  return "$rc"
}

# valid KIND VALUE: VALUE has KIND's shape. Every value cluster.sh puts into a manifest, a URL or a
# command passes one of these first. An issuer is the copy's own alone, the one exact URL of the
# namespace NS names (manifests/oidc-issuer.yaml): another namespace's would leave the copy's
# listener verifying against keys outside its namespace.
valid() {
  local re
  case $1 in
    namespace) re='^[a-z0-9]([-a-z0-9]{0,61}[a-z0-9])?$' ;;
    storage_class) re='^[a-z0-9]([-a-z0-9.]{0,251}[a-z0-9])?$' ;;
    run) re='^lt-[0-9]{8}t[0-9]{6}-[0-9a-f]{4}$' ;;
    commit) re='^[0-9a-f]{40}$' ;;
    repo) re='^[A-Za-z0-9_.-]+/[A-Za-z0-9_.-]+$' ;;
    image) re='^[a-z0-9.-]+\.[a-z]+(:[0-9]+)?/[a-z0-9._/-]+@sha256:[0-9a-f]{64}$' ;;
    hex) re='^[0-9a-f]{32,128}$' ;;
    issuer) [[ ${NS:-} =~ ^[a-z0-9]([-a-z0-9]{0,61}[a-z0-9])?$ && $2 == "http://oidc-issuer.$NS.svc:8080" ]]; return ;;
    b64url256) re='^[A-Za-z0-9_-]{43}$' ;;
    jwt) re='^[A-Za-z0-9_-]+\.[A-Za-z0-9_-]+\.[A-Za-z0-9_-]+$' ;;
    cpu) re='^[1-9][0-9]?$' ;;
    memory) re='^[1-9][0-9]{0,2}Gi$' ;;
    volume) re='^[1-9][0-9]{0,3}Gi$' ;;
    tier) re='^db-custom-[1-9][0-9]*-[1-9][0-9]*$' ;;
    pg_setting) re='^[1-9][0-9]*(kB|MB|GB)?$' ;;
    duration) re='^[1-9][0-9]*(s|m|h)$' ;;
    offset) re='^(0|[1-9][0-9]*(s|m|h))$' ;;
    step) re='^[A-Za-z0-9._-]{1,63}$' ;;
    factor) re='^[0-9]+(\.[0-9]+)?$' ;;
    issue) re='^[A-Z][A-Z0-9]*-[0-9]+$' ;;
    pod) re='^[a-z0-9]([-a-z0-9.]{0,251}[a-z0-9])?$' ;;
    uid) re='^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$' ;;
    label_value) re='^[A-Za-z0-9]([-A-Za-z0-9_.]{0,61}[A-Za-z0-9])?$' ;;
    rfc3339) re='^[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}(\.[0-9]+)?(Z|[+-][0-9]{2}:[0-9]{2})$' ;;
    dispatch_memory) re='^([1-9]|[1-8][0-9]|9[0-6])Gi$' ;;
    drive_deadline) re='^[1-9][0-9]{0,6}$' ;;
    multiple) re='^([1-9][0-9]?|100)$' ;;
    project) re='^[A-Z][A-Z0-9]{0,15}$' ;;
    gcp_project) re='^[a-z][-a-z0-9]{4,28}[a-z0-9]$' ;;
    *) die "valid: no kind $1" ;;
  esac
  [[ $2 =~ $re ]]
}

# positive_rate VALUE: true when VALUE is a decimal number above 0 with up to 4 integer and 3
# fractional digits (typing --typing-rate, open-docs --updates-per-minute).
positive_rate() {
  [[ $1 =~ ^(0|[1-9][0-9]{0,3})(\.[0-9]{1,3})?$ ]] && awk -v r="$1" 'BEGIN { exit !(r > 0) }'
}

# duration_seconds D: a Go duration of one unit (90s, 10m, 1h), or 0, in seconds.
duration_seconds() {
  local n=${1%?}
  case $1 in
    0) echo 0 ;;
    *s) echo "$n" ;;
    *m) echo $((n * 60)) ;;
    *h) echo $((n * 3600)) ;;
  esac
}

# ---- arguments ----------------------------------------------------------------------------------

declare -A OPT=()
POS=()

# parse "VALUE FLAGS" "BOOLEAN FLAGS" ARGS...: OPT[flag] and POS, then the required --namespace
# into NS. Every subcommand calls it first, so each refuses a missing namespace before anything
# else.
parse() {
  local vflags=" $1 " bflags=" $2 " flag
  shift 2
  OPT=() POS=()
  while [ $# -gt 0 ]; do
    case $1 in
      --*)
        flag=${1#--}
        if [[ $vflags == *" $flag "* ]]; then
          [ $# -ge 2 ] || die "$CMD: --$flag needs a value"
          [ -z "${OPT[$flag]+set}" ] || die "$CMD: --$flag is given twice"
          OPT[$flag]=$2
          shift 2
        elif [[ $bflags == *" $flag "* ]]; then
          OPT[$flag]=1
          shift
        else
          die "$CMD takes no $1 (cluster.sh with no arguments prints the usage)"
        fi
        ;;
      *)
        POS+=("$1")
        shift
        ;;
    esac
  done
  [ -n "${OPT[namespace]:-}" ] || die "$CMD: --namespace is required: name the copy's namespace (there is no default; a Legion pod's own namespace is builds)"
  valid namespace "${OPT[namespace]}" || die "$CMD: --namespace '${OPT[namespace]}' is not a namespace name"
  NS=${OPT[namespace]}
}

# positional N WHAT: refuse anything but N positional arguments.
positional() {
  [ ${#POS[@]} -eq "$1" ] || die "$CMD takes $2 (got ${#POS[@]} arguments: ${POS[*]:-none})"
}

# ---- registry -------------------------------------------------------------------------------------

# registry_digest REGISTRY REPO REF: the digest that a manifest read of REF (a tag or a digest)
# answers, with an anonymous pull token when the registry asks for one (ghcr.io does). Fails when
# the registry does not answer 200 with a digest.
registry_digest() {
  local registry=$1 repo=$2 ref=$3 url headers first realm="" service="" token
  url="https://$registry/v2/$repo/manifests/$ref"
  headers=$(curl -sSI --max-time 30 -H "Accept: $MANIFEST_TYPES" "$url" | tr -d '\r') || return 1
  first=${headers%%$'\n'*}
  if [[ $first =~ ^HTTP/[0-9.]+\ 401 ]]; then
    local auth
    auth=$(grep -i '^www-authenticate:' <<<"$headers" || true)
    [[ $auth =~ realm=\"([^\"]+)\" ]] && realm=${BASH_REMATCH[1]}
    [[ $auth =~ service=\"([^\"]+)\" ]] && service=${BASH_REMATCH[1]}
    [ -n "$realm" ] || return 1
    token=$(curl -fsS --max-time 30 "$realm?service=$service&scope=repository:$repo:pull" | jq -r '.token // .access_token // empty') || return 1
    [ -n "$token" ] || return 1
    # The token reaches curl on standard input from printf, a shell builtin, in no command line.
    headers=$(printf 'Authorization: Bearer %s' "$token" | curl -sSI --max-time 30 -H @- -H "Accept: $MANIFEST_TYPES" "$url" | tr -d '\r') || return 1
    first=${headers%%$'\n'*}
  fi
  [[ $first =~ ^HTTP/[0-9.]+\ 200 ]] || return 1
  sed -n 's/^docker-content-digest:[[:space:]]*\(sha256:[0-9a-f]\{64\}\).*$/\1/Ip' <<<"$headers" | grep -m1 .
}

# resolve_image REF: REF (registry/repository:tag or @sha256:digest) as registry/repository@digest,
# read from the registry. Fails, naming REF, when it does not resolve.
resolve_image() {
  local ref=$1
  if ! [[ $ref =~ ^([a-z0-9.-]+\.[a-z]+(:[0-9]+)?)/([a-z0-9._/-]+)(:([A-Za-z0-9._-]{1,128}))?(@(sha256:[0-9a-f]{64}))?$ ]]; then
    note "image '$ref' is not registry/repository:tag or registry/repository@sha256:<digest>"
    return 1
  fi
  local registry=${BASH_REMATCH[1]} repo=${BASH_REMATCH[3]} tag=${BASH_REMATCH[5]} digest=${BASH_REMATCH[7]} got
  if [ -z "$tag$digest" ]; then
    note "image '$ref' names neither a tag nor a digest"
    return 1
  fi
  if ! got=$(registry_digest "$registry" "$repo" "${digest:-$tag}"); then
    note "image '$ref' does not resolve: $registry answered no manifest for it, or could not be reached"
    return 1
  fi
  if [ -n "$digest" ] && [ "$got" != "$digest" ]; then
    note "image '$ref' resolves to $got, not to the digest it names"
    return 1
  fi
  printf '%s/%s@%s\n' "$registry" "$repo" "$got"
}

# image_for_commit SHA: ghcr.io's envoy image of SHA by digest. With none, it walks SHA's
# first-parent ancestors on cybermonklabs/legion (gh api) to the newest that has one and dies naming
# both; nothing has been created by then.
image_for_commit() {
  local commit=$1 image c i
  if image=$(resolve_image "$ENVOY_IMAGE_REPO:$commit" 2>/dev/null); then
    printf '%s\n' "$image"
    return 0
  fi
  c=$commit
  for ((i = 0; i < 100; i++)); do
    c=$(gh api "repos/$LEGION_REPO/commits/$c" --jq '.parents[0].sha // empty') ||
      die "no image $ENVOY_IMAGE_REPO:$commit, and gh api could not read commit $c of $LEGION_REPO"
    [[ $c =~ ^[0-9a-f]{40}$ ]] || die "no image $ENVOY_IMAGE_REPO:$commit, and no first-parent ancestor of it on $LEGION_REPO within $i commits has one"
    if resolve_image "$ENVOY_IMAGE_REPO:$c" >/dev/null 2>&1; then
      die "no image $ENVOY_IMAGE_REPO:$commit (a main commit that touches packages/envoy gets one on push, and a branch head once a run of release-envoy-listener.yaml on its branch ends green, pushed by image-candidate.yaml); the newest first-parent ancestor on $LEGION_REPO main that has one is $c: pass --dispatch-commit $c, or publish an image of $commit"
    fi
  done
  die "no image $ENVOY_IMAGE_REPO:$commit, and none of its 100 newest first-parent ancestors on $LEGION_REPO has one"
}

# production_file PATH: PATH on the production repository's main (--production-repo).
production_file() {
  gh api "repos/$PRODUCTION_REPO/contents/$1?ref=main" -H 'Accept: application/vnd.github.raw' ||
    die "gh api could not read $1 on $PRODUCTION_REPO main"
}

# ---- manifests ------------------------------------------------------------------------------------

# Every placeholder the manifests hold, and the kind (valid) its value must be.
declare -A PLACEHOLDER_KIND=(
  [NAMESPACE]=namespace [RUN_ID]=run [STORAGE_CLASS]=storage_class [OIDC_ISSUER]=issuer
  [ENVOY_IMAGE]=image [LISTENER_IMAGE]=image [PG_IMAGE]=image [SOCAT_IMAGE]=image [RUNNER_IMAGE]=image
  [PG_TIER]=tier [PG_CPU]=cpu [PG_MEMORY]=memory [PG_VOLUME]=volume
  [PG_MAX_CONNECTIONS]=pg_setting [PG_SHARED_BUFFERS]=pg_setting [PG_EFFECTIVE_CACHE_SIZE]=pg_setting
  [PG_WORK_MEM]=pg_setting [PG_MAINTENANCE_WORK_MEM]=pg_setting [PG_MAX_WAL_SIZE]=pg_setting
  [PG_PASSWORD]=hex [DISPATCH_TOKEN]=hex [LISTENER_TOKEN]=hex [SIGNING_KEY]=hex [ACCOUNT_JWT]=jwt
  [OIDC_KEY_ID]=b64url256 [OIDC_KEY_X]=b64url256 [OIDC_KEY_Y]=b64url256 [OMP_SESSION]=label_value
  [DISPATCH_MEMORY]=dispatch_memory [DRIVE_DEADLINE]=drive_deadline
)

# The placeholders that are a label's whole value, on that label's own line
# (`theorem.dev/omp-session: __OMP_SESSION__`): an empty value leaves the line out, as a run with
# no session labels no pod with one, and any other value is written in double quotes, so YAML
# reads it as the string a label value must be (123 and true are label values, which YAML would
# read as a number and a boolean).
LABEL_PLACEHOLDERS=" OMP_SESSION "

# render_manifest FILE KEY=VALUE...: FILE with each __KEY__ replaced by its VALUE, which must have
# the key's shape (a LABEL_PLACEHOLDERS key's empty value leaves its line out); dies when a
# placeholder is left. The sed script goes through stdin, so no credential is on a command line.
render_manifest() {
  local file=$1 kv key value kind script="" out left
  shift
  for kv in "$@"; do
    key=${kv%%=*} value=${kv#*=}
    kind=${PLACEHOLDER_KIND[$key]:-}
    [ -n "$kind" ] || die "render: no placeholder $key"
    if [[ $LABEL_PLACEHOLDERS == *" $key "* && -z $value ]]; then
      script+="/__${key}__/d"$'\n'
      continue
    fi
    if ! valid "$kind" "$value"; then
      case $kind in hex | jwt) value='<redacted>' ;; esac
      die "render: $key value '$value' is not a valid $kind"
    fi
    [[ $LABEL_PLACEHOLDERS != *" $key "* ]] || value=\"$value\"
    script+="s|__${key}__|${value}|g"$'\n'
  done
  out=$(sed -f - "$file" <<<"$script")
  left=$(grep -o '__[A-Z][A-Z0-9_]*__' <<<"$out" | sort -u | tr '\n' ' ' || true)
  [ -z "$left" ] || die "render: $file still holds ${left% } once filled"
  printf '%s\n' "$out"
}

# manifest_values: every placeholder's value from state.json, as KEY=VALUE lines. A state.json
# that records no session (session null, or a run up started before it recorded one) gives
# OMP_SESSION an empty value, so no pod carries the session label; one that records no
# dispatch_memory gives DISPATCH_MEMORY_DEFAULT. The drive's deadline is its caller's
# (drive_create).
manifest_values() {
  # shellcheck disable=SC2016 # $dispatch_memory is jq's variable
  jq -r --arg dispatch_memory "$DISPATCH_MEMORY_DEFAULT" '"NAMESPACE=\(.namespace)", "RUN_ID=\(.run)", "STORAGE_CLASS=\(.storage_class)", "OIDC_ISSUER=\(.oidc_issuer)",
    "ENVOY_IMAGE=\(.images.dispatch)", "LISTENER_IMAGE=\(.images.listener)",
    "PG_IMAGE=\(.images.postgres)", "SOCAT_IMAGE=\(.images.socat)", "RUNNER_IMAGE=\(.images.runner)",
    "PG_TIER=\(.postgres.tier)", "PG_CPU=\(.postgres.cpu)", "PG_MEMORY=\(.postgres.memory)",
    "PG_VOLUME=\(.postgres.volume)", "DISPATCH_MEMORY=\(.dispatch_memory // $dispatch_memory)",
    "PG_MAX_CONNECTIONS=\(.postgres.settings.max_connections)",
    "PG_SHARED_BUFFERS=\(.postgres.settings.shared_buffers)",
    "PG_EFFECTIVE_CACHE_SIZE=\(.postgres.settings.effective_cache_size)",
    "PG_WORK_MEM=\(.postgres.settings.work_mem)",
    "PG_MAINTENANCE_WORK_MEM=\(.postgres.settings.maintenance_work_mem)",
    "PG_MAX_WAL_SIZE=\(.postgres.settings.max_wal_size)",
    "ACCOUNT_JWT=\(.secrets.account_token)",
    "OIDC_KEY_ID=\(.oidc_key.kid)", "OIDC_KEY_X=\(.oidc_key.x)", "OIDC_KEY_Y=\(.oidc_key.y)", "OMP_SESSION=\(.session // "")",
    "PG_PASSWORD=\(.secrets.pg_password)", "DISPATCH_TOKEN=\(.secrets.dispatch_token)",
    "LISTENER_TOKEN=\(.secrets.listener_token)", "SIGNING_KEY=\(.secrets.signing_key)"' "$STATE"
}

# require_own_issuer: refuse, before anything changes, a run whose state.json a cluster.sh from
# before the copy's own token issuer wrote. Such a state.json holds the cluster's https issuer and
# no oidc_key and no account token, so no manifest of it renders again: db-size and redeploy, which
# render one after they have scaled the copy down, would stop there with the copy left down.
require_own_issuer() {
  [ -n "$(state '.oidc_key.kid // empty')" ] ||
    die "$CMD: run $RUN's state.json holds no oidc_key: a cluster.sh from before the copy served its own token issuer made it, so its manifests no longer render. Nothing was changed. Take it down and start a new run: cluster.sh down --namespace $NS, then cluster.sh up"
}

# apply_manifest NAME [KUBECTL ARGS...]: manifests/NAME rendered from state.json, applied
# server-side, or given to the kubectl arguments named instead (the runner pod is created: the
# load-test Role may not patch a pod, and a server-side apply patches). Admission charges every
# new object to the namespace's ResourceQuota, and two objects admitted at once race on the
# quota's status: the loser is refused with "the object has been modified" and nothing of it is
# created. That refusal alone is retried, up to 5 tries 3 s apart; any other failure stops.
apply_manifest() {
  local name=$1 values=() try err
  shift
  [ $# -gt 0 ] || set -- "${SSA[@]}"
  mapfile -t values < <(manifest_values)
  err=$RUN_DIR/tmp/apply-$name.err
  mkdir -p -- "$RUN_DIR/tmp"
  for try in 1 2 3 4 5; do
    if render_manifest "$MANIFESTS/$name" "${values[@]}" | kube "$@" >/dev/null 2>"$err"; then
      return 0
    fi
    if ! grep -q 'the object has been modified' "$err" || ((try == 5)); then break; fi
    note "kubectl $1 of manifests/$name: the quota was updated under it (try $try of 5); retrying in 3 s"
    sleep 3
  done
  cat -- "$err" >&2
  die "kubectl $1 of manifests/$name failed"
}

# pg_tier CPU MEMORY_GI: the Cloud SQL tier db-custom-<CPU>-<MB> and its documented default
# settings (https://cloud.google.com/sql/docs/postgres/flags; manifests/postgres.yaml cites
# each), as the JSON object state.json keeps under postgres.
pg_tier() {
  local cpu=$1 gi=$2 mb=$(($2 * 1024)) conns
  ((gi >= 4)) || die "db-size: Cloud SQL's max_connections table starts its custom tiers at 3.75 GB; give at least 4Gi"
  if ((gi >= 120)); then conns=1000
  elif ((gi >= 60)); then conns=800
  elif ((gi >= 30)); then conns=600
  elif ((gi >= 15)); then conns=500
  elif ((mb * 10 >= 75 * 1024)); then conns=400
  elif ((gi >= 6)); then conns=200
  else conns=100
  fi
  jq -n --argjson cpu "$cpu" --argjson mb "$mb" --argjson gi "$gi" --argjson conns "$conns" '{
    tier: "db-custom-\($cpu)-\($mb)", cpu: "\($cpu)", memory: "\($gi)Gi",
    settings: {max_connections: "\($conns)", shared_buffers: "\($mb / 3 | floor)MB",
      effective_cache_size: "\($mb * 4 / 10 | floor)MB", work_mem: "4MB",
      maintenance_work_mem: "64MB", max_wal_size: "1504MB"}}'
}

# ---- run state --------------------------------------------------------------------------------------

# use_run [any-run]: RUN from --run, else from the lock. A --run that names a run other than the
# lock's is refused: the fixed names its commands would reach (the pods runner and postgres-0,
# the deployments dispatch and listener) belong to the run the lock names. Two kinds of command
# pass any-run, so that a --run of theirs neither compares nor reads the lock: collect, which
# only reads the run's directory on this pod (cmd_collect, collect_run), and the daemons, whose
# parent came through here already -- a lock read of theirs would be an API call with no retry
# before they write the pidfile that start_daemon waits for, and a lock that names another
# run ends the heartbeat at its patch's test op and the sampler with it. Then the run's directory
# and state.json, which must name NS and, when it records one, this PID namespace
# (pid_ns_check); then this command is registered as one that holds the run alive.
use_run() {
  local run=${OPT[run]:-} lock lock_run=""
  if [ -z "$run" ] || [ "${1:-}" != any-run ]; then
    lock=$(kube_lock_get)
    [ -z "$lock" ] || lock_run=$(jq -r '.data.run // ""' <<<"$lock")
  fi
  if [ -z "$run" ]; then
    [ -n "$lock_run" ] || die "namespace $NS has no lock ConfigMap $LOCK, so no run is up there (cluster.sh up first, or name a run with --run)"
    run=$lock_run
  elif [ -n "$lock_run" ] && [ "$run" != "$lock_run" ]; then
    note "the lock ConfigMap $LOCK in $NS names run $lock_run; --run names run $run."
    die "$CMD: run $run is not the run that is up in $NS: run $lock_run is, and the copy's fixed names (the pods runner and postgres-0, the deployments dispatch and listener) all reach its copy, so a command of run $run would drive run $lock_run's. cluster.sh status --namespace $NS reads run $lock_run; cluster.sh collect --namespace $NS --run $run packs run $run's results; cluster.sh down --namespace $NS --run $run removes what is left of run $run."
  fi
  valid run "$run" || die "run id '$run' is not one cluster.sh makes"
  set_run "$run"
  [ -f "$STATE" ] || die "no $STATE: run $run was not started from this pod (LOADTEST_CLUSTER_ROOT $CLUSTER_ROOT)"
  [ "$(jq -r .namespace "$STATE")" = "$NS" ] || die "run $run is in namespace $(jq -r .namespace "$STATE"), not $NS"
  pid_ns_check
  register_command
}

# pid_ns: this process's PID namespace (readlink /proc/self/ns/pid), empty where /proc gives none.
pid_ns() { readlink /proc/self/ns/pid 2>/dev/null || true; }

# pid_ns_foreign: the run was started in a PID namespace that is not this command's, so the pids
# it recorded (its command files, its daemons' pidfiles) name nothing here. It sets
# PID_NS_RECORDED (state.json's pid_ns, empty without state.json or without one in it) and
# PID_NS_HERE (this process's), which its callers name in their messages, and returns 0 only when
# both are set and differ: a state.json from before pid_ns (an older run) and a pod whose /proc
# gives no namespace are never foreign.
pid_ns_foreign() {
  PID_NS_RECORDED=""
  [ ! -f "$STATE" ] || PID_NS_RECORDED=$(jq -r '.pid_ns // ""' "$STATE")
  PID_NS_HERE=$(pid_ns)
  [ -n "$PID_NS_RECORDED" ] && [ -n "$PID_NS_HERE" ] && [ "$PID_NS_RECORDED" != "$PID_NS_HERE" ]
}

# pid_ns_check: refuse, before anything is registered or started, a command of a run that another
# PID namespace started (pid_ns_foreign). A Legion pod runs each role in a PID namespace of its
# own over one CLUSTER_ROOT, so a command from here would register itself as alive for a heartbeat
# it cannot see. Only the role that ran up drives its run; another role runs a copy of its own.
# status (read-only) and down (which deletes the run's objects and the lock without reading a pid)
# never come through here.
pid_ns_check() {
  pid_ns_foreign || return 0
  note "run $RUN was started in PID namespace $PID_NS_RECORDED by pod $(state '.holder_pod // "?"'), and this command runs in $PID_NS_HERE."
  die "$CMD: only the role that ran up can drive run $RUN: its pids mean nothing in this PID namespace, so a command from here would hold a heartbeat it cannot see. Run your own copy in another namespace, or ask that role's holder (issue $(lock_issue)) to run it. cluster.sh status and cluster.sh down work from here."
}

# lock_issue: the issue the lock names, "?" when there is no lock or no issue in it.
lock_issue() {
  local lock
  lock=$(kube_lock_get 2>/dev/null) || lock=""
  [ -n "$lock" ] || {
    echo '?'
    return 0
  }
  jq -r '.data.issue // "?"' <<<"$lock"
}

# proc_start PID: the process's start time (field 22 of /proc/PID/stat, read after the command name,
# which may hold spaces), so a pid the kernel reused for another process is told apart.
proc_start() { sed -E 's/^.*\) //' "/proc/$1/stat" 2>/dev/null | cut -d' ' -f20; }

# register_command: this command of RUN (never one of its daemons) is alive: its pid in
# <run>/commands/, holding its start time. The heartbeat renews the lock only while one is.
register_command() {
  [[ $CMD == _* ]] && return 0
  mkdir -p -- "$RUN_DIR/commands"
  proc_start "$$" >"$RUN_DIR/commands/$$"
}

# run_command_alive: the run is being driven: some command of RUN that registered itself is still
# the same live process, or a hold (--keep-for, cluster.sh hold) has not expired yet. The file of
# each command that is not that live process any more is removed.
run_command_alive() {
  local f pid until alive=1
  for f in "$RUN_DIR"/commands/*; do
    [ -f "$f" ] || continue
    pid=${f##*/}
    if [[ $pid =~ ^[0-9]+$ ]] && [ -n "$(<"$f")" ] && [ "$(proc_start "$pid")" = "$(<"$f")" ]; then
      alive=0
    else
      rm -f -- "$f"
    fi
  done
  if ((alive != 0)); then
    until=$(hold_until)
    [ -z "$until" ] || ((EPOCHSECONDS >= until)) || alive=0
  fi
  return "$alive"
}

# The hold: <run>/hold-until, the epoch second a hold of the run ends. run_command_alive calls a
# held run alive, so its heartbeat keeps renewing the lock with no command of it running and the
# copy stays whole for the steps and replays its caller types by hand; after the hold expires an
# abandoned run ages and goes stale as any other. all --keep writes one for --keep-for (default
# KEEP_FOR_DEFAULT), cluster.sh hold sets or extends it, and down removes it.
KEEP_FOR_DEFAULT=2h

# hold_until: the run's hold's end as epoch seconds; empty when it holds none.
hold_until() {
  local until
  until=$(cat -- "$RUN_DIR/hold-until" 2>/dev/null) || return 0
  [[ $until =~ ^[0-9]+$ ]] || return 0
  printf '%s\n' "$until"
}

# hold_set SECONDS: hold the run for SECONDS from now. It fails when the run has no directory here.
hold_set() {
  [ -d "$RUN_DIR" ] || return 1
  printf '%s\n' "$((EPOCHSECONDS + $1))" >"$RUN_DIR/hold-until"
}

# hold_at EPOCH: an epoch second as RFC 3339 UTC.
hold_at() { date -u -d "@$1" +%Y-%m-%dT%H:%M:%SZ; }

set_run() {
  RUN=$1
  RUN_DIR=$CLUSTER_ROOT/$RUN
  STATE=$RUN_DIR/state.json
  LOADGEN=$RUN_DIR/loadgen
  STORED_ORDER_BIN=$RUN_DIR/envoy-dispatch
  BROWSERTYPE_BIN=$RUN_DIR/browsertype
}

# state FILTER: one value of state.json.
state() { jq -r "$1" "$STATE"; }

# state_set FILTER [jq args...]: rewrite state.json through a filter, keeping it mode 600.
state_set() {
  local filter=$1 tmp
  shift
  tmp=$(umask 077 && mktemp "$RUN_DIR/.state.XXXXXX")
  jq "$@" "$filter" "$STATE" >"$tmp"
  mv -- "$tmp" "$STATE"
}

# loadgen_local ARGS: the run's loadgen on the worker pod, with its root in the run directory.
loadgen_local() { LOADTEST_ROOT=$RUN_DIR "$LOADGEN" "$@"; }

# endpoints JOB: every endpoint flag of loadgen seed and run (guard.go), into ENDPOINTS, and the
# directory in the runner that the job's credentials go in, into JOB_SECRETS: RUNNER_SECRETS/
# JOB.<random>, so two starts of one job name, of this command or of another one of the run, never
# share one. The three credentials are their -…-file forms, naming the files runner_start -c and
# replay_checksum write there (RUNNER_CREDENTIALS), so no credential is an argument of kubectl here
# or of anything in the runner pod. -metrics is the address manifests/dispatch.yaml gives
# Dispatch as DISPATCH_METRICS_ADDR. If Dispatch serves nothing there, each sample has empty
# metrics and the sampler records each scrape as a failed read.
endpoints() {
  JOB_SECRETS=$RUNNER_SECRETS/$1.$(random_hex 8)
  [[ $JOB_SECRETS =~ ^/work/secrets/[A-Za-z0-9._-]+$ ]] || die "the runner job name '$1' is not letters, digits, '.', '_' and '-' alone"
  ENDPOINTS=(
    -url "http://dispatch.$NS.svc:8766" -token-file "$JOB_SECRETS/dispatch-token"
    -listener "http://listener.$NS.svc:9020" -listener-token-file "$JOB_SECRETS/listener-token"
    -nats "nats://nats.$NS.svc:4222" -nats-mon "http://nats-0.nats-headless.$NS.svc:8222"
    -pprof "http://dispatch-pprof.$NS.svc:6061" -metrics "http://dispatch-metrics.$NS.svc:6062"
    -pg-file "$JOB_SECRETS/pg-url" -nats-server-name nats-0
  )
}

pg_url() { printf 'postgres://dispatch:%s@postgres.%s.svc:5432/dispatch?sslmode=disable\n' "$(state .secrets.pg_password)" "$NS"; }

# credentials: the copy's Dispatch agent token, listener token and Postgres URL, one a line, in the
# order RUNNER_CREDENTIALS writes them: the standard input of the runner call that writes them.
credentials() {
  state .secrets.dispatch_token && state .secrets.listener_token && pg_url
}

# RUNNER_SECRETS is where the runner jobs' credentials live: one directory per start under it
# (endpoints).
RUNNER_SECRETS=/work/secrets

# RUNNER_CREDENTIALS: the runner sh's own lines that claim the directory $secrets names and write
# the three lines of its standard input (credentials) into it, at mode 700, each file mode 600:
# dispatch-token, listener-token and pg-url, the files endpoints names. The claim is one mkdir,
# which fails on a directory that is there, so a start never writes into, or removes, another
# start's. Only sh builtins (read, printf) touch a credential, so none is an argument of a process
# there either. A claim that fails ends the sh with 1 and removes nothing; a read or a write that
# fails, or a HUP or TERM that reaches it while it writes, removes the directory and ends the sh,
# before anything is started (a signal that comes while read waits on standard input is taken once
# that read returns).
# shellcheck disable=SC2016 # expanded by the runner's sh
RUNNER_CREDENTIALS='(umask 077 && mkdir -p -- "${secrets%/*}" && mkdir -- "$secrets") || exit 1; trap "rm -rf -- \"\$secrets\"; exit 143" HUP INT TERM; (umask 077 && for f in dispatch-token listener-token pg-url; do IFS= read -r v && printf "%s\n" "$v" >"$secrets/$f" || exit 1; done) || { rm -rf -- "$secrets"; exit 1; }'

# RUNNER_SECRETS_CLEANUP: the traps of the runner sh that waits on a job given credentials: its
# EXIT removes the directory $secrets names, and a HUP, INT or TERM exits through that EXIT, which
# dash, the runner image's sh, runs on no signal it does not trap. A sh started ignoring a signal
# cannot trap it: a detached job's sh ignores INT, as sh does in every background job, so an INT
# leaves it and its job running, and the directory goes when the job ends.
# shellcheck disable=SC2016 # expanded by the runner's sh
RUNNER_SECRETS_CLEANUP='trap "rm -rf -- \"\$secrets\"" EXIT; trap "exit 143" HUP INT TERM; '

# ---- the lock -------------------------------------------------------------------------------------

# kube_lock_get: the lock ConfigMap as JSON, empty when there is none.
kube_lock_get() {
  kube get configmap "$LOCK" --ignore-not-found -o json || die "kubectl could not read ConfigMap $LOCK in $NS"
}

# copy_is_ours WHAT: the lock still names this run, so WHAT -- a pod, a deployment, a runner job
# or a file of the copy, each of which carries the same fixed name in every run -- is this run's
# to stop, kill or remove. It reads the lock itself, LOCK_READ_TRIES tries
# LOCK_READ_RETRY_SECONDS apart, and never dies: a read of its own is the one thing a guarded
# write may not be refused for. It answers in three ways, the last two naming WHAT and why:
#
#   0  the copy is this run's. A read that found no lock at all (the namespace has none) says
#      nothing, and the caller acts as it would have.
#   1  the lock names another run, so the copy those fixed names reach is that run's.
#   2  no try answered, so nothing here knows whose that copy is. The note carries the words of
#      the last try's own failure (kubectl's, and kube_lock_get's die), which is all anyone is
#      told about a lock that could not be read.
#
# Every guarded helper refuses on either (copy_exec, through it runner_exec, postgres_exec and
# psql_write, runner_put, scale_to and runner_stop, which the header lists). The two pollers
# that come back -- pg_disk_watch and runner_wait's stop at its deadline -- end on 1 and act on
# nothing at a poll that answered 2, reading again at the next one: no answer is no reason to
# stop watching a step that still runs. Each of their polls asks this once and no more: both
# stop a job through runner_stop, which reads the lock here and, on 0, sends the signal itself
# and says whether kubectl delivered it, so no second read can fail where the first answered
# and leave the job running.
copy_is_ours() {
  local lock try rc err ans=2 errs
  # kubectl's own words for a read that failed, kept through a file: one command substitution
  # gives back the lock or that text, never both. /dev/null when this pod has nowhere to write,
  # and then the note below has no words to carry.
  errs=$(mktemp "${TMPDIR:-/tmp}/lock-read.XXXXXX" 2>/dev/null) || errs=/dev/null
  for ((try = 1; try <= LOCK_READ_TRIES; try++)); do
    rc=0
    # kube_lock_get dies in this command substitution's subshell alone, so a failed read is this
    # loop's to answer for, and each try leaves its standard error in errs for the note.
    lock=$(kube_lock_get 2>"$errs") || rc=$?
    if ((rc == 0)); then
      ans=0
      if [ -n "$lock" ] && [ "$(jq -r '.data.run // ""' <<<"$lock")" != "$RUN" ]; then
        ans=1
        note "the lock no longer names run $RUN, so $1 is another run's now; this run stops and removes nothing of it"
      fi
      break
    fi
    ((try == LOCK_READ_TRIES)) || sleep "$LOCK_READ_RETRY_SECONDS"
  done
  if ((ans == 2)); then
    err=$(<"$errs")
    err=${err//$'\n'/ }
    note "could not read the lock $LOCK in $NS after $LOCK_READ_TRIES tries (the last one said: ${err:-nothing}), so whether $1 is still this run's is not known; this run stops and removes nothing"
  fi
  [ "$errs" = /dev/null ] || rm -f -- "$errs"
  return "$ans"
}

# step_gone PID START: the process PID is gone, or is another process now (its start time is no
# longer the START proc_start read when it was the step shell), or the run directory is gone. A
# step killed outright (a SIGKILL, an OOM, a worker turn cut short) runs neither
# pg_disk_watch_stop nor its EXIT trap, so what it left on this pod -- its disk watcher, the wait
# on its runner job (a command substitution the kill does not reach either) and the drive's sampler
# loop -- would poll on for ever. Step names, job names and pods repeat across runs, so such an
# orphan would later record a failure in a dead step's directory, sample a later drive into an old
# file, or TERM a new run's job of the same name. Each poll of pg_disk_watch, runner_wait and
# sample_role_loop asks this, and ends once it is true.
step_gone() {
  [ "$(proc_start "$1")" != "$2" ] || [ ! -d "$RUN_DIR" ]
}

# heartbeat_age RFC3339: seconds since it, or "unknown".
heartbeat_age() {
  local t
  t=$(date -u -d "$1" +%s 2>/dev/null) || {
    echo unknown
    return
  }
  echo $(($(now) - t))
}

# refuse_lock JSON: exit 2, naming the lock's holder and its heartbeat's age; past 15 min it is
# stale, and then the holder to confirm with before the down command that clears it is named. A
# stale heartbeat is not proof that the run is abandoned: a held run (--keep-for) whose hold
# expired, or a holder whose pod is wedged, still owns the copy its issue is measuring, and the
# down deletes a seeded copy that took an hour to make.
refuse_lock() {
  local pod uid issue run started hb age
  IFS=$'\t' read -r pod uid issue run started hb < <(jq -r '.data | [."holder-pod", ."holder-uid", .issue, .run, .started, .heartbeat] | map(. // "?") | @tsv' <<<"$1")
  age=$(heartbeat_age "$hb")
  note "namespace $NS is locked: ConfigMap $LOCK names run $run, holder pod $pod (uid $uid, issue $issue), started $started, last heartbeat $hb, $age s ago."
  if [[ $age =~ ^[0-9]+$ ]] && ((age > STALE_SECONDS)); then
    note "that heartbeat is older than $((STALE_SECONDS / 60)) min, so the holder is stale: pod $pod, issue $issue."
    note "confirm with issue $issue's holder that run $run is abandoned before you clear it (ask on $issue: a kept run holds its copy for typing steps and replays, and the down below deletes it)."
    note "once they confirm, clear its copy and the lock with: cluster.sh down --namespace $NS --run $run"
  else
    note "one copy at a time: wait for that run to end (its holder updates the heartbeat every 60 s)"
  fi
  exit 2
}

# kube_lock_take: create the lock ConfigMap for RUN; refuse_lock when another run holds it.
kube_lock_take() {
  local now existing
  now=$(utc_now)
  existing=$(kube_lock_get)
  [ -z "$existing" ] || refuse_lock "$existing"
  if ! jq -n --arg name "$LOCK" --arg run "$RUN" --arg pod "$HOLDER_POD" --arg uid "$POD_UID" \
    --arg issue "$LEGION_ISSUE" --arg now "$now" --arg run_label "$RUN_LABEL" '{apiVersion: "v1", kind: "ConfigMap",
      metadata: {name: $name, labels: {"app.kubernetes.io/part-of": "dispatch-loadtest", ($run_label): $run}},
      data: {"holder-pod": $pod, "holder-uid": $uid, issue: $issue, run: $run, started: $now, heartbeat: $now}}' |
    kube create -f - >/dev/null; then
    existing=$(kube_lock_get)
    [ -z "$existing" ] || refuse_lock "$existing"
    die "kubectl could not create the lock ConfigMap $LOCK in $NS"
  fi
}

# ---- background daemons -------------------------------------------------------------------------------

# start_daemon NAME: `cluster.sh _NAME` in a session of its own, so it outlives this command and
# down stops it with its children by its process group. It writes its pidfile itself, and this
# waits for whichever comes first, that pidfile or the daemon's end, with no count of naps: a
# daemon a loaded machine is slow to start is still starting, not failed. setsid runs the daemon
# in place, since this shell's background job leads no process group of its own, so $! is the
# daemon itself; a daemon that has ended is gone or a zombie (pid_running). Job control is off for
# the start (set +m, undone at return by local -): with it on, as SHELLOPTS=monitor or a sourcing
# interactive shell gives it, the job would lead its own group, setsid would fork, and $! would be
# a launcher that exits at once while its daemon lives on.
start_daemon() {
  local name=$1 daemon
  local -
  set +m
  setsid bash "$SELF" "_$name" --namespace "$NS" --run "$RUN" >>"$RUN_DIR/logs/$name.log" 2>&1 </dev/null &
  daemon=$!
  until daemon_alive "$name"; do
    pid_running "$daemon" || {
      daemon_alive "$name" && return 0
      die "the $name daemon ended before this command saw its pidfile name it running; see $RUN_DIR/logs/$name.log"
    }
    sleep 0.1
  done
}

# pid_running PID: PID is a process that has not ended. A child that has ended stays a zombie,
# which kill -0 still finds, until this shell reaps it. The 2>/dev/null comes before the read's
# input, so bash's own message for a /proc/PID that is gone is silenced too.
pid_running() {
  local stat
  read -r stat 2>/dev/null <"/proc/$1/stat" || return 1
  stat=${stat##*) }
  [ "${stat%% *}" != Z ]
}

# daemon_pid NAME: prints the pid that NAME's pidfile names when that is a live `cluster.sh _NAME`
# of this run, and fails otherwise. It reads the pidfile once. A daemon removes its own pidfile when
# it ends (the heartbeat's and the sampler's ends), so a second read can find no file.
daemon_pid() {
  local pid
  pid=$(cat -- "$RUN_DIR/$1.pid" 2>/dev/null) || return 1
  [[ $pid =~ ^[0-9]+$ ]] || return 1
  tr '\0' ' ' <"/proc/$pid/cmdline" 2>/dev/null | grep -qF -- "_$1 --namespace $NS --run $RUN" || return 1
  printf '%s\n' "$pid"
}

# daemon_alive NAME: NAME's pidfile names a live `cluster.sh _NAME` of this run.
daemon_alive() {
  daemon_pid "$1" >/dev/null
}

ensure_daemons() {
  local name
  for name in heartbeat sampler; do
    daemon_alive "$name" || {
      note "the $name daemon is not running; starting it"
      start_daemon "$name"
    }
  done
}

stop_daemon() {
  local name=$1 pid i
  if pid=$(daemon_pid "$name"); then
    kill -TERM -- "-$pid" 2>/dev/null || kill -TERM "$pid" 2>/dev/null || true
    for ((i = 0; i < 100; i++)); do
      kill -0 "$pid" 2>/dev/null || break
      sleep 0.1
    done
  fi
  rm -f -- "$RUN_DIR/$name.pid"
}

# The heartbeat: every 60 s, the lock's heartbeat, by a JSON patch that first tests that the lock
# still names this run; it ends when the lock is gone or another run's, and when nothing drives the
# run any more (run_command_alive: no registered command of it is alive, and no hold holds it). A
# command that dies without its EXIT trap (killed, an OOM, a worker turn interrupted) then leaves a
# lock that ages, so after 15 min the next up names it stale with the down command; the run's next
# command restarts the heartbeat (ensure_daemons), and the sampler ends with the heartbeat.
cmd__heartbeat() {
  parse "namespace run" "" "$@"
  use_run any-run
  printf '%s\n' "$$" >"$RUN_DIR/heartbeat.pid"
  local patch out lock
  while :; do
    sleep 60
    if ! run_command_alive; then
      note "heartbeat: no command of run $RUN is alive and no hold holds it; stopping, so the lock ages and goes stale"
      rm -f -- "$RUN_DIR/heartbeat.pid"
      exit 0
    fi
    patch=$(jq -nc --arg run "$RUN" --arg now "$(utc_now)" \
      '[{op: "test", path: "/data/run", value: $run}, {op: "replace", path: "/data/heartbeat", value: $now}]')
    if ! out=$(kube patch configmap "$LOCK" --type json -p "$patch" 2>&1); then
      lock=$(kube_lock_get 2>/dev/null) || {
        note "heartbeat: $out"
        continue
      }
      if [ -z "$lock" ] || [ "$(jq -r .data.run <<<"$lock")" != "$RUN" ]; then
        note "heartbeat: the lock no longer names run $RUN; stopping"
        exit 0
      fi
      note "heartbeat: $out"
    fi
  done
}

# ---- the cgroup sampler ---------------------------------------------------------------------------

# SAMPLER_GRACE_CHECKS: the sampler ends by the heartbeat's rule (sampler_wait), so no role loop of
# a killed or torn-down run samples on: every 60 s it looks for a live heartbeat of the run, and
# stops after this many checks in a row with none, a grace of at least 60 s for a heartbeat that
# the run's next command is restarting.
SAMPLER_GRACE_CHECKS=2

# The script each copy container runs under one long-lived kubectl exec: every 5 s, its cgroup v2
# counters as "key value" lines, then "end". One exec per container for the whole run, not one per
# sample, keeps the worker's CPU low; the worker stamps each sample with its own clock. memory_max
# is memory.max as the kernel writes it: the limit in bytes, or max for a container with none.
# shellcheck disable=SC2016 # expanded by the container's sh
SAMPLE_SCRIPT='while :; do
  for f in cpu.stat cpu.max memory.current memory.stat memory.max; do [ -r "/sys/fs/cgroup/$f" ] || echo "error /sys/fs/cgroup/$f is not readable"; done
  grep -E "^(usage_usec|throttled_usec) " /sys/fs/cgroup/cpu.stat
  echo "cpu_max $(cat /sys/fs/cgroup/cpu.max)"
  echo "memory_current $(cat /sys/fs/cgroup/memory.current)"
  grep "^inactive_file " /sys/fs/cgroup/memory.stat
  m=; read -r m </sys/fs/cgroup/memory.max; echo "memory_max $m"
  echo end
  sleep 5
done'

# role_target ROLE: the pod role label, the container and (NATS) the pod name of a sampled role.
# drive, the open-documents drive's Job, is sampled only while that Job runs (drive_sample_start),
# never by the sampler, whose roles are SAMPLE_ROLES.
role_target() {
  T_POD=""
  case $1 in
    dispatch) T_ROLE=dispatch T_CONTAINER=envoy-dispatch ;;
    pprof) T_ROLE=dispatch T_CONTAINER=pprof ;;
    postgres) T_ROLE=postgres T_CONTAINER=postgres ;;
    nats-[0-2]) T_ROLE=nats T_CONTAINER=nats T_POD=$1 ;;
    listener) T_ROLE=listener T_CONTAINER=envoy-listener ;;
    runner) T_ROLE=runner T_CONTAINER=runner ;;
    drive) T_ROLE=drive T_CONTAINER=drive ;;
    *) die "no sampled role $1" ;;
  esac
}

# find_pod ROLE [NAME]: a running pod of the run with that role label (and that name), not being
# deleted; empty when none.
find_pod() {
  local pods
  pods=$(kube get pods -l "$RUN_LABEL=$RUN,$ROLE_LABEL=$1" -o json) || return 1
  running_pod "$pods" "$1" "${2:-}"
}

# running_pod PODS ROLE [NAME]: in PODS (kubectl get pods -o json), a running pod with that role
# label (and that name), not being deleted; empty when none.
running_pod() {
  jq -r --arg label "$ROLE_LABEL" --arg role "$2" --arg name "${3:-}" '[.items[] | select(.metadata.deletionTimestamp == null
    and .status.phase == "Running" and .metadata.labels[$label] == $role and ($name == "" or .metadata.name == $name))
    | .metadata.name][0] // empty' <<<"$1"
}

# sample_at: the worker's clock, RFC 3339 with microseconds, into AT.
sample_at() {
  local now=$EPOCHREALTIME
  printf -v AT '%(%Y-%m-%dT%H:%M:%S)T' "${now%.*}"
  AT+=".${now#*.}Z"
}

# emit_error ROLE POD CONTAINER MESSAGE OUT: a failed read: the error, and no number.
emit_error() {
  local msg=$4
  msg=${msg//\\/\\\\}
  msg=${msg//\"/\\\"}
  msg=${msg//[$'\001'-$'\037']/ }
  sample_at
  printf '{"at":"%s","role":"%s","pod":"%s","container":"%s","usage_usec":null,"throttled_usec":null,"cpu_max":"","memory_current":null,"inactive_file":null,"memory_max":"","error":"%s"}\n' \
    "$AT" "$1" "$2" "$3" "$msg" >>"$5"
}

# parse_samples ROLE POD CONTAINER OUT: SAMPLE_SCRIPT's blocks from stdin, one cgroupSample line
# per block; a block missing a number, or whose memory.max is neither digits nor max, is an error
# line. Returns when the stream ends or stays silent for 30 s.
parse_samples() {
  local role=$1 pod=$2 ctr=$3 out=$4 line usage="" thr="" cmax="" cur="" inact="" mmax="" err=""
  while IFS= read -r -t 30 line; do
    case $line in
      "usage_usec "*) usage=${line#* } ;;
      "throttled_usec "*) thr=${line#* } ;;
      "cpu_max "*) cmax=${line#* } ;;
      "memory_current "*) cur=${line#* } ;;
      "inactive_file "*) inact=${line#* } ;;
      "memory_max "*) mmax=${line#* } ;;
      "error "*) err+="${err:+; }${line#* }" ;;
      end)
        if [ -z "$err" ] && [[ $usage =~ ^[0-9]+$ && $thr =~ ^[0-9]+$ && $cur =~ ^[0-9]+$ && $inact =~ ^[0-9]+$ ]] &&
          [[ $cmax =~ ^(max|[0-9]+)\ [0-9]+$ && $mmax =~ ^(max|[0-9]+)$ ]]; then
          sample_at
          printf '{"at":"%s","role":"%s","pod":"%s","container":"%s","usage_usec":%s,"throttled_usec":%s,"cpu_max":"%s","memory_current":%s,"inactive_file":%s,"memory_max":"%s","error":""}\n' \
            "$AT" "$role" "$pod" "$ctr" "$usage" "$thr" "$cmax" "$cur" "$inact" "$mmax" >>"$out"
        else
          emit_error "$role" "$pod" "$ctr" "incomplete read: ${err:-usage_usec=$usage throttled_usec=$thr cpu.max=$cmax memory.current=$cur inactive_file=$inact memory.max=$mmax}" "$out"
        fi
        usage="" thr="" cmax="" cur="" inact="" mmax="" err=""
        ;;
    esac
  done
}

# sample_role_once ROLE OUT: find the role's pod, stream its samples into OUT until the stream
# ends, then write the error line that says why. Pods change on every reset, so each stream
# starts with a fresh lookup by label.
sample_role_once() {
  local role=$1 out=$2 pod errf kpid
  role_target "$role"
  errf=$(mktemp "$RUN_DIR/tmp/sampler.XXXXXX")
  if ! pod=$(find_pod "$T_ROLE" "$T_POD" 2>"$errf"); then
    emit_error "$role" "" "$T_CONTAINER" "pod lookup failed: $(tr '\n' ' ' <"$errf")" "$out"
  elif [ -z "$pod" ]; then
    emit_error "$role" "" "$T_CONTAINER" "no running pod with labels $RUN_LABEL=$RUN,$ROLE_LABEL=$T_ROLE${T_POD:+ named $T_POD}" "$out"
  else
    parse_samples "$role" "$pod" "$T_CONTAINER" "$out" < <(exec kubectl -n "$NS" exec "$pod" -c "$T_CONTAINER" -- sh -c "$SAMPLE_SCRIPT" 2>"$errf")
    kpid=$!
    kill "$kpid" 2>/dev/null || true
    wait "$kpid" 2>/dev/null || true
    emit_error "$role" "$pod" "$T_CONTAINER" "the kubectl exec stream ended or went silent for 30 s: $(tr '\n' ' ' <"$errf" | tail -c 400)" "$out"
  fi
  rm -f -- "$errf"
}

# sample_role_loop ROLE OUT [PID START]: sample ROLE into OUT in a loop until TERM (removing any
# temp file sample_role_once holds) or, when PID and START are given, until step_gone says that
# shell is gone (an open stream still ends with its pod).
sample_role_loop() {
  local role=$1 out=$2 pid=${3:-} start=${4:-} errf=""
  trap '[ -z "${errf:-}" ] || rm -f -- "$errf"; exit 143' TERM
  while [ -z "$pid" ] || ! step_gone "$pid" "$start"; do
    # In an || context errexit is off inside, so no failed read ends the role's loop.
    sample_role_once "$role" "$out" || true
    [ -z "$pid" ] || ! step_gone "$pid" "$start" || break
    sleep 5
  done
}

# The sampler: one role loop per sampled container, each holding its own kubectl exec, until
# sampler_wait says the run is over.
cmd__sampler() {
  parse "namespace run" "" "$@"
  use_run any-run
  printf '%s\n' "$$" >"$RUN_DIR/sampler.pid"
  local role
  for role in "${SAMPLE_ROLES[@]}"; do
    sample_role_loop "$role" "$RUN_DIR/cgroup.jsonl" &
  done
  sampler_wait
}

# sampler_wait: hold the role loops while a heartbeat of the run lives, then stop every one of them
# and exit. Without it, a run whose commands and heartbeat are gone (killed, or a down from another
# pod) keeps eight kubectl execs open for ever and appends an error line of each to cgroup.jsonl
# every 5 s. The sampler is a session of its own (start_daemon), so one TERM of its process group
# ends every role loop with its kubectl exec; the pidfile goes first, so the run's next command
# starts a sampler again (ensure_daemons), and TERM is ignored here (the loops were started before
# that, so they still take it) so this process reaches its own exit.
sampler_wait() {
  local misses=0 why=""
  while [ -z "$why" ]; do
    sleep 60
    if [ ! -d "$RUN_DIR" ]; then
      why="the run directory $RUN_DIR is gone"
    elif daemon_alive heartbeat; then
      misses=0
    elif ((++misses >= SAMPLER_GRACE_CHECKS)); then
      why="no heartbeat of run $RUN has been alive for $((SAMPLER_GRACE_CHECKS * 60)) s"
    fi
  done
  note "sampler: $why; stopping every role loop with its kubectl exec, and exiting"
  rm -f -- "$RUN_DIR/sampler.pid"
  trap '' TERM
  kill -TERM -- "-$$" 2>/dev/null || true
  exit 0
}

# ---- the copy -------------------------------------------------------------------------------------

# psql_at DB SQL: one value per line, through psql in the Postgres pod, for SQL that only reads
# (kube_read retries it once on a transient API server error). psql_write DB SQL: the same for
# SQL that writes, through postgres_exec and never retried.
psql_at() {
  kube_read exec postgres-0 -c postgres -- psql -X -U dispatch -d "$1" -v ON_ERROR_STOP=1 -At -c "$2"
}
psql_write() {
  postgres_exec psql -X -U dispatch -d "$1" -v ON_ERROR_STOP=1 -At -c "$2"
}

# copy_exec POD CONTAINER WHAT [-t SECONDS] [-i] ARGS: ARGS in POD's CONTAINER, for a call that
# writes, kills or removes something there. The two options come in either order and end at the
# first argument that is neither: with -t the call is bounded at SECONDS (kube_for) instead of
# kube's 300 s, which a long stream, a pg_restore or the replay's bundle would be cut at; with
# -i, ARGS read this command's standard input. POD carries the same name in every run, so the
# lock is read first (copy_is_ours WHAT): once it names another run, or no read of it answered,
# nothing runs, and the status is 1 with that note, which the caller's own die or note follows.
# A read of either pod goes through psql_at or kube_read exec instead, unguarded and retried.
copy_exec() {
  local pod=$1 container=$2 what=$3 seconds=300 stdin=()
  shift 3
  while :; do
    case ${1:-} in
    -t)
      seconds=$2
      shift 2
      ;;
    -i)
      stdin=(-i)
      shift
      ;;
    *) break ;;
    esac
  done
  copy_is_ours "$what" || return 1
  kube_for "$seconds" exec "${stdin[@]}" "$pod" -c "$container" -- "$@"
}

# postgres_exec [-t SECONDS] [-i] ARGS: ARGS in the Postgres pod's postgres container, for a
# call that writes or removes something there (psql_write's SQL, the replay dump streamed in,
# restored and removed), guarded by the lock (copy_exec).
postgres_exec() { copy_exec postgres-0 postgres "the Postgres pod postgres-0" "$@"; }

db_exists() { [ "$(psql_at postgres "select count(*) from pg_database where datname = '$1'")" = 1 ]; }

# pg_has_table DB TABLE: DB holds public.TABLE.
pg_has_table() { [ "$(psql_at "$1" "select to_regclass('public.$2') is not null")" = t ]; }

# pg_stats FILE: Postgres's write-out counters as one JSON object (the time read, pg_stat_bgwriter,
# and pg_stat_checkpointer where it exists: Postgres 17 and later), so a disk-bound step shows. A
# failed read is said and leaves no file; the step goes on.
pg_stats() {
  local file=$1 has sql
  if ! has=$(psql_at postgres "select to_regclass('pg_catalog.pg_stat_checkpointer') is not null"); then
    note "reading Postgres's write-out counters failed; no ${file##*/}"
    return 0
  fi
  sql="select json_build_object('at', now(), 'bgwriter', (select row_to_json(b) from pg_stat_bgwriter b)"
  [ "$has" != t ] || sql+=", 'checkpointer', (select row_to_json(c) from pg_stat_checkpointer c)"
  if psql_at postgres "$sql)" >"$file.tmp" && jq -e .bgwriter "$file.tmp" >/dev/null 2>&1; then
    mv -- "$file.tmp" "$file"
  else
    rm -f -- "$file.tmp"
    note "reading Postgres's write-out counters failed; no ${file##*/}"
  fi
}

# ---- the Postgres data volume -----------------------------------------------------------------

# pg_disk: the Postgres data volume's size, used and free bytes, as one line "SIZE USED FREE",
# from df in the Postgres pod (a read, so kube_read retries a transient API server error). When
# the read or its parse fails it prints why, in one line, and returns 1, so the caller records a
# reading with that error and no number.
pg_disk() {
  local out rc=0
  out=$(kube_read exec postgres-0 -c postgres -- df -B1 --output=size,used,avail "$PG_DATA_MOUNT" 2>&1) || rc=$?
  if ((rc != 0)); then
    printf 'df of %s in postgres-0 failed (exit %s): %s\n' "$PG_DATA_MOUNT" "$rc" "$(tr '\n' ' ' <<<"$out")"
    return 1
  fi
  if awk '$1 ~ /^[0-9]+$/ && $2 ~ /^[0-9]+$/ && $3 ~ /^[0-9]+$/ { print $1, $2, $3; found = 1; exit }
    END { exit !found }' <<<"$out"; then
    return 0
  fi
  printf 'df of %s in postgres-0 gave no size, used and free bytes: %s\n' "$PG_DATA_MOUNT" "$(tr '\n' ' ' <<<"$out")"
  return 1
}

# pg_disk_sample FILE: one reading of the volume, into the step's readings FILE (one JSON object
# per line) and into PG_DISK_SIZE, PG_DISK_USED and PG_DISK_FREE. A read that failed is a sample
# with error and no number (never 0), leaves the three empty, is said, and returns 1.
pg_disk_sample() {
  local file=$1 out
  PG_DISK_SIZE="" PG_DISK_USED="" PG_DISK_FREE=""
  if out=$(pg_disk); then
    read -r PG_DISK_SIZE PG_DISK_USED PG_DISK_FREE <<<"$out"
    jq -nc --arg at "$(utc_now)" --argjson size "$PG_DISK_SIZE" --argjson used "$PG_DISK_USED" --argjson free "$PG_DISK_FREE" \
      '{at: $at, size_bytes: $size, used_bytes: $used, free_bytes: $free}' >>"$file"
    return 0
  fi
  jq -nc --arg at "$(utc_now)" --arg why "$out" '{at: $at, error: $why}' >>"$file"
  note "reading the Postgres data volume failed: $out"
  return 1
}

# pg_disk_low: the last reading leaves less than PG_DISK_MIN_FREE_PCT of the volume free. A
# reading that failed holds no number, and is never low: a read that did not happen measures
# nothing.
pg_disk_low() {
  [ -n "$PG_DISK_SIZE" ] && ((PG_DISK_SIZE > 0)) || return 1
  ((PG_DISK_FREE * 100 < PG_DISK_SIZE * PG_DISK_MIN_FREE_PCT))
}

# pg_disk_gib BYTES: BYTES in GiB with one decimal, for a message.
pg_disk_gib() { awk -v b="$1" 'BEGIN { printf "%.1f GiB", b / 1073741824 }'; }

# pg_disk_detail: the last reading as one phrase, for the step failure it is the detail of: the
# volume and its size, what is used and what is free, the threshold, and the flag that gives a
# bigger volume.
pg_disk_detail() {
  printf '%s is %s, %s used, %s free (%s%% of it), under the %s%% (%s) a step needs; up --pg-volume SIZE gives a bigger volume (default %s, at most %sGi)' \
    "$PG_DATA_MOUNT" "$(pg_disk_gib "$PG_DISK_SIZE")" "$(pg_disk_gib "$PG_DISK_USED")" "$(pg_disk_gib "$PG_DISK_FREE")" \
    "$((PG_DISK_FREE * 100 / PG_DISK_SIZE))" "$PG_DISK_MIN_FREE_PCT" "$(pg_disk_gib $((PG_DISK_SIZE * PG_DISK_MIN_FREE_PCT / 100)))" \
    "$PG_VOLUME_DEFAULT" "$PG_VOLUME_MAX_GI"
}

# pg_disk_write DIR FILE: DIR/pg-disk.json from the step's readings FILE: the volume's size, the
# used bytes before and after the load and the highest of them, the least free, every reading with
# its time, and the threshold the step held to. A reading that failed is a sample with error and
# no number, and counts for none of the figures, which are null (never 0) when no reading gave a
# number. FILE is removed once the file is written.
pg_disk_write() {
  local dir=$1 file=$2
  [ -f "$file" ] || return 0
  # shellcheck disable=SC2016 # $read and $pct are jq's variables
  if jq -s --argjson pct "$PG_DISK_MIN_FREE_PCT" '[.[] | select(has("error") | not)] as $read
    | {size_bytes: ($read | last | .size_bytes), used_before: ($read | first | .used_bytes),
      used_after: ($read | last | .used_bytes), used_peak: ($read | map(.used_bytes) | max),
      free_min: ($read | map(.free_bytes) | min), samples: ., threshold_pct: $pct}' "$file" >"$dir/pg-disk.json.tmp"; then
    mv -- "$dir/pg-disk.json.tmp" "$dir/pg-disk.json"
    rm -f -- "$file"
  else
    rm -f -- "$dir/pg-disk.json.tmp"
    note "step ${dir##*/}: summing the Postgres data volume's readings failed; no pg-disk.json"
  fi
}

# pg_disk_watch NAME DIR JOB FILE PID START: a reading of the volume into FILE every
# PG_DISK_POLL_SECONDS while the step's loadgen run JOB runs in the runner. The first reading
# under the threshold stops JOB and the step's browser typing, records the step failed (kind
# pg_disk) with the reading, and ends the watch: Postgres never reaches a full volume with load
# still arriving, and the step's after-work runs as it does for any step. run_in_runner starts it
# in the background, and pg_disk_watch_stop ends it on every path out of the step.
#
# PID and START are the step shell's pid and its start time (proc_start): each poll ends the
# watch, recording nothing and stopping nothing, once step_gone says that shell is gone, which
# step_gone explains; and the lock, which costs an exec, is read only once the watcher is
# committed, never once a poll before that.
#
# The first reading under the threshold commits the watcher: from that poll on it reads the
# volume no more (the reading it records is the one that committed it) and, step_gone asked
# first, stops the job through runner_stop, which reads the lock once at that poll, no more and
# no less, and answers in four terms:
#
#   0  kubectl sent the job its SIGTERM. The watcher records the step failed (once, however
#      many polls the stop took), stops the step's browser typing and ends the watch.
#   1  the lock names another run, so the job that name reaches is that run's: the watch ends
#      there, recording nothing and stopping no job, as every other guarded path does.
#   2  no read of the lock answered: this poll records nothing and stops no job, and the next
#      one reads again, since the volume is still filling and the job is still this run's to
#      stop once a read answers.
#   3  the lock named this run and kubectl itself failed. The step failed on the volume all the
#      same, so the watcher records that once, says the TERM did not leave this pod, and tries
#      the stop again at its next poll, with that poll's own single read of the lock.
#
# One TERM trap holds for the whole function: it sets stopped and ends the nap the watcher is in,
# and the watcher leaves at the next check -- the top of every poll, right after the nap starts and
# again after it ends, and right before it acts, after the volume read. So a TERM from
# pg_disk_watch_stop never cuts an act in half (the failure recorded, the job stopped, the typing
# stopped); a TERM that lands between an act that failed and the next nap leaves the watcher without
# acting again; a TERM during the volume read leaves it without acting at all; and the step leaves
# no sleep of its own behind.
pg_disk_watch() {
  local name=$1 dir=$2 job=$3 file=$4 pid=$5 start=$6 nap="" guard stopped=0 committed=0 recorded=0
  trap 'stopped=1; [ -z "$nap" ] || kill -- "$nap" 2>/dev/null' TERM
  while :; do
    ((stopped == 0)) || return 0
    sleep "$PG_DISK_POLL_SECONDS" &
    nap=$!
    # A TERM between the fork and that assignment found no nap to end, so it is ended here.
    ((stopped == 0)) || { kill -- "$nap" 2>/dev/null; return 0; }
    wait "$nap" || true
    nap=""
    ((stopped == 0)) || return 0
    if step_gone "$pid" "$start"; then
      note "step $name: the step that started this disk watcher is gone; it stops, recording nothing and stopping no job"
      return 0
    fi
    if ((committed == 0)); then
      pg_disk_sample "$file" || continue
      pg_disk_low || continue
      committed=1
    fi
    # The volume read is a foreground exec, so a TERM that came during it runs its trap only once
    # the read is over: the step it watched has ended, so no failure is recorded and no job is
    # stopped (the reading itself stays in the step's .pg-disk.jsonl, as every reading does).
    ((stopped == 0)) || return 0
    guard=0
    runner_stop "$job" || guard=$?
    # The lock named this run, so the step failed on the volume whether or not kubectl took the
    # TERM: that is recorded once, however many polls the stop takes.
    if ((guard == 0 || guard == 3)) && ((recorded == 0)); then
      record_failure "$dir" pg_disk postgres "$(pg_disk_detail); the step's loadgen run was stopped before Postgres filled the volume"
      recorded=1
    fi
    case $guard in
    0)
      typing_stop "$name" "$dir" || note "step $name: stopping browser typing after the disk watcher fired failed"
      return 0
      ;;
    1)
      note "step $name: the disk watcher stops, recording nothing and stopping no job"
      return 0
      ;;
    2)
      note "step $name: the disk watcher records nothing and stops no job at this poll; it reads the lock again at the next one"
      continue
      ;;
    *)
      note "step $name: kubectl could not send the runner job $job its SIGTERM; the disk watcher tries again at its next poll"
      continue
      ;;
    esac
  done
}

# pg_disk_watch_stop: the step's disk watcher ended and reaped, with the nap it is in; nothing
# when none runs, so every path out of a step may call it. A watcher that is acting takes the
# TERM as a flag and leaves at the end of that act. This checks after short naps first, then
# after whole-second naps, up to PG_DISK_STOP_SECONDS -- longer than the longest act. At the
# bound it kills the watcher and the children of its act so no path out of a step hangs. The
# line it writes names the step, since a watcher killed there left its work in the copy half done.
pg_disk_watch_stop() {
  local pid=$PG_DISK_WATCHER name=$PG_DISK_WATCH_STEP deadline kids=() NOW fine_naps=0
  [ -n "$pid" ] || return 0
  PG_DISK_WATCHER="" PG_DISK_WATCH_STEP=""
  kill -- "$pid" 2>/dev/null || true
  timer_now "stop $name term"
  deadline=$((NOW + PG_DISK_STOP_SECONDS))
  while kill -0 -- "$pid" 2>/dev/null; do
    timer_now "stop $name poll deadline=$deadline"
    if ((NOW >= deadline)); then
      read -ra kids <"/proc/$pid/task/$pid/children" 2>/dev/null || true
      kill -KILL -- "$pid" "${kids[@]}" 2>/dev/null || true
      note "step $name: the disk watcher did not end within $PG_DISK_STOP_SECONDS s of its SIGTERM, so it was killed"
      break
    fi
    if ((fine_naps < PG_DISK_STOP_FINE_POLLS)); then
      sleep "$PG_DISK_STOP_FINE_SECONDS"
      fine_naps=$((fine_naps + 1))
    else
      sleep 1
    fi
  done
  wait "$pid" 2>/dev/null || true
}

# nats_box ARGS: the nats CLI in the run's nats-box pod: NATS_BOX_POD when reset_copy has looked it
# up, else the one running now.
nats_box() {
  local pod=${NATS_BOX_POD:-}
  if [ -z "$pod" ]; then
    pod=$(find_pod nats-box) || die "kubectl could not list the nats-box pod"
    [ -n "$pod" ] || die "no running nats-box pod in $NS"
  fi
  # The server named explicitly, so no nats-box context decides which NATS this purges. A listing
  # or an info only reads, so kube_read retries it; a removal is never retried.
  case "${1:-} ${2:-}" in
    "stream info" | "stream ls" | "kv ls") kube_read exec "$pod" -c nats-box -- nats --server "nats://nats.$NS.svc:4222" "$@" ;;
    *) kube exec "$pod" -c nats-box -- nats --server "nats://nats.$NS.svc:4222" "$@" ;;
  esac
}

# scale_to DEPLOYMENT N [SECONDS]: scale it; with 0, wait until none of its pods is left, else
# until its rollout is done (at most SECONDS, default 900). Deployment names repeat across runs,
# so a copy the lock no longer gives this run, or that the guard could not read the lock for
# (copy_is_ours), is not scaled at all: no command may start or stop another run's Dispatch or
# listener under it.
scale_to() {
  local d=$1 n=$2 seconds=${3:-900} deadline pods
  copy_is_ours "deployment $d" ||
    die "refusing to scale deployment $d to $n in $NS: the lock does not give this run that deployment (above), and scaling it would start or stop another run's copy under it"
  kube scale deployment "$d" --replicas "$n" >/dev/null || die "kubectl could not scale deployment $d to $n"
  if ((n == 0)); then
    deadline=$((EPOCHSECONDS + 180))
    while :; do
      pods=$(kube get pods -l "$RUN_LABEL=$RUN,$ROLE_LABEL=$d" -o name) || pods="(kubectl get failed)"
      [ -n "$pods" ] || break
      ((EPOCHSECONDS < deadline)) || die "deployment $d still has pods 180 s after it was scaled to 0: $pods"
      sleep 2
    done
  else
    kube_for $((seconds + 60)) rollout status "deployment/$d" --timeout="${seconds}s" >/dev/null ||
      die "deployment $d was not ready within $seconds s (kubectl -n $NS describe deployment $d says why)"
  fi
}

# wait_dispatch_healthy [SECONDS]: until Dispatch's /healthz reports ok and nats (at most SECONDS,
# default 180); its answer goes into HEALTHZ.
wait_dispatch_healthy() {
  local seconds=${1:-180} pod body=""
  local deadline=$((EPOCHSECONDS + seconds))
  while :; do
    pod=$(find_pod dispatch || true)
    if [ -n "$pod" ] && body=$(kube exec "$pod" -c envoy-dispatch -- curl -fsS --max-time 5 http://127.0.0.1:8766/healthz 2>/dev/null) &&
      jq -e '.ok and .nats' <<<"$body" >/dev/null 2>&1; then
      HEALTHZ=$body
      return 0
    fi
    ((EPOCHSECONDS < deadline)) || die "Dispatch's /healthz did not report ok and nats within $seconds s (last answer: ${body:-none}); kubectl -n $NS logs deployment/dispatch -c envoy-dispatch says why"
    sleep 3
  done
}

# check_stream_replicas: ENVOY_NOTIFICATIONS must run on 3 replicas, else no step starts.
check_stream_replicas() {
  local info n
  info=$(nats_box stream info ENVOY_NOTIFICATIONS --json) || die "nats stream info ENVOY_NOTIFICATIONS failed through nats-box"
  n=$(jq -r '.config.num_replicas // "none"' <<<"$info")
  [ "$n" = 3 ] || die "stream ENVOY_NOTIFICATIONS has config.num_replicas $n, not 3, so the step refuses to start (the listener starts first, with ENVOY_NATS_REPLICAS=3, to create it on three)"
}

# each_kv_bucket CMD...: CMD BUCKET for each KV bucket, in nats kv ls's order; a name that is not a
# bucket name stops it there.
each_kv_bucket() {
  local names b
  names=$(nats_box kv ls --names) || die "nats kv ls failed through nats-box"
  while read -r b; do
    [ -n "$b" ] || continue
    [[ $b =~ ^[A-Za-z0-9_-]+$ ]] || die "nats kv ls named '$b', which is not a bucket name"
    "$@" "$b"
  done <<<"$names"
}

# kv_replicas: each KV bucket's replicas, as a JSON object, for the reset's record.
kv_replicas() {
  local obj='{}'
  each_kv_bucket kv_replicas_add
  printf '%s\n' "$obj"
}

# kv_replicas_add BUCKET: BUCKET's replicas into kv_replicas' obj.
kv_replicas_add() {
  local n
  n=$(nats_box stream info "KV_$1" --json | jq -r '.config.num_replicas // "none"') || n=error
  obj=$(jq -c --arg b "$1" --arg n "$n" '. + {($b): ($n | tonumber? // .)}' <<<"$obj")
}

nats_purge() {
  local streams
  streams=$(nats_box stream ls --names) || die "nats stream ls failed through nats-box"
  if grep -qx ENVOY_NOTIFICATIONS <<<"$streams"; then
    nats_box stream rm ENVOY_NOTIFICATIONS -f >/dev/null || die "nats stream rm ENVOY_NOTIFICATIONS failed"
  fi
  each_kv_bucket kv_delete
}

kv_delete() { nats_box kv del "$1" -f >/dev/null || die "nats kv del $1 failed"; }

# start_copy: the listener first, so it creates ENVOY_NOTIFICATIONS on three replicas, then
# Dispatch, until /healthz reports ok and nats; then the replica check.
start_copy() {
  scale_to listener 1
  scale_to dispatch 1
  wait_dispatch_healthy
  check_stream_replicas
}

# stop_copy: Dispatch and the listener scaled to 0, each until none of its pods is left.
stop_copy() {
  scale_to dispatch 0
  scale_to listener 0
}

# loadgen_mints BIN: die, naming BIN, when its oidc-mint -h lists no -sub <subject>=<file>. up runs
# it before the lock on the loadgen it will run: once the lock is taken up mints the copy's token
# issuer with that loadgen (mint_identity), and one from before oidc-mint would stop up there, with
# the lock taken and the namespace's objects to remove.
loadgen_mints() {
  local help
  help=$("$1" oidc-mint -h 2>&1 || true)
  [[ $help == *"-sub <subject>=<file>"* ]] ||
    die "up: the loadgen up would run ($1) answers no 'oidc-mint -sub <subject>=<file>', which mints the copy's token issuer once the lock is taken; give a loadgen built from a tree that has loadgen oidc-mint"
}

# mint_identity: the copy's own token issuer and Dispatch's token of it (Dispatch's identity at the
# copy's listener, above), from loadgen oidc-mint, into state.json: the key's public half, which
# oidc-mint prints, under oidc_key, and Dispatch's token, which it writes to the file of mode 600
# its -sub names (<subject>=<file>), under secrets.account_token. jq reads the token from that file
# (--rawfile), never as an argument, and the file is removed once read.
mint_identity() {
  local token key
  token=$(umask 077 && mktemp "$RUN_DIR/tmp/account-token.XXXXXX") || die "up: making a file for Dispatch's minted token failed"
  if ! key=$(loadgen_local oidc-mint -issuer "$(state .oidc_issuer)" -audience "$ACCOUNT_TOKEN_AUDIENCE" \
    -lifetime "$ACCOUNT_TOKEN_LIFETIME" -sub "system:serviceaccount:$NS:default=$token") ||
    ! jq -e '[.kid, .x, .y] | all(type == "string")' <<<"$key" >/dev/null 2>&1; then
    rm -f -- "$token"
    die "up: loadgen oidc-mint failed, so the copy has no token issuer for its listener"
  fi
  # shellcheck disable=SC2016 # $key and $t are jq's variables
  state_set '.oidc_key = ($key | {kid, x, y}) | .secrets.account_token = $t' --argjson key "$key" --rawfile t "$token"
  rm -f -- "$token"
  valid b64url256 "$(state '.oidc_key.kid // empty')" && valid b64url256 "$(state '.oidc_key.x // empty')" &&
    valid b64url256 "$(state '.oidc_key.y // empty')" && valid jwt "$(state '.secrets.account_token // empty')" ||
    die "up: loadgen oidc-mint answered no P-256 key id, point and token of the shapes the copy's issuer serves"
  note "minted the copy's token issuer $(state .oidc_issuer) (key $(state .oidc_key.kid)) and Dispatch's token of it for system:serviceaccount:$NS:default, audience $ACCOUNT_TOKEN_AUDIENCE, living $ACCOUNT_TOKEN_LIFETIME"
}

# IDENTITY_PROBE_SCRIPT: what check_dispatch_identity runs in Dispatch's container, under its sh: a
# send marked with the role -identity-probe, which no claim can name (internal/roles Valid), and
# naming no target, on the token ENVOY_ACCOUNT_TOKEN_FILE names, to the listener ENVOY_URL names.
# It prints the answer's body and then, on a line of its own, its status. The bearer reaches curl
# on its standard input from printf, a shell builtin, so the token is on no command line.
# shellcheck disable=SC2016 # expanded by the pod's sh
IDENTITY_PROBE_SCRIPT='printf "Authorization: Bearer %s\n" "$(cat "$ENVOY_ACCOUNT_TOKEN_FILE")" |
  curl -sS --max-time 10 -H @- -H "Content-Type: application/json" \
    --data "{\"message\":\"identity probe\",\"role\":\"-identity-probe\"}" \
    -w "\n%{http_code}" "$ENVOY_URL/v1/messages/send"'

# check_dispatch_identity: the listener admits Dispatch's token, and takes a send's role mark from
# it, which the replay's role-routed issues need. Dispatch's pod sends IDENTITY_PROBE_SCRIPT's send,
# and every answer it can get is a refusal, so nothing is written. A token the listener did not
# verify is a 401 before anything is read. A listener that takes role marks (cmd/listener
# refuseRoleMark, main's #4387 on) then refuses another principal's mark 403 and, only once it has
# taken the mark from Dispatch's principal, the role's name 400, naming the field role. A build
# from before role marks reads no mark: it refuses the missing target 400, naming target_session,
# which says it admitted the token and neither takes nor refuses the mark. A 503 is a listener
# still starting (its readiness probe passes on /healthz's "starting", before /v1 serves) or one
# that cannot read its issuer, so the send is made again every 3 s for IDENTITY_CHECK_SECONDS
# before it counts. A listener whose Deployment names no ENVOY_DISPATCH_PRINCIPAL takes a send's
# source dispatch from no one, so it refuses every send Dispatch makes, and Dispatch sends no direct
# message through its send route (a message to a session that no store of the listener knows still
# goes, since Dispatch publishes it on the session's subject itself, queueForUnknownSession): up
# stops there, naming the setting and why, and makes no send.
IDENTITY_CHECK_SECONDS=120
check_dispatch_identity() {
  local principal pod answer status body ran deadline=$(($(now) + IDENTITY_CHECK_SECONDS))
  principal=$(kube get deployment listener -o 'jsonpath={.spec.template.spec.containers[0].env[?(@.name=="ENVOY_DISPATCH_PRINCIPAL")].value}') ||
    die "reading the listener's ENVOY_DISPATCH_PRINCIPAL (kubectl get deployment listener) failed"
  [ -n "$principal" ] ||
    die "the listener names no ENVOY_DISPATCH_PRINCIPAL (kubectl -n $NS get deployment listener), so it takes a send's source dispatch from no one: it refuses every send Dispatch makes, and Dispatch sends no direct message through its send route (a message to a session no store of the listener knows still goes, as Dispatch publishes it itself). manifests/listener.yaml sets it to Dispatch's principal"
  pod=$(find_pod dispatch) && [ -n "$pod" ] || die "found no running Dispatch pod to check Dispatch's identity at the listener from"
  # A send that did not run (an API server error, kubectl's own time-out, curl's exit 7 or 28)
  # wrote nothing, so it is made again every 3 s until the deadline, as a 503 is.
  while :; do
    ran=1
    answer=$(kube exec "$pod" -c envoy-dispatch -- sh -c "$IDENTITY_PROBE_SCRIPT") || ran=0
    status=${answer##*$'\n'} body=${answer%$'\n'*}
    if ((ran == 0)); then
      (($(now) < deadline)) ||
        die "the check of Dispatch's identity at the listener did not run in $pod within $IDENTITY_CHECK_SECONDS s (kubectl's or curl's words above)"
      note "the check of Dispatch's identity at the listener did not run in $pod (kubectl's or curl's words above); trying again in 3 s"
    elif [ "$status" != 503 ] || (($(now) >= deadline)); then
      break
    fi
    sleep 3
  done
  if [ "$status" = 400 ] && jq -e '.expected == ["role"] and (.error | contains("-identity-probe"))' <<<"$body" >/dev/null 2>&1; then
    note "the listener takes a send's role mark from Dispatch's token: $principal, issued by $(state .oidc_issuer)"
  elif [ "$status" = 400 ] && jq -e '.expected == ["target_session"]' <<<"$body" >/dev/null 2>&1; then
    note "the listener admits Dispatch's token ($principal, issued by $(state .oidc_issuer)); its build reads no send's role mark, so the replay's role-routed sends reach their targets unmarked"
  else
    die "the listener does not take a send's role mark from Dispatch's token: a send marked with the role -identity-probe, which no claim can name, on the token Dispatch's ENVOY_ACCOUNT_TOKEN_FILE holds was answered $status $body. A 400 naming the role means the mark was taken from $principal, and one naming target_session a listener that admitted the token and reads no mark; a 401 is a token the listener did not verify against $(state .oidc_issuer), a 403 another principal, and a 503 for all of $IDENTITY_CHECK_SECONDS s a listener still starting or one that cannot read its issuer. The replay's role-routed issues need it; kubectl -n $NS logs deployment/listener says why"
  fi
}

elapsed_since() { awk -v a="$1" -v b="$EPOCHREALTIME" 'BEGIN { printf "%.1f", b - a }'; }

# reset_copy RECORD [TEMPLATE]: the reset before every step from TEMPLATE (default
# dispatch_seed), its times and replicas into RECORD. From the replay's template, the new
# database's loadgen replay-checksum is read before Dispatch starts, into RECORD's checksum.
reset_copy() {
  local record=$1 template=${2:-dispatch_seed} started t0 kv checksum=null
  started=$(utc_now) t0=$EPOCHREALTIME
  if ! db_exists "$template"; then
    [ "$template" = "$REPLAY_TEMPLATE" ] && die "the copy's Postgres has no template database $template; cluster.sh replay-prepare first"
    die "the copy's Postgres has no template database $template; cluster.sh seed first"
  fi
  stop_copy
  psql_write postgres 'drop database if exists dispatch with (force)' >/dev/null || die "drop database dispatch failed"
  psql_write postgres "create database dispatch template $template" >/dev/null || die "create database dispatch from $template failed"
  if [ "$template" = "$REPLAY_TEMPLATE" ]; then
    checksum=$(replay_checksum dispatch) || die "loadgen replay-checksum of database dispatch failed"
  fi
  # The nats-box pod, looked up once for the reset's NATS calls; a failed lookup leaves each call to
  # look it up and say why.
  NATS_BOX_POD=$(find_pod nats-box 2>/dev/null || true)
  nats_purge
  start_copy
  kv=$(kv_replicas)
  NATS_BOX_POD=""
  jq -n --arg started "$started" --arg ended "$(utc_now)" --argjson seconds "$(elapsed_since "$t0")" --argjson kv "$kv" \
    --arg template "$template" --argjson checksum "$checksum" \
    '{started: $started, ended: $ended, seconds: $seconds, template: $template,
      stream: {name: "ENVOY_NOTIFICATIONS", num_replicas: 3}, kv_buckets: $kv}
      + (if $checksum == null then {} else {checksum: $checksum} end)' >"$record"
  note "reset done in $(jq -r .seconds "$record") s: database dispatch from $template, NATS purged, listener and Dispatch ready, ENVOY_NOTIFICATIONS on 3 replicas"
}

# ---- the runner -----------------------------------------------------------------------------------

# runner_exec [-t SECONDS] [-i] ARGS: ARGS in the runner pod's runner container, for a call that
# writes, kills or removes something there (a job started or stopped, a step's files removed,
# the replay's bundle streamed in), guarded by the lock (copy_exec).
runner_exec() { copy_exec runner runner "the runner pod" "$@"; }

# runner_put FILE DEST: FILE copied into the runner as DEST. A kubectl cp is no exec, so this is
# the one copy into the runner and it reads the lock itself: a command never overwrites the files
# of the run the runner pod belongs to now.
runner_put() {
  copy_is_ours "the runner pod" || die "refusing to copy $1 into the runner: the lock does not give this run that pod (above)"
  kube cp "$1" "runner:$2" -c runner >/dev/null || die "kubectl cp of $1 into the runner failed"
}

# runner_has FILE DEST TEST: the runner's DEST passes `test TEST DEST` and has FILE's sha256. /work
# lasts as long as the runner pod, so a file that an earlier command put there need not be copied
# again.
runner_has() {
  local got
  # shellcheck disable=SC2016 # expanded by the runner's sh
  got=$(kube_read exec runner -c runner -- sh -c 'test "$1" "$2" && sha256sum "$2"' sh "$3" "$2" 2>/dev/null) || return 1
  [ "${got%% *}" = "$(sha256_of "$1")" ]
}

# put_executable FILE DEST: FILE into the runner as DEST, executable, unless the runner holds it
# (runner_has: only when its sha256 differs there).
put_executable() {
  if runner_has "$1" "$2" -x; then return 0; fi
  runner_put "$1" "$2"
  runner_exec chmod 755 "$2" || die "chmod of $2 in the runner failed"
}

# put_loadgen: the run's loadgen into the runner as /work/loadgen (put_executable).
put_loadgen() { put_executable "$LOADGEN" /work/loadgen; }

# runner_start [-c DIR] NAME CMD...: CMD detached in the runner pod, its output in
# /work/logs/NAME.log, its pid in NAME.pid and its exit status in NAME.rc. It goes through
# runner_exec, so no job of this run is started in a runner pod the lock gives another run. With
# -c, the copy's three credentials go to the runner on the exec's standard input and are written
# into DIR, the JOB_SECRETS endpoints gave CMD's -…-file flags, before CMD starts
# (RUNNER_CREDENTIALS); the shell that waits on CMD removes DIR once CMD has ended, whatever ended
# it (a SIGTERM or SIGKILL runner_stop sends goes to CMD alone), and on a HUP or TERM of its own
# (RUNNER_SECRETS_CLEANUP; it ignores INT, as a background job), so no credential outlives the
# job that read it. A job started without -c is given none.
runner_start() {
  local input="" stdin=() creds="" on_exit="" dir="" name
  if [ "$1" = -c ]; then
    dir=$2
    shift 2
    [[ $dir =~ ^/work/secrets/[A-Za-z0-9._-]+$ ]] || die "runner_start -c: '$dir' is no directory endpoints gave"
    input=$(credentials) || die "reading the copy's credentials from $STATE failed"
    # The sh's own signal trap of RUNNER_CREDENTIALS is reset before the job starts, so the sh that
    # returns once the job is started leaves its directory to the job's own shell.
    stdin=(-i) creds="$RUNNER_CREDENTIALS; trap - HUP INT TERM; " on_exit=$RUNNER_SECRETS_CLEANUP
  fi
  name=$1
  shift
  # shellcheck disable=SC2016 # expanded by the runner's sh
  runner_exec "${stdin[@]}" sh -c 'name=$1; shift; secrets='"'$dir'"'; mkdir -p /work/logs; rm -f "/work/logs/$name.rc"; '"$creds"'
    ( '"$on_exit"'cd /work || exit 1; "$@" >"/work/logs/$name.log" 2>&1 & child=$!; echo "$child" >"/work/logs/$name.pid"; wait "$child"; echo "$?" >"/work/logs/$name.rc" ) </dev/null >/dev/null 2>&1 &' \
    sh "$name" "$@" <<<"$input" || die "$name was not started in the runner pod of $NS"
}

# runner_stop NAME [SIGNAL]: the runner job NAME sent SIGNAL (default TERM) in the runner pod,
# by the pid it recorded, so a job that ends on it (loadgen drains, browsertype writes its
# summary) does. The runner pod carries the same name in every run, so the lock is what says
# whose that job is: this reads it once (copy_is_ours) and answers in four terms, which is the
# whole of what a caller may learn here:
#
#   0  the lock named this run and kubectl sent the signal. A job that had ended already is no
#      failure: whatever the kill does, the runner's sh exits 0.
#   1  the lock names another run, so nothing was sent.
#   2  no read of the lock answered, so nothing was sent.
#   3  the lock named this run and kubectl itself failed, so nothing reached the job.
#
# That one read is the whole guard, and the kill is the same command's next kubectl call: a
# second read of its own could fail where the first answered and leave the job running.
# typing_stop reads any non-zero as "stopped nothing" and writes no record of a job it never
# stopped. The two callers that come back -- the disk watcher and the wait at its deadline --
# tell the three apart: a lock that gave the job away ends them, a lock no read answered has
# them read again at the next poll, and a kubectl that failed has them try the stop again,
# which the wait bounds (RUNNER_STOP_GRACE_SECONDS) and pg_disk_watch_stop ends.
runner_stop() {
  local guard=0
  copy_is_ours "the runner job $1 in the runner pod" || guard=$?
  ((guard == 0)) || return "$guard"
  # The signal is this shell's, everything else the runner's sh expands.
  kube_for 300 exec runner -c runner -- \
    sh -c "pid=\$(cat \"/work/logs/\$1.pid\" 2>/dev/null); kill -${2:-TERM} \"\$pid\" 2>/dev/null; exit 0" sh "$1" >/dev/null ||
    return 3
}

# runner_wait NAME SECONDS [LOG_DIR [PID START]]: NAME's exit status once it has one; past SECONDS
# it stops NAME and prints "timeout". Its log is copied to LOG_DIR (default the run's logs/).
#
# PID and START are the step shell's pid and its start time (proc_start), which run_in_runner
# passes and every other caller (seed, seed-refs, seed-finish and typing_stop) leaves out;
# without them the wait is what it was. A step's wait runs in a command substitution, a subshell
# of its own that a SIGKILL of the step shell (an OOM, an interrupted worker turn) does not
# reach, so an abandoned one polled on and at its deadline TERMed the pid /work/logs/NAME.pid
# holds in whatever pod is named runner. With PID and START each poll ends the wait, printing no
# exit status and stopping nothing, once step_gone says that shell is gone, which step_gone
# explains. It ends non-zero then, so the step shell that reads its output (rc=$(runner_wait
# ...)) ends there under errexit instead of taking the empty output for the job's exit status: a
# step whose shell was killed has no reader left.
#
# Every poll reads NAME's .rc, so a recorded exit status ends the wait whatever else is going
# on. The stop at the deadline is this run's only while the lock says so, so the wait stops the
# job through runner_stop: the lock read once at that poll, the signal sent on that one answer,
# and that answer back in the lock's own terms. A lock that names another run (1) ends the wait
# non-zero, stopping nothing, whether or not the caller passed a pid: a step whose run the lock
# no longer names has nothing left to measure. A lock no read answered (2) ends nothing: the
# wait says so, stops no job at that poll and tries the stop again at the next one, where a read
# that answers decides it, for as long as that takes -- an API server no read of the lock
# reaches blocks every run of this harness anyway.
#
# A TERM that left this pod (0) does not end the wait either: it keeps polling NAME's .rc and prints
# timeout only once the job has recorded an exit status, so a step never goes on to its after-work
# with its own load still running. RUNNER_STOP_GRACE_SECONDS bounds each step of that stop -- the
# TERM, the SIGKILL and the exit status after it -- and with them the whole wait past the deadline;
# only a lock no read answered (2 above) has it try again without a bound. A job that has recorded
# nothing a grace after the TERM is sent one SIGKILL (the lock read once more first, the same way),
# which the runner's sh wrapper answers with the job's .rc, and the wait goes on polling for it. A
# kubectl that cannot reach the runner pod at all (3: an exec into a pod that has gone answers
# "cannot exec into a container in a completed pod") is tried again at every poll. Each stop gets
# one grace from when it fell due: the wait ends non-zero once a grace has passed since the deadline
# with no TERM delivered, since the SIGKILL fell due (a grace after the TERM) with no SIGKILL
# delivered, or since the SIGKILL with no exit status read. Each of those ends names the runner pod
# and gives no exit status, so the step shell reading this output ends there under errexit: its EXIT
# trap stops the disk watcher and the browser typing, the step command exits, and with no command of
# the run alive the heartbeat stops renewing the lock at its next pass -- rather than a step polling
# on for an exit status nothing is left to record.
runner_wait() {
  local name=$1 deadline log_dir=${3:-$RUN_DIR/logs} pid=${4:-} start=${5:-} rc guard NOW
  timer_now "wait $name start"
  deadline=$((NOW + $2))
  # signal is the stop that falls due next (TERM, then KILL, then none once both left this pod),
  # and due is when it falls due: the deadline for the TERM, a grace after the TERM left for the
  # KILL. Each signal gets one grace from due before the wait gives up on it. Once both have left
  # this pod, due is the end itself: a grace after the KILL, when the wait gives up on the exit
  # status.
  local signal=TERM due=$deadline sent=0
  while :; do
    if [ -n "$pid" ] && step_gone "$pid" "$start"; then
      note "job $name: the step that started this wait is gone; the wait ends, stopping no job"
      return 1
    fi
    if rc=$(kube_read exec runner -c runner -- cat "/work/logs/$name.rc" 2>/dev/null) && [[ $rc =~ ^[0-9]+$ ]]; then
      ((sent == 0)) || rc=timeout
      break
    fi
    timer_now "wait $name poll signal=${signal:-none} due=$due"
    if [ -n "$signal" ] && ((NOW >= due)); then
      guard=0
      runner_stop "$name" "$signal" || guard=$?
      case $guard in
      0)
        if [ "$signal" = TERM ]; then
          note "job $name: the wait is past its deadline, so the runner job was sent its SIGTERM; it keeps polling for the job's exit status"
          signal=KILL
        else
          note "job $name: no exit status within $RUNNER_STOP_GRACE_SECONDS s of the SIGTERM at its deadline, so the wait sent SIGKILL; it keeps polling for the job's exit status"
          signal=""
        fi
        sent=1
        timer_now "wait $name sent"
        due=$((NOW + RUNNER_STOP_GRACE_SECONDS))
        ;;
      1)
        note "job $name: the wait ends, sending no SIG$signal and giving no exit status"
        return 1
        ;;
      2) note "job $name: no read of the lock answered, so the wait sends no SIG$signal at this poll; it reads the lock again at the next one" ;;
      *)
        timer_now "wait $name unsent due=$due"
        ((NOW - due < RUNNER_STOP_GRACE_SECONDS)) || {
          note "job $name: no SIG$signal reached the runner job within $RUNNER_STOP_GRACE_SECONDS s of when it fell due, because kubectl could not exec into the runner pod; the wait ends and gives no exit status"
          return 1
        }
        note "job $name: kubectl could not send the runner job its SIG$signal; the wait tries again at its next poll"
        ;;
      esac
    elif [ -z "$signal" ] && ((NOW >= due)); then
      note "job $name: no exit status was read from the runner pod within $RUNNER_STOP_GRACE_SECONDS s of the SIGKILL; the wait ends and gives no exit status"
      return 1
    fi
    sleep 15
  done
  kube_read exec runner -c runner -- cat "/work/logs/$name.log" >"$log_dir/$name.log" 2>/dev/null || true
  printf '%s\n' "$rc"
}

# commit_source FLAG COMMIT PATH WHY: refuse a --FLAG commit that this checkout's git store (which
# `jj git fetch` fills) does not hold, or whose tree has no PATH (a file or a directory), naming
# it; WHY says what a tree without PATH lacks.
commit_source() {
  command -v git >/dev/null || die "up: --$1 needs git on PATH"
  git -C "$REPO_DIR" cat-file -e "$2^{commit}" 2>/dev/null ||
    die "up: --$1 $2 is not a commit in this checkout's git store ($REPO_DIR); fetch it (jj git fetch) or name another"
  git -C "$REPO_DIR" cat-file -e "$2:$3" 2>/dev/null ||
    die "up: --$1 $2 has no $3, $4; name a commit that has it"
}

# tree_has COMMIT PATH: COMMIT's tree in this checkout's git store holds PATH.
tree_has() { git -C "$REPO_DIR" cat-file -e "$1:$2" 2>/dev/null; }

# prebuilt_valid VAR CMD: die, naming VAR and CMD, when VAR is set and names no executable regular
# file (Prebuilt binaries, above); nothing when it is unset.
prebuilt_valid() {
  local path=${!1:-}
  [ -z "$path" ] || { [ -f "$path" ] && [ -x "$path" ]; } ||
    die "$2: $1='$path' names no executable file; build the binary first, or unset $1 to build it here"
}

# build_at_commit COMMIT PACKAGE OUT [SOURCE]: a static binary of COMMIT's Go package PACKAGE (a
# path under packages/envoy, as ./cmd/dispatch) at OUT (an absolute path): `git archive` of this
# checkout's git store unpacked in a scratch directory beside OUT, with SOURCE's stored-order
# command added to that scratch copy when SOURCE is given (stored_order_overlay), built there
# outside any workspace, then the scratch directory removed. It builds the stored-order checker
# and browser typing's browsertype. The overlay's and go's errors go to standard error.
build_at_commit() {
  local commit=$1 pkg=$2 out=$3 source=${4:-} src rc=0
  src=$(mktemp -d "${out%/*}/.build-src.XXXXXX") || return 1
  { git -C "$REPO_DIR" archive "$commit" packages/envoy | tar -C "$src" -xf - &&
    { [ -z "$source" ] || stored_order_overlay "$src" "$commit" "$source"; } &&
    (cd -- "$src/packages/envoy" && CGO_ENABLED=0 GOWORK=off go build -buildvcs=false -o "$out" "$pkg"); } || rc=$?
  rm -rf -- "$src"
  return "$rc"
}

# stored_order_entry SOURCE: the stored-order entry of SOURCE's subcommand table
# (STORED_ORDER_REGISTRY), from its line that starts `<tab>{"stored-order", func(` through the
# first `<tab>}},` line after it. Fails when the table holds no such entry, or more than one.
stored_order_entry() {
  local table
  table=$(git -C "$REPO_DIR" cat-file -p "$1:$STORED_ORDER_REGISTRY" 2>/dev/null) || return 1
  awk '/^\t\{"stored-order", func\(/ { n++; on = 1 } on { print } on && $0 == "\t}}," { on = 0; closed++ }
    END { exit !(n == 1 && closed == 1) }' <<<"$table"
}

# stored_order_register FILE ENTRY COMMIT: ENTRY (stored_order_entry's) inserted into FILE, the
# scratch copy of dispatch commit COMMIT's STORED_ORDER_REGISTRY, on the line after the table's
# opener STORED_ORDER_ANCHOR, in place. Refuses, saying why on standard error, a FILE that is
# missing, that holds the opener on other than exactly one line, or that registers stored-order
# already, and checks that the result registers it on exactly one line.
stored_order_register() {
  local file=$1 entry=$2 commit=$3 n opener=$'^\t{"stored-order", func('
  if [ ! -f "$file" ]; then
    printf 'the overlay: dispatch commit %s has no %s, the subcommand table that registers stored-order\n' "$commit" "$STORED_ORDER_REGISTRY" >&2
    return 1
  fi
  n=$(grep -cxF -- "$STORED_ORDER_ANCHOR" "$file") || true
  if ((n != 1)); then
    printf "the overlay: dispatch commit %s's %s holds the registration's anchor \`%s\` on %s lines, not 1, so the overlay cannot register stored-order there\n" \
      "$commit" "$STORED_ORDER_REGISTRY" "$STORED_ORDER_ANCHOR" "$n" >&2
    return 1
  fi
  if grep -q -- "$opener" "$file"; then
    printf "the overlay: dispatch commit %s's %s registers stored-order already\n" "$commit" "$STORED_ORDER_REGISTRY" >&2
    return 1
  fi
  ENTRY=$entry awk -v anchor="$STORED_ORDER_ANCHOR" '{ print } $0 == anchor { print ENVIRON["ENTRY"] }' "$file" >"$file.tmp" &&
    mv -- "$file.tmp" "$file" || return 1
  n=$(grep -c -- "$opener" "$file") || true
  if ((n != 1)); then
    printf "the overlay: dispatch commit %s's %s registers stored-order on %s lines after the edit, not 1\n" "$commit" "$STORED_ORDER_REGISTRY" "$n" >&2
    return 1
  fi
}

# stored_order_overlay DIR COMMIT SOURCE: SOURCE's stored-order command added to DIR, the scratch
# copy of dispatch commit COMMIT's archive: STORED_ORDER_FILES copied from SOURCE's tree, and
# SOURCE's stored-order entry registered in DIR's STORED_ORDER_REGISTRY (stored_order_register).
# Refuses, saying why on standard error, a SOURCE without the entry and a registry without the
# anchor.
stored_order_overlay() {
  local dir=$1 commit=$2 source=$3 entry
  if ! entry=$(stored_order_entry "$source"); then
    printf "the overlay: source commit %s's %s holds no single stored-order entry to register\n" "$source" "$STORED_ORDER_REGISTRY" >&2
    return 1
  fi
  if ! git -C "$REPO_DIR" archive "$source" "${STORED_ORDER_FILES[@]}" | tar -C "$dir" -xf -; then
    printf 'the overlay: git archive of %s from source commit %s failed\n' "${STORED_ORDER_FILES[*]}" "$source" >&2
    return 1
  fi
  stored_order_register "$dir/$STORED_ORDER_REGISTRY" "$entry" "$commit"
}

# stored_order_args COMMIT SOURCE CHECKER: refuse, before up creates anything, stored-order
# flags from which up cannot build a checker for dispatch commit COMMIT: COMMIT not in this
# checkout's git store; with CHECKER (--stored-order-checker-commit), a SOURCE too, CHECKER not
# 40 hex, COMMIT itself, or not a commit whose tree has the command; a COMMIT tree with the
# command and a SOURCE; a COMMIT tree without it and no SOURCE, or a SOURCE that is not 40 hex or
# whose tree lacks STORED_ORDER_FILES or a stored-order entry in STORED_ORDER_REGISTRY.
stored_order_args() {
  local commit=$1 source=$2 checker=$3 f
  git -C "$REPO_DIR" cat-file -e "$commit^{commit}" 2>/dev/null ||
    die "up: --dispatch-commit $commit is not a commit in this checkout's git store ($REPO_DIR), and the stored-order checker is built from its tree; fetch it (jj git fetch)"
  if [ -n "$checker" ]; then
    [ -z "$source" ] || die "up: --stored-order-source and --stored-order-checker-commit exclude each other: the source adds INFRA-707's files to the dispatch tree, the checker commit replaces that tree; give one"
    valid commit "$checker" || die "up: --stored-order-checker-commit '$checker' is not a full 40-hex commit sha"
    [ "$checker" != "$commit" ] || die "up: --stored-order-checker-commit $checker is --dispatch-commit itself; drop it: the checker is built from the dispatch commit by default"
    commit_source stored-order-checker-commit "$checker" "$STORED_ORDER_COMMAND" "so its envoy-dispatch has no stored-order command (INFRA-707)"
  elif tree_has "$commit" "$STORED_ORDER_COMMAND"; then
    [ -z "$source" ] || die "up: --stored-order-source $source is refused: --dispatch-commit $commit's tree has the stored-order command ($STORED_ORDER_COMMAND), so the checker is built from that tree alone"
  else
    [ -n "$source" ] || die "up: --dispatch-commit $commit's tree has no stored-order command ($STORED_ORDER_COMMAND); give --stored-order-source <commit>, whose INFRA-707 files (${STORED_ORDER_FILES[*]}) and stored-order registration are added to it, or, naming the renderer mismatch, --stored-order-checker-commit <commit> to build the checker wholly from another commit"
    valid commit "$source" || die "up: --stored-order-source '$source' is not a full 40-hex commit sha"
    for f in "${STORED_ORDER_FILES[@]}" "$STORED_ORDER_REGISTRY"; do
      commit_source stored-order-source "$source" "$f" "so it lacks INFRA-707's stored-order command"
    done
    stored_order_entry "$source" >/dev/null ||
      die "up: --stored-order-source $source's $STORED_ORDER_REGISTRY holds no single stored-order entry (a line starting {\"stored-order\", func( and the }}, that closes it); name a commit that registers the command"
  fi
}

# stored_order_build COMMIT SOURCE CHECKER: the stored-order checker, a static envoy-dispatch, at
# CHECKER_TMP/envoy-dispatch (a scratch directory in CLUSTER_ROOT, since the run directory does
# not exist yet), and its state.json stored_order object in STORED_ORDER_STATE: built from
# dispatch commit COMMIT's tree, with SOURCE's overlay when SOURCE is given, or wholly from
# CHECKER when it is given, after a warning that its renderer may differ from Dispatch's
# (renderer_matches false). stored_order_args checked the flags. Dies, before up creates
# anything, when it does not build, after the overlay's and go's whole output: naming the dispatch
# commit, the source commit (or none), the checker commit when given, and the first error.
stored_order_build() {
  local commit=$1 source=$2 checker=$3 from what err first files='[]' registry="" matches=true
  (umask 077 && mkdir -p -- "$CLUSTER_ROOT") || die "up: cannot create $CLUSTER_ROOT"
  CHECKER_TMP=$(mktemp -d "$CLUSTER_ROOT/.checker.XXXXXX") || die "up: cannot create a scratch directory in $CLUSTER_ROOT"
  err=$CHECKER_TMP/build.err
  if [ -n "$checker" ]; then
    from=$checker matches=false what="checker commit $checker, not dispatch commit $commit"
    note "WARNING: --stored-order-checker-commit $checker: the stored-order checker is built wholly from $checker, not from dispatch commit $commit, so its renderer may differ from Dispatch's and a mismatch it reports may be renderer skew; state.json records renderer_matches false"
  elif [ -n "$source" ]; then
    from=$commit what="dispatch commit $commit with INFRA-707's files of source commit $source (${STORED_ORDER_FILES[*]}, registered in $STORED_ORDER_REGISTRY)"
    files=$(printf '%s\n' "${STORED_ORDER_FILES[@]}" | jq -Rnc '[inputs]')
    registry=$STORED_ORDER_REGISTRY
  else
    from=$commit what="dispatch commit $commit"
  fi
  if [ -n "${LOADTEST_CLUSTER_CHECKER:-}" ]; then
    note "the stored-order checker: the prebuilt $LOADTEST_CLUSTER_CHECKER (LOADTEST_CLUSTER_CHECKER), named as envoy-dispatch (static) of $what; nothing is built here"
    install -m 755 -- "$LOADTEST_CLUSTER_CHECKER" "$CHECKER_TMP/envoy-dispatch" ||
      die "up: copying the prebuilt checker $LOADTEST_CLUSTER_CHECKER (LOADTEST_CLUSTER_CHECKER) failed"
  else
    note "building the stored-order checker, envoy-dispatch (static) of $what"
  fi
  if [ -z "${LOADTEST_CLUSTER_CHECKER:-}" ] && ! build_at_commit "$from" ./cmd/dispatch "$CHECKER_TMP/envoy-dispatch" "$source" 2>"$err"; then
    cat -- "$err" >&2
    first=$(grep -v -m1 -e '^#' -e '^[[:space:]]*$' "$err") || first="go build failed with no error line"
    die "up: the stored-order checker does not build (dispatch commit $commit, source commit ${source:-none}${checker:+, checker commit $checker}): $first"
  fi
  # shellcheck disable=SC2016 # $d, $b, $s, $f, $r, $m and $sha are jq's variables
  STORED_ORDER_STATE=$(jq -nc --arg d "$commit" --arg b "$from" --arg s "$source" --argjson f "$files" --arg r "$registry" \
    --argjson m "$matches" --arg sha "$(sha256_of "$CHECKER_TMP/envoy-dispatch")" --arg p "${LOADTEST_CLUSTER_CHECKER:-}" \
    '{dispatch_commit: $d, built_from: $b, overlay_source: (if $s == "" then null else $s end), overlay_files: $f,
      registration: (if $r == "" then null else $r end), renderer_matches: $m, sha256: $sha}
      + (if $p == "" then {} else {prebuilt: true} end)')
  note "the stored-order checker's sha256 is $(jq -r .sha256 <<<"$STORED_ORDER_STATE"), renderer_matches $matches"
}

# checker_tmp_remove: up's scratch directory for the checker removed (an exit trap's part).
checker_tmp_remove() {
  [ -z "$CHECKER_TMP" ] || rm -rf -- "$CHECKER_TMP"
  CHECKER_TMP=""
}

# ---- the stored-order check -----------------------------------------------------------------------

# The runner's script: DATABASE_URL from its standard input, so the password is on no command line
# and in no file, then stored-order since $2 with the flags after it (a --artifact of each typed
# document, or none for the run over every document), bounded at $1 seconds (timeout's exit
# status 124).
# shellcheck disable=SC2016 # expanded by the runner's sh
STORED_ORDER_SCRIPT='IFS= read -r DATABASE_URL; export DATABASE_URL; seconds=$1; since=$2; shift 2; exec timeout "$seconds" /work/envoy-dispatch stored-order --since "$since" "$@"'

# stored_order_summary TXT CHECKER EXIT SINCE: stored-order.json from the command's output TXT:
# the checker's fields (CHECKER, the JSON object stored_order_checker gives: dispatch_commit,
# built_from, overlay_source, overlay_files, registration, renderer_matches, sha256), its exit
# status (null when it did not run), --since (null when none), and the counts of the last summary
# line (`stored-order: documents=N clean=N mismatched=N refused=N failed=N`, which INFRA-707's
# checker from eb0fe0be on ends with ` unchecked=N`, a document it compared no update and no version
# of), each null when there is no such line or the command timed out (exit 124), never 0; unchecked
# is null too for a line without it.
stored_order_summary() {
  jq -Rn --argjson checker "$2" --argjson exit "${3:-null}" --arg since "$4" '
    ([inputs | capture("^stored-order: documents=(?<documents>[0-9]+) clean=(?<clean>[0-9]+) mismatched=(?<mismatched>[0-9]+) refused=(?<refused>[0-9]+) failed=(?<failed>[0-9]+)( unchecked=(?<unchecked>[0-9]+))?$")] | last) as $s
    | $checker + {exit: $exit, since: (if $since == "" then null else $since end)}
      + (if $s == null or $exit == 124 then {documents: null, clean: null, mismatched: null, refused: null, failed: null, unchecked: null}
        else $s | map_values(if . == null or . == "" then null else tonumber end) end)' <"$1"
}

# stored_order_checker: state.json's stored_order (the run's checker, stored_order_build) as one
# line of JSON, its renderer_matches false when Dispatch now runs another commit than the one the
# checker was built for (a redeploy); empty when state.json records no checker.
stored_order_checker() {
  jq -c '.dispatch_commit as $running | .stored_order // empty
    | .renderer_matches = (.renderer_matches and .dispatch_commit == $running)' "$STATE"
}

# The jq function that names a checker (stored_order_checker's object) in one phrase.
# shellcheck disable=SC2016 # jq's program
STORED_ORDER_LABEL='def checker_label: if .overlay_source != null
    then "dispatch commit \(.built_from[0:12]) + INFRA-707 files of \(.overlay_source[0:12])"
  elif .built_from == .dispatch_commit then "dispatch commit \(.built_from[0:12])"
  else "checker commit \(.built_from[0:12]), not dispatch commit \(.dispatch_commit[0:12])" end
  + ", renderer_matches \(.renderer_matches)";'

# stored_order_flagged TXT: each document that stored-order's output TXT names as mismatched or
# refused, once, in the order TXT first names it: a document line with mismatches above 0 or a
# refused=, or a mismatch line (`version number=N ...`, `class update=N ...`, `pending update=N
# ...`). One line each: the artifact id, then the numbers of its mismatched versions. A document
# that failed to read (`<id> error (...)`) is not named.
stored_order_flagged() {
  local line id rest
  local re_line='^stored-order: ([0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}) (.*)$'
  local re_doc='^base=[0-9]+ .* mismatches=([0-9]+)( refused=.*)?$'
  local re_version='^version number=([0-9]+) ' re_update='^(class|pending) update=[0-9]+ '
  local order=()
  local -A versions=()
  while IFS= read -r line; do
    [[ $line =~ $re_line ]] || continue
    id=${BASH_REMATCH[1]} rest=${BASH_REMATCH[2]}
    if [[ $rest =~ $re_doc ]]; then
      [[ ${BASH_REMATCH[1]} != 0 || -n ${BASH_REMATCH[2]} ]] || continue
    elif [[ $rest =~ $re_version ]]; then
      versions[$id]+=" ${BASH_REMATCH[1]}"
    elif ! [[ $rest =~ $re_update ]]; then
      continue
    fi
    [ -n "${versions[$id]+x}" ] || order+=("$id")
    versions[$id]+=""
  done <"$1"
  for id in "${order[@]}"; do printf '%s%s\n' "$id" "${versions[$id]}"; done
}

# csv_rows FILE: the records of the CSV file FILE less its header line. A quoted field keeps its
# line breaks inside the record, and a quote inside one is two quotes, so a record ends at the
# line where the count of quotes so far is even.
csv_rows() { awk '{ q += gsub(/"/, "") } q % 2 == 0 { n++ } END { print (n > 0 ? n - 1 : 0) }' "$1"; }

# stored_order_psql SECONDS OUT DB SQL...: psql in the Postgres pod on database DB, each SQL a -c
# (a psql \copy runs there and writes to its standard output) after one that sets the session's
# statement_timeout to SECONDS, that output streamed back through kubectl exec into OUT, bounded at
# SECONDS. The statement_timeout ends a psql that the bound's kill of kubectl leaves running in the
# pod, so that none holds the template database the next reset copies. Nothing is written in the
# pod. psql's standard error goes to OUT.err, removed when psql succeeds. Returns kubectl's exit
# status (124 when the bound ran out).
stored_order_psql() {
  local seconds=$1 out=$2 db=$3 sql rc=0 args=()
  shift 3
  args=(-c "set statement_timeout = '${seconds}s'")
  for sql in "$@"; do args+=(-c "$sql"); done
  kube_for "$seconds" exec postgres-0 -c postgres -- psql -X -q -U dispatch -d "$db" -v ON_ERROR_STOP=1 "${args[@]}" \
    </dev/null >"$out" 2>"$out.err" || rc=$?
  ((rc != 0)) || rm -f -- "$out.err"
  return "$rc"
}

# stored_order_failure OUT EXIT: why stored_order_psql of OUT failed, on one line: the timeout, or
# psql's first line of standard error. OUT and OUT.err are removed.
stored_order_failure() {
  local why
  if (($2 == 124)); then
    why="timed out (exit 124)"
  else
    why="exit $2: $(head -n1 -- "$1.err" 2>/dev/null)"
  fi
  rm -f -- "$1" "$1.err"
  printf '%s\n' "$why"
}

# stored_order_csv FILE DB SQL: one CSV of stored_order_export, whose locals out, deadline, files
# and errors it reads and sets: the \copy of SQL to stdout with a header line, on database DB,
# bounded by what is left of deadline, into OUT/FILE gzipped as OUT/FILE.gz, and its row count into
# files under FILE.gz; or, when it fails or no time is left, why into errors.
stored_order_csv() {
  local name=$1.gz file=$out/$1 db=$2 sql=$3 rows left rc=0
  left=$((deadline - EPOCHSECONDS))
  if ((left <= 0)); then
    errors+=("$name: not exported: the export's $STORED_ORDER_EVIDENCE_SECONDS s ran out")
    return 0
  fi
  stored_order_psql "$left" "$file" "$db" "\\copy ($sql) to stdout with csv header" || rc=$?
  if ((rc != 0)); then
    errors+=("$name: $(stored_order_failure "$file" "$rc")")
  elif rows=$(csv_rows "$file") && gzip -f -- "$file"; then
    files=$(jq -c --arg f "$name" --argjson n "$rows" '. + {($f): $n}' <<<"$files")
  else
    errors+=("$name: counting or compressing its rows failed")
    rm -f -- "$file" "$file.gz"
  fi
}

# stored_order_export ID OUT DEADLINE SINCE TEMPLATE VERSION...: one document's rows, each psql call
# bounded by what is left of DEADLINE (epoch seconds), into OUT as gzipped CSVs (a header line,
# then every row): from the copy's database dispatch, <table>.csv.gz for each table of
# STORED_ORDER_TABLES and issue-events-in-window.csv.gz, the events of the document or of its
# issue created since SINCE (the step's window_start), by seq; version-<n>.md, each mismatched
# VERSION's stored markdown, byte for byte, when artifact_versions holds one; and from database
# TEMPLATE, which the step was reset from and so holds the document as it was before the step,
# start-<table>.csv.gz for each table of STORED_ORDER_START_TABLES (none without TEMPLATE). Prints
# one JSON object: artifact, files (each exported CSV's row count, by file name), versions (the
# version-<n>.md written) and, when a part failed, error (each failed part, with why).
stored_order_export() {
  local id=$1 out=$2 deadline=$3 since=$4 template=$5 spec table key order file left rc n files='{}' errors=() written=()
  shift 5
  mkdir -p -- "$out" || return 1
  for spec in "${STORED_ORDER_TABLES[@]}"; do
    IFS=: read -r table key order <<<"$spec"
    stored_order_csv "$table.csv" dispatch "select * from $table where $key = '$id'${order:+ order by $order}"
  done
  stored_order_csv issue-events-in-window.csv dispatch \
    "select e.* from events e where (e.artifact_id = '$id' or e.issue_key = (select issue_key from artifacts where id = '$id')) and e.created_at >= '$since' order by e.seq"
  for n in "$@"; do
    file=$out/.version-$n.base64
    left=$((deadline - EPOCHSECONDS))
    if ((left <= 0)); then
      errors+=("version $n: not exported: the export's $STORED_ORDER_EVIDENCE_SECONDS s ran out")
      continue
    fi
    rc=0
    # No row when the version holds no markdown; base64, so the markdown's bytes come back as stored.
    stored_order_psql "$left" "$file" dispatch "\\pset tuples_only on" "\\pset format unaligned" \
      "select encode(convert_to(markdown, 'UTF8'), 'base64') from artifact_versions where artifact_id = '$id' and number = $n and markdown is not null" || rc=$?
    if ((rc != 0)); then
      errors+=("version $n: $(stored_order_failure "$file" "$rc")")
    elif [ -s "$file" ]; then
      if base64 -d <"$file" >"$out/version-$n.md"; then
        written+=("$n")
      else
        errors+=("version $n: its markdown did not decode from base64")
        rm -f -- "$out/version-$n.md"
      fi
    fi
    rm -f -- "$file"
  done
  for spec in "${STORED_ORDER_START_TABLES[@]}"; do
    IFS=: read -r table key order <<<"$spec"
    if [ -z "$template" ]; then
      errors+=("start-$table.csv.gz: not exported: the step's reset.json names no template database")
      continue
    fi
    stored_order_csv "start-$table.csv" "$template" "select * from $table where $key = '$id'${order:+ order by $order}"
  done
  jq -nc --arg a "$id" --argjson f "$files" \
    --argjson e "$(printf '%s\n' "${errors[@]}" | jq -Rsc 'split("\n") | map(select(. != ""))')" \
    '{artifact: $a, files: $f, versions: ($ARGS.positional | map(tonumber))} + (if $e == [] then {} else {error: $e} end)' \
    --args "${written[@]}"
}

# stored_order_evidence NAME TXT DIR SINCE: before the next reset drops the database, the rows of
# each document that stored-order's output TXT names as mismatched or refused (stored_order_flagged),
# with its issue's events since SINCE and its rows in the template database that DIR/reset.json
# names (dispatch_seed or the replay's), exported into DIR/stored-order-evidence/<artifact>/
# (stored_order_export), all within STORED_ORDER_EVIDENCE_SECONDS. Prints the JSON array of what
# was exported (stored-order.json's evidence) and one line naming the documents and each failure. A
# failure never fails the step. Nothing is uploaded: pack_tar leaves stored-order-evidence out of
# the tar parts.
stored_order_evidence() {
  local name=$1 txt=$2 out=$3/stored-order-evidence since=$4 template deadline entry why entries=() flagged=() words=() line
  rm -rf -- "$out"
  mapfile -t flagged < <(stored_order_flagged "$txt")
  if ((${#flagged[@]} == 0)); then
    echo '[]'
    return 0
  fi
  template=$(jq -r '.template // empty' "$3/reset.json" 2>/dev/null || true)
  case $template in
    dispatch_seed | "$REPLAY_TEMPLATE") ;;
    *) template="" ;;
  esac
  deadline=$((EPOCHSECONDS + STORED_ORDER_EVIDENCE_SECONDS))
  for line in "${flagged[@]}"; do
    read -ra words <<<"$line"
    entry=$(stored_order_export "${words[0]}" "$out/${words[0]}" "$deadline" "$since" "$template" "${words[@]:1}") ||
      entry=$(jq -nc --arg a "${words[0]}" '{artifact: $a, files: {}, versions: [], error: ["the export did not complete"]}')
    entries+=("$entry")
    why=$(jq -r '(.error // []) | join("; ")' <<<"$entry")
    [ -z "$why" ] || note "step $name: the stored-order evidence of ${words[0]} is incomplete: $why"
  done
  note "step $name: the stored-order evidence of ${#flagged[@]} mismatched or refused documents is in $out (kept on this pod, not uploaded)"
  printf '%s\n' "${entries[@]}" | jq -sc .
}

# stored_order_run SECONDS SINCE TXT ARG...: one stored-order command in the runner, bounded at
# SECONDS, with the copy's DATABASE_URL on its standard input and the ARGs (one --artifact of each
# typed document, or none for the run over every document) after --since SINCE. Its standard
# output and error go into TXT, a timed-out run's line is appended, and its exit status is
# printed.
stored_order_run() {
  local seconds=$1 since=$2 txt=$3 rc=0
  shift 3
  printf '%s\n' "$(pg_url)" | kube_for $((seconds + 60)) exec -i runner -c runner -- \
    sh -c "$STORED_ORDER_SCRIPT" sh "$seconds" "$since" "$@" >"$txt" 2>&1 || rc=$?
  ((rc != 124)) || printf 'stored-order: timed out after %s s (exit 124)\n' "$seconds" >>"$txt"
  printf '%s\n' "$rc"
}

# stored_order_note NAME WHAT JSON TXT WHY: one line of what a stored-order command found: the
# step, WHAT (the command, named), the checker (STORED_ORDER_LABEL), --since and the counts of the
# summary JSON, or WHY it did not run. A non-zero exit points at TXT as a correctness finding,
# never a step failure.
stored_order_note() {
  note "$(jq -r --arg name "$1" --arg what "$2" --arg txt "$4" --arg why "$5" "$STORED_ORDER_LABEL"' def n: if . == null then "null" else tostring end;
    "step \($name): \($what) (envoy-dispatch of \(checker_label)) since \(.since | n): "
    + if .exit == null then "not run: \($why)"
      else "exit \(.exit)\(if .exit == 124 then " (timed out)" else "" end), documents=\(.documents | n) clean=\(.clean | n) mismatched=\(.mismatched | n) refused=\(.refused | n) failed=\(.failed | n) unchecked=\(.unchecked | n)"
        + (if .exit == 0 then "" else "; a correctness finding, not a step failure: \($txt)" end) end' "$3")"
}

# stored_order_check NAME DIR: the stored-order check of step NAME (see the header) after its
# loadgen run, while Dispatch still runs. A step that typed (TYPING_LIST) is checked twice, both
# calls within STORED_ORDER_SECONDS: first one call with a --artifact of each typed document, into
# DIR/stored-order-typed.txt and DIR/stored-order-typed.json, so the typed documents' result
# exists even when the run over every document then times out; then that run, into
# DIR/stored-order.txt and DIR/stored-order.json (stored_order_summary with the run's checker, and
# evidence: stored_order_evidence's export of each mismatched or refused document, made here,
# before the next reset drops the database), with the bound's rest. Each call prints one line
# naming the checker and the counts. A non-zero exit is a finding, never the step's failure.
# Browser typing, when the step runs it, stops right after the last command (typing_stop). A run
# whose state.json records no checker (up builds one for every run) says so in one line and runs
# nothing.
stored_order_check() {
  local name=$1 dir=$2 checker since deadline left id evidence rc=0 why="" typed=() txt=$2/stored-order.txt
  checker=$(stored_order_checker)
  if [ -z "$checker" ]; then
    note "step $name: the stored-order check is not run: $STATE records no stored-order checker"
    return 0
  fi
  since=$(jq -r '.window_start // empty' "$dir/meta.json" 2>/dev/null || true)
  if valid rfc3339 "$since"; then
    put_executable "$STORED_ORDER_BIN" /work/envoy-dispatch
    left=$STORED_ORDER_SECONDS
    if [ -n "$TYPING" ] && ((${#TYPING_LIST[@]})); then
      deadline=$((EPOCHSECONDS + STORED_ORDER_SECONDS))
      for id in "${TYPING_LIST[@]}"; do typed+=(--artifact "$id"); done
      rc=$(stored_order_run "$STORED_ORDER_SECONDS" "$since" "$dir/stored-order-typed.txt" "${typed[@]}")
      stored_order_summary "$dir/stored-order-typed.txt" "$checker" "$rc" "$since" >"$dir/stored-order-typed.json"
      stored_order_note "$name" "stored-order over the ${#TYPING_LIST[@]} typed documents" \
        "$dir/stored-order-typed.json" "$name/stored-order-typed.txt" ""
      rc=0
      left=$((deadline - EPOCHSECONDS))
    fi
    if ((left > 0)); then
      rc=$(stored_order_run "$left" "$since" "$txt")
    else
      why="the typed documents' check used the whole bound of $STORED_ORDER_SECONDS s"
      printf 'stored-order: not run: %s\n' "$why" >"$txt"
      rc=null
    fi
  else
    why="meta.json holds no window_start"
    printf 'stored-order: not run: %s/meta.json holds no RFC 3339 window_start\n' "$name" >"$txt"
    since="" rc=null
  fi
  typing_stop "$name" "$dir"
  stored_order_summary "$txt" "$checker" "$rc" "$since" >"$dir/stored-order.json"
  stored_order_note "$name" stored-order "$dir/stored-order.json" "$name/stored-order.txt" "$why"
  evidence=$(stored_order_evidence "$name" "$txt" "$dir" "$since") || {
    note "step $name: the stored-order evidence export did not complete"
    evidence='[]'
  }
  jq --argjson evidence "$evidence" '. + {evidence: $evidence}' "$dir/stored-order.json" >"$dir/stored-order.json.tmp"
  mv -- "$dir/stored-order.json.tmp" "$dir/stored-order.json"
}

# stored_order_table DIR...: <run>/STORED-ORDER.md: the checker the run's up built (state.json
# stored_order: the dispatch commit it was built for, the commit whose tree was built, the
# overlay's source commit and files, renderer_matches and the binary's sha256), then one row per
# step directory in the order given (the run's) from its stored-order.json, "not run" for a step
# without one. A count that no summary line gave is null, never 0. Renderer matches is the step's
# renderer_matches (false after a redeploy to another commit). The five Typed columns are the
# counts of the step's own typed call over its typed documents alone (stored-order-typed.json),
# none for a step that typed into no document. The Typing column is the keystroke updates browser
# typing sent during the step (browsertype.json sent, null when its output held no peer line), or
# none for a step without --typing.
stored_order_table() {
  local bt d typing typed out=$RUN_DIR/STORED-ORDER.md
  bt=$(state '.browsertype.commit // empty')
  {
    printf '# Stored order\n\n'
    jq -r '.stored_order | if . == null then "No step ran INFRA-707'\''s oracle `envoy-dispatch stored-order`: state.json records no stored-order checker."
      else "INFRA-707'\''s oracle `envoy-dispatch stored-order` ran on each step after its window, while Dispatch still ran, with `--since` the window start. Exit 1 (a mismatch, a refused document, a failed read, or a document the checker compared no update and no version of) is a correctness finding, not a failed step; `<step>/stored-order.txt` holds its lines. Unchecked counts those documents; it is `null` for a checker older than INFRA-707'\''s eb0fe0be, whose summary line has no such count.\n\n"
        + "The checker was built for dispatch commit \(.dispatch_commit) "
        + (if .overlay_source != null then "from that commit'\''s tree with INFRA-707'\''s files of source commit \(.overlay_source) added (\(.overlay_files | map("`\(.)`") | join(", ")); its stored-order entry registered in `\(.registration)`)"
          elif .built_from == .dispatch_commit then "from that commit'\''s own tree (no overlay)"
          else "wholly from checker commit \(.built_from) (`--stored-order-checker-commit`), whose renderer may differ from Dispatch'\''s: a mismatch may be renderer skew" end)
        + ". renderer_matches: \(.renderer_matches). Binary sha256 \(.sha256)." end' "$STATE" || return 1
    printf '\n'
    if [ -n "$bt" ]; then
      printf "Typing: the keystroke updates that INFRA-707's \`browsertype\`, built from commit %s, sent into the step's documents from its warm-up until the check ended (\`<step>/browsertype.json\`); \`none\` for a step run without \`--typing\`.\n\n" "$bt"
    else
      printf "Typing: \`none\` for every step: up was given no \`--browsertype-commit\`.\n\n"
    fi
    printf "Typed: the counts of the call that runs first over the step's typed documents alone (\`stored-order --since <window start> --artifact <id>\`, \`<step>/stored-order-typed.json\`), so their result stands even when the run over every document then times out; \`none\` for a step that typed into no document.\n\n"
    printf '| Step | Since | Exit | Documents | Clean | Mismatched | Refused | Failed | Unchecked | Typed documents | Typed clean | Typed mismatched | Typed refused | Typed failed | Typed unchecked | Renderer matches | Typing |\n'
    printf '| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |\n'
    for d in "$@"; do
      typing=none typed='none | none | none | none | none | none'
      if [ -f "$d/browsertype.json" ]; then
        typing=$(jq -r '.sent | if . == null then "null" else tostring end' "$d/browsertype.json") || return 1
      fi
      if [ -f "$d/stored-order-typed.json" ]; then
        typed=$(jq -r 'def n: if . == null then "null" else tostring end;
          "\(.documents | n) | \(.clean | n) | \(.mismatched | n) | \(.refused | n) | \(.failed | n) | \(.unchecked | n)"' "$d/stored-order-typed.json") || return 1
      fi
      if [ -f "$d/stored-order.json" ]; then
        jq -r --arg step "${d##*/}" --arg typed "$typed" --arg typing "$typing" 'def n: if . == null then "null" else tostring end;
          "| \($step) | \(.since | n) | \(if .exit == null then "not run" else .exit | tostring end) | \(.documents | n) | \(.clean | n) | \(.mismatched | n) | \(.refused | n) | \(.failed | n) | \(.unchecked | n) | \($typed) | \(.renderer_matches | n) | \($typing) |"' \
          "$d/stored-order.json" || return 1
      else
        printf '| %s |  | not run |  |  |  |  |  |  | %s |  | %s |\n' "${d##*/}" "$typed" "$typing"
      fi
    done
  } >"$out.tmp" || return 1
  mv -- "$out.tmp" "$out"
}

# ---- browser typing -------------------------------------------------------------------------------

# typing_parse: a step's or a replay's --typing flags from OPT, into TYPING (1 with --typing, else
# empty), TYPING_PEERS, TYPING_RATE and TYPING_DOCS; refused, before anything is touched, when a
# value has the wrong shape, when a --typing-* flag comes without --typing, or when the run has
# no browsertype (up was given no --browsertype-commit). Called after use_run.
typing_parse() {
  local f
  TYPING="" TYPING_PLANNED=null
  if [ -z "${OPT[typing]:-}" ]; then
    for f in typing-peers typing-rate typing-docs; do
      [ -z "${OPT[$f]+set}" ] || die "$CMD: --$f needs --typing"
    done
    return 0
  fi
  TYPING_PEERS=${OPT[typing-peers]:-2} TYPING_RATE=${OPT[typing-rate]:-5} TYPING_DOCS=${OPT[typing-docs]:-20}
  [[ $TYPING_PEERS =~ ^[1-9][0-9]{0,2}$ ]] || die "$CMD: --typing-peers '$TYPING_PEERS' is not a whole number from 1 to 999"
  positive_rate "$TYPING_RATE" ||
    die "$CMD: --typing-rate '$TYPING_RATE' is not a number of keystroke updates per second above 0 (for example 5 or 2.5)"
  [[ $TYPING_DOCS =~ ^[1-9][0-9]{0,3}$ ]] || die "$CMD: --typing-docs '$TYPING_DOCS' is not a whole number from 1 to 9999"
  [ -n "$(state '.browsertype.commit // empty')" ] ||
    die "$CMD: --typing needs INFRA-707's browsertype, and up was given no --browsertype-commit; bring the copy up with --browsertype-commit <sha>"
  TYPING=1
}

# TYPING_MIN_VERSIONS is the versions INFRA-707's acceptance 2 needs of every typed document (at
# least 100 updates and at least 10 versions checked); typing_plan_step warns under it.
TYPING_MIN_VERSIONS=10

# typing_plan_step NAME SEED_JSON SESSIONS K EVENTS WARMUP DURATION RNG_SEED [-schedule SCHEDULE]:
# a load step's typing documents, into TYPING_LIST, and their planned versions, into TYPING_PLANNED
# (an object from artifact id to count, which browsertype.json records as planned_versions). These
# are the K documents that the step's own in-window edits and uploads plan the most versions
# for, most first, from the step's own flags (the ones run_step gives loadgen run), so
# browser typing types where the agent writes land. When the K-th document has fewer than
# TYPING_MIN_VERSIONS planned versions, one warning line names the count and the step goes on.
typing_plan_step() {
  local name=$1 k=$4 plan count
  plan=$(loadgen_local plan-docs -json -seed "$2" -sessions "$3" -top "$k" -events "$5" -warmup "$6" -duration "$7" -rng-seed "$8" "${@:9}") ||
    die "step $name: loadgen plan-docs failed; it names the documents browser typing types into"
  mapfile -t TYPING_LIST < <(jq -r '.[].artifact | strings' <<<"$plan")
  TYPING_PLANNED=$(jq -c 'map({key: .artifact, value: .versions}) | from_entries' <<<"$plan") ||
    die "step $name: reading loadgen plan-docs' planned versions failed"
  count=$(jq -r --argjson k "$k" 'if length < $k then 0 else .[$k - 1].versions end' <<<"$plan")
  ((count >= TYPING_MIN_VERSIONS)) ||
    note "WARNING: step $name: typed document number $k has $count planned versions, under the $TYPING_MIN_VERSIONS versions INFRA-707's acceptance 2 needs of every typed document (loadgen plan-docs named ${#TYPING_LIST[@]} documents of --typing-docs $k); the step runs on"
}

# The jq program over a replay bundle's window.jsonl (typing_docs_replay): each document's agent
# writes in the sub-window, the artifact.version events that the replay sends as an edit or an
# upload (not a person's, which a browser made, and not a named version with no diff, a
# settlement), at $from <= created_at - state.json at < $to seconds; the documents of state.json
# (kind doc) that public.loadtest_replay_ids maps ($ids: "<logged id>|<local id>" lines), most writes
# first (ties by logged id), the first $k as their local ids.
# shellcheck disable=SC2016 # jq's variables
TYPING_REPLAY_JQ='def secs: capture("^(?<d>[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2})(?<f>\\.[0-9]+)?(?<z>Z|[+-][0-9]{2}:[0-9]{2})$") as $c
    | ($c.d + "Z" | fromdateiso8601) + ("0" + ($c.f // "") | tonumber)
      - (if $c.z == "Z" then 0 else ($c.z[0:1] | if . == "-" then -1 else 1 end) * (($c.z[1:3] | tonumber) * 3600 + ($c.z[4:6] | tonumber) * 60) end);
  ($state[0].at | secs) as $at
  | ([$state[0].issues[]? | .artifacts[]? | select(.kind == "doc") | {key: .id, value: true}] | from_entries) as $docs
  | ([$ids | split("\n")[] | select(. != "") | split("|") | select(length == 2) | {key: .[0], value: .[1]}] | from_entries) as $local
  | [inputs | select(.type == "artifact.version" and .actor.kind != "user")
      | select((.created_at | secs) - $at | . >= $from and . < $to)
      | .payload | select((.version.named == true and .diff == null) | not) | .artifact_id
      | select(type == "string" and $docs[.] == true and $local[.] != null)]
  | group_by(.) | map({id: .[0], n: length}) | sort_by(-.n, .id) | .[:$k][] | $local[.id]'

# typing_docs_replay BUNDLE FROM_S TO_S K IDS: a replay's typing documents over the sub-window
# FROM_S to TO_S seconds after the bundle's state (TYPING_REPLAY_JQ over BUNDLE/window.jsonl and
# BUNDLE/state.json), IDS being public.loadtest_replay_ids's artifact rows as "<logged id>|<local id>"
# lines; one copy id per line.
typing_docs_replay() {
  jq -nr --slurpfile state "$1/state.json" --rawfile ids "$5" --argjson from "$2" --argjson to "$3" --argjson k "$4" \
    "$TYPING_REPLAY_JQ" "$1/window.jsonl"
}

# typing_replay_ids OUT: public.loadtest_replay_ids's artifact rows of the copy's database dispatch (the
# replay's reset copies them from dispatch_replay) into OUT, as psql -At prints them:
# "<logged id>|<local id>".
typing_replay_ids() {
  psql_at dispatch "select logged_id, local_id from public.loadtest_replay_ids where kind = 'artifact' order by logged_id" >"$1"
}

# typing_chosen NAME: refuse a typing step whose document choice (TYPING_LIST) is empty, and say
# which documents it types into.
typing_chosen() {
  ((${#TYPING_LIST[@]})) || die "step $1: --typing found no document to type into"
  note "step $1: browser typing into ${#TYPING_LIST[@]} documents (of --typing-docs $TYPING_DOCS): ${TYPING_LIST[*]}"
}

# typing_start NAME DIR SECONDS: when the step runs browser typing, browsertype detached in the
# runner as job typing-NAME, just before loadgen run (whose bound is SECONDS) starts, so its peers
# connect during the warm-up: the binary (put_executable), the document list into TYPING_DIR
# (which the step and the replay create in the runner), then browsertype for SECONDS, the
# stored-order check's bound and 600 s more, which outlasts loadgen's window, grace, the
# after-work and the check; typing_stop ends it before that. Its peers are people, not the copy's
# agent: each connects as TYPING_PERSON-<peer> in the TYPING_IDENTITY_HEADER header, so
# browsertype is given no token of the copy. A step that dies before typing_stop
# stops it on its way out (step_at_exit, the EXIT trap run_in_runner sets), so no browsertype
# types into a later step.
#
# put_executable above it may have copied nothing (the runner holds the binary already), so the
# document list's runner_put is this run's first call here that reaches the pod, and it reads
# the lock itself: a copy the lock gives another run gets neither that file nor the job, because
# runner_put dies when it is refused.
typing_start() {
  local name=$1 dir=$2 seconds=$3 docs
  [ -n "$TYPING" ] || return 0
  put_executable "$BROWSERTYPE_BIN" /work/browsertype
  docs=$RUN_DIR/tmp/typing-$name.docs
  printf '%s\n' "${TYPING_LIST[@]}" >"$docs"
  runner_put "$docs" "$TYPING_DIR/$name.docs"
  rm -f -- "$docs"
  runner_start "typing-$name" /work/browsertype -url "http://dispatch.$NS.svc:8766" \
    -identity-header "$TYPING_IDENTITY_HEADER" -person "$TYPING_PERSON" \
    -artifacts-file "$TYPING_DIR/$name.docs" -peers "$TYPING_PEERS" -rate "$TYPING_RATE" \
    -duration "$((seconds + STORED_ORDER_SECONDS + 600))s" -seed 1 -protect "$TYPING_PROTECT"
  note "step $name: browsertype (commit $(state '.browsertype.commit[0:12]')) started: $TYPING_PEERS peers on each of ${#TYPING_LIST[@]} documents at $TYPING_RATE keystroke updates/s, until the stored-order check ends"
  TYPING_STEP=("$name" "$dir")
}

# typing_stop_at_exit: step_at_exit's part: typing_stop of the step typing_start started, which
# does nothing once that step has stopped its typing, and nothing at all before any step typed.
typing_stop_at_exit() {
  ((${#TYPING_STEP[@]} == 2)) || return 0
  typing_stop "${TYPING_STEP[@]}" || true
}

# typing_summary TXT EXIT: browsertype.json from browsertype's output TXT: the commit it was built
# from, the documents (TYPING_LIST), the versions a load step plans for each of them
# (TYPING_PLANNED, null for a replay), peers, rate, its exit status (null when it gave none in
# time) and the sums of its peer lines' sent, skipped and errors, each null (never 0) when TXT
# holds no peer line.
typing_summary() {
  jq -Rn --arg commit "$(state '.browsertype.commit')" --argjson exit "$2" --argjson peers "$TYPING_PEERS" \
    --argjson rate "$TYPING_RATE" --argjson planned "$TYPING_PLANNED" '
    [inputs | capture("^artifact=[^ ]+ peer=[0-9]+ sent=(?<sent>[0-9]+) skipped=(?<skipped>[0-9]+) errors=(?<errors>[0-9]+) ") | map_values(tonumber)] as $l
    | {commit: $commit, docs: $ARGS.positional, planned_versions: $planned, peers: $peers, rate: $rate, exit: $exit}
      + (if $l == [] then {sent: null, skipped: null, errors: null}
        else {sent: ($l | map(.sent) | add), skipped: ($l | map(.skipped) | add), errors: ($l | map(.errors) | add)} end)' \
    --args "${TYPING_LIST[@]}" <"$1"
}

# typing_stop NAME DIR: when the step runs browser typing and has not stopped it yet (no
# DIR/browsertype.json): SIGTERM to browsertype, then its exit status, which the wait gives it
# 120 s for and, past that, a TERM of its own and a SIGKILL after the grace, so no record of a
# typing job that still types is written (browsertype.json's exit is null then), its output
# into DIR/browsertype.txt and typing_summary into DIR/browsertype.json, the step's document
# list removed from the runner, and one line naming the sums. A peer error or a non-zero exit is
# said, never a step
# failure. Called right after the stored-order command, and again after the check (which a run
# whose state.json records no checker does not run), so it never fails.
#
# It stops, waits for and removes nothing once the lock names another run: the job typing-NAME
# and the document list under TYPING_DIR are in the pod named runner, which is that run's now, so
# runner_stop (its own read of the lock) stops nothing and this function writes no record of a job it
# never stopped. Any non-zero answer of runner_stop reads that way here -- a lock that named
# another run, a lock no read answered, and a kubectl that could not send the TERM alike leave
# a typing job this run has no exit status of. The step shell's EXIT trap comes through here (step_at_exit,
# typing_stop_at_exit), and a step ends on that path exactly when its wait on the runner job
# found the lock renamed. The removal, which the wait above it leaves 120 s or more of room,
# reads the lock again through runner_exec.
typing_stop() {
  local name=$1 dir=$2 job=typing-$1 rc
  { [ -n "$TYPING" ] && [ ! -f "$dir/browsertype.json" ]; } || return 0
  runner_stop "$job" || {
    note "step $name: the browser typing job $job was not stopped (above), so this run waits for none and writes no browsertype.json of it"
    return 0
  }
  rc=$(runner_wait "$job" 120 "$dir") || rc=timeout
  if [ -f "$dir/$job.log" ]; then mv -f -- "$dir/$job.log" "$dir/browsertype.txt"; else : >"$dir/browsertype.txt"; fi
  runner_exec rm -f "$TYPING_DIR/$name.docs" >/dev/null ||
    note "step $name: removing the step's typing document list from the runner failed"
  [[ $rc =~ ^[0-9]+$ ]] || rc=null
  if ! typing_summary "$dir/browsertype.txt" "$rc" >"$dir/browsertype.json.tmp"; then
    rm -f -- "$dir/browsertype.json.tmp"
    note "step $name: summing browsertype's output failed; no browsertype.json"
    return 0
  fi
  mv -- "$dir/browsertype.json.tmp" "$dir/browsertype.json"
  note "$(jq -r --arg name "$name" 'def n: if . == null then "null" else tostring end;
    "step \($name): browsertype \(if .exit == null then "gave no exit status within 120 s of SIGTERM" else "exit \(.exit)" end): sent=\(.sent | n) skipped=\(.skipped | n) errors=\(.errors | n)"
    + (if .exit == 0 and .errors == 0 then "" else "; a peer error is reported, not a step failure: \($name)/browsertype.txt" end)' "$dir/browsertype.json")"
}

# ---- the open-documents drive ---------------------------------------------------------------------

# DRIVE_START: the drive pod's sh that starts loadgen open-docs ($2 on) detached, as runner_start
# -c starts a runner job: /work/logs and /work/out made, then the copy's Dispatch agent token read
# from its standard input into $1/dispatch-token (mode 600), in a directory of mode 700 that this
# start alone claims (one mkdir, as RUNNER_CREDENTIALS claims one), by read and printf alone, so it
# is an argument of no process there; then the drive, its output in /work/logs/drive.log, its pid
# in drive.pid and its exit status in drive.rc. The shell that waits on the drive removes the
# token's directory once the drive has ended, and on a HUP or TERM of its own
# (RUNNER_SECRETS_CLEANUP); a claim, read or write that fails starts nothing and leaves no token.
# shellcheck disable=SC2016 # expanded by the drive pod's sh
DRIVE_START='secrets=$1; shift; mkdir -p /work/logs /work/out && rm -f /work/logs/drive.rc || exit 1; (umask 077 && mkdir -p -- "${secrets%/*}" && mkdir -- "$secrets") || exit 1; trap "rm -rf -- \"\$secrets\"; exit 143" HUP INT TERM; (umask 077 && IFS= read -r v && printf "%s\n" "$v" >"$secrets/dispatch-token") || { rm -rf -- "$secrets"; exit 1; }; trap - HUP INT TERM; ( '"$RUNNER_SECRETS_CLEANUP"'cd /work || exit 1; "$@" >/work/logs/drive.log 2>&1 & child=$!; echo "$child" >/work/logs/drive.pid; wait "$child"; echo "$?" >/work/logs/drive.rc ) </dev/null >/dev/null 2>&1 &'

# DRIVE_STATE_SCRIPT: what the drive's pod answers a poll with: "ended <exit status>" once the
# drive has recorded one, "holding" once its log holds its holding line, else "starting".
# shellcheck disable=SC2016 # expanded by the drive pod's sh
DRIVE_STATE_SCRIPT='if [ -f /work/logs/drive.rc ]; then echo "ended $(cat /work/logs/drive.rc)"; elif grep -q "^open-docs: holding " /work/logs/drive.log 2>/dev/null; then echo holding; else echo starting; fi'

# DRIVE_TERM_SCRIPT: the drive sent SIGTERM by the pid it recorded; it then closes its sockets and
# writes its report. A drive that has ended already is no failure.
# shellcheck disable=SC2016 # expanded by the drive pod's sh
DRIVE_TERM_SCRIPT='pid=$(cat /work/logs/drive.pid 2>/dev/null) && kill -TERM "$pid" 2>/dev/null; exit 0'

# drive_rows: the rows of the reading file, the documents of one multiple of it, cached in
# DRIVE_ROWS so jq runs once per command.
drive_rows() {
  [ -n "$DRIVE_ROWS" ] || DRIVE_ROWS=$(jq '.rows | length' "$DRIVE_MIX")
}

# gcp_project: this pod's GCP project, from the metadata server, never a committed name:
# open-docs-series reads the copy's access lines in that project's Cloud Logging. It fails on an
# answer that is no project id.
gcp_project() {
  local project
  project=$(curl -s --max-time 10 -H 'Metadata-Flavor: Google' "$GCP_PROJECT_URL") || return 1
  valid gcp_project "$project" || return 1
  printf '%s\n' "$project"
}

# die_no_gcp_project PREFIX: refuse a command that needs this pod's GCP project when the metadata
# server gave none.
die_no_gcp_project() {
  die "$1: open-docs-series reads the copy's access lines in this pod's GCP project, which no read from the metadata server ($GCP_PROJECT_URL) gave; run cluster.sh from a pod of the cluster"
}

# drive_exec ARGS: ARGS in the drive's pod, for a call that writes or kills there (the drive's
# start, with its token, and its SIGTERM), guarded by the lock (copy_exec).
drive_exec() { copy_exec "$DRIVE_POD" drive "the drive's pod $DRIVE_POD" "$@"; }

# drive_put FILE DEST: FILE copied into the drive's pod as DEST. A kubectl cp is no exec, so it
# reads the lock itself, as runner_put does, and copies nothing once the lock names another run.
drive_put() {
  copy_is_ours "the drive's pod $DRIVE_POD" || {
    note "refusing to copy $1 into the drive's pod $DRIVE_POD: the lock does not give this run the copy (above)"
    return 1
  }
  kube cp "$1" "$DRIVE_POD:$2" -c drive >/dev/null || {
    note "kubectl cp of $1 into the drive's pod $DRIVE_POD failed"
    return 1
  }
}

# drive_pod_wait: the drive's Job's running pod, found by the run's and the role's labels, into
# DRIVE_POD, within DRIVE_POD_SECONDS of its create.
drive_pod_wait() {
  local deadline=$(($(now) + DRIVE_POD_SECONDS)) pod
  while :; do
    pod=$(find_pod drive 2>/dev/null) || pod=""
    if [ -n "$pod" ]; then
      valid pod "$pod" || {
        note "the drive's Job runs a pod whose name '$pod' is not a pod name"
        return 1
      }
      DRIVE_POD=$pod
      return 0
    fi
    (($(now) < deadline)) || {
      note "the drive's Job $DRIVE_JOB ran no pod within $DRIVE_POD_SECONDS s (kubectl -n $NS describe job $DRIVE_JOB says why)"
      return 1
    }
    sleep 3
  done
}

# drive_sample_start: the drive's container sampled as the role drive, sample_role_once's way, in
# the background until drive_sample_stop, into DRIVE_DIR/drive-cgroup.jsonl and never into the
# run's cgroup.jsonl: cgroup-merge judges every role that file holds, and a later step with no
# drive would have no sample of this one.
drive_sample_start() {
  local out=$DRIVE_DIR/drive-cgroup.jsonl shell_pid=$BASHPID shell_start
  shell_start=$(proc_start "$shell_pid")
  sample_role_loop drive "$out" "$shell_pid" "$shell_start" &
  DRIVE_SAMPLER=$!
}

# drive_sample_stop: the drive's sampling ended, with the kubectl exec or the nap it is in.
drive_sample_stop() {
  local pid=$DRIVE_SAMPLER kids=()
  [ -n "$pid" ] || return 0
  DRIVE_SAMPLER=""
  read -ra kids 2>/dev/null <"/proc/$pid/task/$pid/children" || true
  kill -TERM -- "$pid" "${kids[@]}" 2>/dev/null || true
  wait "$pid" 2>/dev/null || true
}

# drive_create DIR SECONDS: the drive's Job (manifests/drive.yaml from state.json's values, its
# deadline SECONDS), reporting into the step directory DIR, its pod running (drive_pod_wait) and
# sampled (drive_sample_start). The Job is named drive in every run, so the lock is read first.
drive_create() {
  local dir=$1 seconds=$2 values=() job ends_at
  mapfile -t values < <(manifest_values)
  job=$(render_manifest "$MANIFESTS/drive.yaml" "${values[@]}" "DRIVE_DEADLINE=$seconds") || return 1
  copy_is_ours "the drive's Job $DRIVE_JOB" || {
    note "refusing to create the drive's Job $DRIVE_JOB: the lock does not give this run the copy (above)"
    return 1
  }
  ends_at=$(($(now) + seconds))
  kube create -f - <<<"$job" >/dev/null || {
    note "kubectl create of the drive's Job $DRIVE_JOB (manifests/drive.yaml) failed; if a killed command left a drive Job behind, remove it with: kubectl -n $NS delete job -l $RUN_LABEL=$RUN,$ROLE_LABEL=drive"
    return 1
  }
  DRIVE_DIR=$dir DRIVE_ENDS_AT=$ends_at
  drive_pod_wait || return 1
  note "the drive's Job $DRIVE_JOB runs pod $DRIVE_POD, until its deadline of $seconds s"
  drive_sample_start
}

# drive_start NAME MULTIPLE PROJECT WARMUP DURATION RATE: the run's loadgen and the reading file
# copied into the drive's pod, then loadgen open-docs started there detached (DRIVE_START) on the
# copy's Dispatch at its Service, holding MULTIPLE × the reading's documents, seeded into PROJECT,
# for WARMUP and DURATION, each socket typing RATE updates a minute, with the copy's Dispatch agent
# token on the exec's standard input. Its report goes to /work/out/open-docs.json.
drive_start() {
  local name=$1 multiple=$2 project=$3 warmup=$4 duration=$5 rate=$6 token secrets
  drive_put "$LOADGEN" /work/loadgen || return 1
  drive_exec chmod 755 /work/loadgen || {
    note "chmod of /work/loadgen in the drive's pod failed"
    return 1
  }
  drive_put "$DRIVE_MIX" "$DRIVE_MIX_POD" || return 1
  secrets=$RUNNER_SECRETS/drive.$(random_hex 8)
  token=$(state .secrets.dispatch_token) || token=""
  valid hex "$token" || {
    note "$STATE holds no Dispatch agent token of the copy's shape"
    return 1
  }
  drive_exec -i sh -c "$DRIVE_START" sh "$secrets" /work/loadgen open-docs -url "http://dispatch.$NS.svc:8766" \
    -multiple "$multiple" -mix "$DRIVE_MIX_POD" -project "$project" -token-file "$secrets/dispatch-token" \
    -warmup "$warmup" -duration "$duration" -updates-per-minute "$rate" -out /work/out <<<"$token" || {
    note "open-docs $name: the drive was not started in its pod $DRIVE_POD"
    return 1
  }
  drive_rows
  note "open-docs $name: loadgen open-docs started in $DRIVE_POD: $multiple × the $DRIVE_ROWS documents of ${DRIVE_MIX##*/} in project $project, warm-up $warmup, measured $duration, $rate updates a minute on each socket"
}

# drive_state: the drive pod's answer to DRIVE_STATE_SCRIPT, a read; "gone" when it gave no answer
# and the pod is no longer a running pod of this run, or empty when the pod is still there or the
# lookup failed.
drive_state() {
  local got pod
  got=$(kube_read exec "$DRIVE_POD" -c drive -- sh -c "$DRIVE_STATE_SCRIPT" 2>/dev/null) || got=""
  if [ -z "$got" ] && pod=$(find_pod drive "$DRIVE_POD" 2>/dev/null) && [ -z "$pod" ]; then
    echo gone
    return 0
  fi
  printf '%s' "$got"
}

# drive_wait_holding NAME SECONDS: until the drive's log holds its holding line (`open-docs:
# holding ...`, which it prints once every socket is synced, or at its warm-up's end with what it
# holds), at most SECONDS. A drive that ends first ends the wait, which then names its log; so does
# a wait that reaches its bound, or a pod that is gone.
drive_wait_holding() {
  local name=$1 deadline=$(($(now) + $2)) got
  while :; do
    got=$(drive_state)
    case $got in
      holding)
        note "open-docs $name: the drive holds its documents; the load starts"
        return 0
        ;;
      "ended "*)
        note "open-docs $name: the drive ended (exit ${got#ended }) before it held its documents; its log: $DRIVE_DIR/open-docs.log"
        return 1
        ;;
      gone)
        note "open-docs $name: the drive's pod $DRIVE_POD is gone before it held its documents"
        DRIVE_POD=""
        return 1
        ;;
    esac
    (($(now) < deadline)) || {
      note "open-docs $name: the drive printed no holding line within $2 s; its log: $DRIVE_DIR/open-docs.log"
      return 1
    }
    sleep "$DRIVE_POLL_SECONDS"
  done
}

# drive_wait_end SECONDS [POLL]: the drive's exit status once it has recorded one, at most SECONDS
# (polled every POLL seconds, default DRIVE_POLL_SECONDS); "gone" at once when its pod is no longer
# running, or "timeout" past the bound.
drive_wait_end() {
  local seconds=$1 poll=${2:-$DRIVE_POLL_SECONDS} deadline got
  deadline=$(($(now) + seconds))
  while :; do
    got=$(drive_state)
    if [[ $got =~ ^ended\ ([0-9]+)$ ]]; then
      printf '%s\n' "${BASH_REMATCH[1]}"
      return 0
    fi
    if [ "$got" = gone ]; then
      echo gone
      return 0
    fi
    (($(now) < deadline)) || {
      echo timeout
      return 0
    }
    sleep "$poll"
  done
}

# drive_copy_back: the drive's log (/work/logs/drive.log) and its report (/work/out/open-docs.json)
# into DRIVE_DIR as open-docs.log and open-docs.json, whatever the drive's end: a drive that failed
# leaves its log and whatever report it wrote. Each is a read (kube_read), and one that fails is
# said.
drive_copy_back() {
  drive_copy_file /work/logs/drive.log "$DRIVE_DIR/open-docs.log"
  drive_copy_file /work/out/open-docs.json "$DRIVE_DIR/open-docs.json"
}

# drive_copy_file FROM TO: the drive pod's FROM into TO, which a read that fails leaves as it was.
drive_copy_file() {
  if kube_read exec "$DRIVE_POD" -c drive -- cat "$1" >"$2.tmp" 2>/dev/null; then
    mv -- "$2.tmp" "$2"
  else
    rm -f -- "$2.tmp"
    note "copying $1 back from the drive's pod $DRIVE_POD failed: the drive wrote none, or the read failed"
  fi
}

# drive_delete: the drive's sampling stopped, then its Job deleted by the run's and the role's
# labels (this run's by construction, as down's delete is), until its pod is gone (at most 300 s).
# A delete that fails is said, and down removes the Job with the run.
drive_delete() {
  local deadline pods
  drive_sample_stop
  if kube delete job -l "$RUN_LABEL=$RUN,$ROLE_LABEL=drive" --ignore-not-found --wait=false >/dev/null; then
    deadline=$((EPOCHSECONDS + 300))
    while :; do
      pods=$(kube get pods -l "$RUN_LABEL=$RUN,$ROLE_LABEL=drive" -o name) || pods="(kubectl get failed)"
      [ -n "$pods" ] || break
      ((EPOCHSECONDS < deadline)) || {
        note "the drive's pod is still there 300 s after its Job was deleted: $(tr '\n' ' ' <<<"$pods")"
        break
      }
      sleep 3
    done
  else
    note "kubectl delete of the drive's Job $DRIVE_JOB failed; cluster.sh down --namespace $NS removes it with the run"
  fi
  DRIVE_DIR="" DRIVE_POD="" DRIVE_ENDS_AT=""
}

# drive_finish NAME SECONDS [term]: the drive ended, copied back (drive_copy_back) and its Job
# deleted (drive_delete). With term it is sent SIGTERM first and given DRIVE_STOP_GRACE_SECONDS to
# end; without, its own end is waited for SECONDS, and past that it is sent SIGTERM and given the
# grace. A pod that is gone skips the SIGTERM, the grace and the copy back. DRIVE_RC is its exit
# status, "gone" when its pod disappeared, or "timeout" when it recorded none; DRIVE_TERMED is 1
# when, without term, its own end did not come within SECONDS and it was sent SIGTERM.
drive_finish() {
  local name=$1 seconds=$2 how=${3:-} pod
  DRIVE_RC=timeout DRIVE_TERMED=""
  if [ -n "$DRIVE_POD" ]; then
    [ "$how" = term ] || DRIVE_RC=$(drive_wait_end "$seconds")
    if [ "$DRIVE_RC" = timeout ]; then
      if [ "$how" != term ]; then
        DRIVE_TERMED=1
        note "open-docs $name: the drive recorded no exit status within $seconds s, so it is sent SIGTERM"
      fi
      if drive_exec sh -c "$DRIVE_TERM_SCRIPT" >/dev/null; then
        DRIVE_RC=$(drive_wait_end "$DRIVE_STOP_GRACE_SECONDS" "$DRIVE_STOP_POLL_SECONDS")
      elif pod=$(find_pod drive "$DRIVE_POD" 2>/dev/null) && [ -z "$pod" ]; then
        DRIVE_RC=gone
      else
        note "open-docs $name: the drive was not sent its SIGTERM (above)"
        DRIVE_RC=$(drive_wait_end "$DRIVE_STOP_GRACE_SECONDS" "$DRIVE_STOP_POLL_SECONDS")
      fi
    fi
    case $DRIVE_RC in
      gone) note "open-docs $name: the drive's pod $DRIVE_POD is gone with no exit status recorded; its Job is deleted all the same" ;;
      timeout) note "open-docs $name: the drive recorded no exit status within $DRIVE_STOP_GRACE_SECONDS s of its SIGTERM; its Job is deleted all the same" ;;
      *) note "open-docs $name: the drive ended with exit status $DRIVE_RC" ;;
    esac
    [ "$DRIVE_RC" = gone ] || drive_copy_back
  fi
  drive_delete
}

# drive_at_exit: an EXIT trap's part: a drive whose Job this command created and has not deleted
# is sent SIGTERM, copied back and deleted (drive_finish), so no drive outlives the command that
# started it; nothing once it has been.
drive_at_exit() {
  [ -n "$DRIVE_DIR" ] || return 0
  drive_finish "${DRIVE_DIR##*/}" 0 term || true
}

# The jq program of REPORT.md, over the drive's series ($s), its report ($d), the reading file
# ($m), its own samples ($c) and judge.txt ($judge): the judge's lines, the series against the
# target, each Dispatch process's peak against its limit, the drive's own peak against its limit,
# and each of the reading's size and socket bands (a size band from its min to below its max, a
# socket band from its min to its max) beside the documents the drive held in it, by their stored
# size and the sockets (callers) it opened to each.
# shellcheck disable=SC2016 # jq's program
DRIVE_REPORT_JQ='def n: if . == null then "-" else tostring end;
  def pct($a; $b): if $a == null or $b == null or $b == 0 then "-" else "\($a * 10000 / $b | round / 100)%" end;
  def inband($v): .min <= $v and (.max == null or (if .by == "size" then $v < .max else $v <= .max end));
  $s[0] as $s | $d[0] as $d | $m[0] as $m
  | ([$d.sockets[] | {doc, caller}] | group_by(.doc) | map({key: .[0].doc, value: (map(.caller) | unique | length)}) | from_entries) as $open
  | [$d.documents[] | {bytes: .stored_bytes, sockets: ($open[.id] // 0)}] as $held
  | [$c[] | select(.error == "" and .memory_current != null and .inactive_file != null)
      | . + {ws: (.memory_current - .inactive_file)}] as $mem
  | "# Open documents: \($name)",
    "",
    "Run \($run), namespace \($ns): loadgen open-docs held \($multiple) × the \($m.rows | length) documents of the reading `\($mix)` (its peak: \($m.peak.documents) documents and \($m.peak.sockets) sockets at \($m.peak.at)) open on the copy of Dispatch, a target of \($target) documents. Verdict: \($verdict) (`judge.txt`, `open-docs-judge.json`).",
    "",
    "## The judge",
    "",
    "```",
    ($judge | rtrimstr("\n")),
    "```",
    "",
    "## Open documents against the target",
    "",
    "Measured from \($s.measured.from) to \($s.measured.to), a reading each \($s.cadence_s.documents) s (`series.json`).",
    "",
    "| Reading | Documents of the drive | All documents | Of the target |",
    "| --- | --- | --- | --- |",
    ($s.documents[] | "| \(.at) | \(.drive | n) | \(.all | n) | \(pct(.drive; $target)) |"),
    "",
    "## Each Dispatch process: its peak against its limit",
    "",
    "| Process | Ended | Peak working set (bytes) | Limit (bytes) | Of the limit | At |",
    "| --- | --- | --- | --- | --- | --- |",
    ($s.processes[] | ([.readings[] | select(.working_set != null)] | max_by(.working_set)) as $p
      | "| \(.name) | \(.ended) | \($p.working_set | n) | \(if $p.limit == null then ($p.limit_text // "-") else $p.limit end) | \(pct($p.working_set; $p.limit)) | \($p.at | n) |"),
    "",
    "## The memory of the drive",
    "",
    (if $mem == [] then "The container of the drive gave no good sample (`drive-cgroup.jsonl`)."
      else ($mem | max_by(.ws)) as $p
        | "The container of the drive (`drive-cgroup.jsonl`, \($mem | length) good samples of \($c | length)): peak working set \($p.ws) bytes of its limit of \($p.memory_max // "-") (\(if ($p.memory_max // "" | test("^[0-9]+$")) then pct($p.ws; $p.memory_max | tonumber) else "no limit" end)) at \($p.at)." end),
    "",
    "## The mix held beside the reading",
    "",
    "Each band of the reading `\($mix)`: its documents and sockets, the same × \($multiple), and the documents the drive held in it by their stored size, with the sockets it opened to each (`open-docs.json`).",
    "",
    "| Band | Reading documents | Reading sockets | × \($multiple) documents | × \($multiple) sockets | Held documents | Held sockets |",
    "| --- | --- | --- | --- | --- | --- | --- |",
    ($m.bands[] | . as $b
      | [$held[] | (if $b.by == "size" then .bytes else .sockets end) as $v | select($v != null and ($b | inband($v)))] as $in
      | "| \(.by): \(.label) | \(.documents) | \(.sockets | n) | \(.documents * $multiple) | \(if .sockets == null then "-" else .sockets * $multiple end) | \($in | length) | \($in | map(.sockets) | add // 0) |")'

# drive_report NAME DIR MULTIPLE TARGET: DIR/REPORT.md (DRIVE_REPORT_JQ) from DIR's series.json,
# open-docs.json, drive-cgroup.jsonl, judge.txt and open-docs-judge.json's verdict, and the reading
# file.
drive_report() {
  local name=$1 dir=$2 verdict
  verdict=$(jq -r '.verdict // empty' "$dir/open-docs-judge.json" 2>/dev/null) || verdict=""
  if jq -nr --slurpfile s "$dir/series.json" --slurpfile d "$dir/open-docs.json" --slurpfile m "$DRIVE_MIX" \
    --slurpfile c <(cat -- "$dir/drive-cgroup.jsonl" 2>/dev/null || true) --rawfile judge <(cat -- "$dir/judge.txt" 2>/dev/null || true) \
    --arg name "$name" --arg run "$RUN" --arg ns "$NS" --arg mix "${DRIVE_MIX##*/}" --argjson multiple "$3" --argjson target "$4" \
    --arg verdict "${verdict:-none, open-docs-judge wrote no open-docs-judge.json}" "$DRIVE_REPORT_JQ" >"$dir/REPORT.md.tmp"; then
    mv -- "$dir/REPORT.md.tmp" "$dir/REPORT.md"
  else
    rm -f -- "$dir/REPORT.md.tmp"
    return 1
  fi
}

# drive_verdict NAME DIR GCP MULTIPLE [-from T -to T]: on this pod, loadgen open-docs-series over
# the drive's report DIR/open-docs.json, Dispatch's samples in the run's cgroup.jsonl, the copy's
# access lines in the Cloud Logging of GCP project GCP (this namespace and run) and DIR's two
# container snapshots, over the window given (a load's) or else the drive's own; then loadgen
# open-docs-judge of that series against the target MULTIPLE × the reading's rows, and REPORT.md
# (drive_report), all into DIR. It returns 0 on a pass, 1 on a miss and 2 with no verdict (no
# report, or a series or a judge that failed otherwise), each said.
drive_verdict() {
  local name=$1 dir=$2 gcp=$3 multiple=$4 target rc=0
  shift 4
  drive_rows
  target=$((multiple * DRIVE_ROWS))
  if [ ! -f "$dir/open-docs.json" ]; then
    note "open-docs $name: the drive wrote no report (open-docs.json), so it has no series and no verdict"
    return 2
  fi
  if ! loadgen_local open-docs-series -cgroup "$RUN_DIR/cgroup.jsonl" -role dispatch -drive "$dir/open-docs.json" \
    -project "$gcp" -namespace "$NS" -run "$RUN" -snapshot-before "$dir/containers-before.tsv" \
    -snapshot-after "$dir/containers-after.tsv" "$@" -out "$dir"; then
    note "open-docs $name: loadgen open-docs-series failed (above), so the drive has no series and no verdict"
    return 2
  fi
  loadgen_local open-docs-judge -series "$dir/series.json" -target "$target" -out "$dir" || rc=$?
  drive_report "$name" "$dir" "$multiple" "$target" || note "open-docs $name: writing $dir/REPORT.md failed"
  case $rc in
    0)
      note "open-docs $name: the judge passes the drive against the target $target ($dir/REPORT.md)"
      return 0
      ;;
    1)
      note "open-docs $name: the judge names a miss against the target $target ($dir/judge.txt, $dir/REPORT.md)"
      return 1
      ;;
    *)
      note "open-docs $name: loadgen open-docs-judge ended with exit status $rc, so the drive has no verdict"
      return 2
      ;;
  esac
}

# open_docs_parse: a step's or a replay's --open-docs from OPT into OPEN_DOCS (empty without it),
# refused before anything is touched unless it is a whole number from 1 to 100; with it, the GCP
# project open-docs-series reads into OPEN_DOCS_GCP (gcp_project), refused when there is none.
open_docs_parse() {
  OPEN_DOCS=${OPT[open-docs]:-} OPEN_DOCS_GCP=""
  [ -n "$OPEN_DOCS" ] || return 0
  valid multiple "$OPEN_DOCS" || die "$CMD: --open-docs '$OPEN_DOCS' is not a whole number from 1 to 100"
  OPEN_DOCS_GCP=$(gcp_project) || die_no_gcp_project "$CMD: --open-docs"
}

# drive_beside_start NAME DIR: with --open-docs (OPEN_DOCS), the drive's Job beside the step's
# load, after its reset and before its loadgen run: loadgen open-docs at multiple OPEN_DOCS in
# OPEN_DOCS_PROJECT, warming up for DRIVE_BESIDE_WARMUP and measuring OPEN_DOCS_SECONDS, and the
# wait for its holding line (the warm-up and DRIVE_HOLD_MARGIN_SECONDS). A drive that does not hold
# is ended (drive_finish) and the step fails with kind open_docs, its load never sent.
drive_beside_start() {
  local name=$1 dir=$2 warmup
  [ -n "$OPEN_DOCS" ] || return 0
  warmup=$(duration_seconds "$DRIVE_BESIDE_WARMUP")
  if drive_create "$dir" $((warmup + OPEN_DOCS_SECONDS + DRIVE_DEADLINE_SLACK_SECONDS)) &&
    drive_start "$name" "$OPEN_DOCS" "$OPEN_DOCS_PROJECT" "$DRIVE_BESIDE_WARMUP" "${OPEN_DOCS_SECONDS}s" 1 &&
    drive_wait_holding "$name" $((warmup + DRIVE_HOLD_MARGIN_SECONDS)); then
    return 0
  fi
  [ -z "$DRIVE_DIR" ] || drive_finish "$name" 0 term
  record_failure "$dir" open_docs "" "the open-documents drive did not hold its documents before the load (above; its log is ${dir##*/}/open-docs.log), so the step sent no load"
  return 1
}

# drive_beside_stop NAME: after the step's load, its drive sent SIGTERM (the load has ended: it
# closes its sockets and writes its report), copied back and its Job deleted (drive_finish); a
# drive that did not end with exit status 0 is a step failure of kind open_docs.
drive_beside_stop() {
  local name=$1 dir=$DRIVE_DIR
  [ -n "$dir" ] || return 0
  drive_finish "$name" 0 term
  [ "$DRIVE_RC" = 0 ] || record_failure "$dir" open_docs "" "loadgen open-docs ended with exit status $DRIVE_RC after its SIGTERM (see open-docs.log)"
}

# drive_beside_verdict NAME DIR: with --open-docs, the drive's series over the load's window
# (meta.json window_start and window_end) and the judge's verdict on it, into DIR (drive_verdict).
# A miss, and a series or a judge that gave no verdict, is a step failure of kind open_docs, never
# a silent pass.
drive_beside_verdict() {
  local name=$1 dir=$2 from="" to="" rc=0
  [ -n "$OPEN_DOCS" ] || return 0
  {
    read -r from
    read -r to
  } < <(jq -r '(.window_start // ""), (.window_end // "")' "$dir/meta.json" 2>/dev/null) || true
  if ! valid rfc3339 "$from" || ! valid rfc3339 "$to"; then
    record_failure "$dir" open_docs "" "meta.json holds no RFC 3339 window_start and window_end, so the drive's series has no measured window and no verdict"
    return 0
  fi
  drive_verdict "$name" "$dir" "$OPEN_DOCS_GCP" "$OPEN_DOCS" -from "$from" -to "$to" || rc=$?
  case $rc in
    0) ;;
    1) record_failure "$dir" open_docs "" "loadgen open-docs-judge names a miss of the drive beside the load (judge.txt, REPORT.md)" ;;
    *) record_failure "$dir" open_docs "" "the drive beside the load has no verdict: its report, its series or its judge failed (above)" ;;
  esac
}

# open_docs_run NAME MULTIPLE WARMUP DURATION RATE: open-docs (see the header), into steps/NAME.
# It returns the judge's status, 0 on a pass and 1 on a miss, and dies when there is no verdict.
open_docs_run() {
  local name=$1 multiple=$2 warmup=$3 duration=$4 rate=$5 dir=$RUN_DIR/steps/$1 gcp seconds wait_s verdict=0
  [ ! -e "$dir" ] || die "$dir exists: name another step, or remove it"
  [ -f "$RUN_DIR/seed.json" ] || die "no $RUN_DIR/seed.json: cluster.sh seed first (the drive seeds its issues into the seed's project $DRIVE_PROJECT)"
  gcp=$(gcp_project) || die_no_gcp_project open-docs
  seconds=$(($(duration_seconds "$warmup") + $(duration_seconds "$duration") + DRIVE_DEADLINE_SLACK_SECONDS))
  ensure_daemons
  mkdir -p -- "$dir" "$RUN_DIR/phases"
  printf '%s\n' "$name" >>"$RUN_DIR/phases/open-docs"
  drive_rows
  note "open-docs $name: the drive alone at multiple $multiple, the target $((multiple * DRIVE_ROWS)) documents, in project $DRIVE_PROJECT"
  reset_copy "$dir/reset.json"
  container_snapshot "$dir/containers-before.tsv"
  trap drive_at_exit EXIT
  drive_create "$dir" "$seconds" || die "open-docs $name: the drive's Job did not start (above)"
  drive_start "$name" "$multiple" "$DRIVE_PROJECT" "$warmup" "$duration" "$rate" || die "open-docs $name: the drive did not start (above)"
  wait_s=$((DRIVE_ENDS_AT - $(now) - DRIVE_STOP_GRACE_SECONDS - 60))
  ((wait_s > 0)) || wait_s=0
  drive_finish "$name" "$wait_s"
  [ -z "$DRIVE_TERMED" ] ||
    record_failure "$dir" open_docs "" "loadgen open-docs recorded no exit status within $wait_s s, so it was sent SIGTERM, which can end its hold inside its measured window (see open-docs.log)"
  [ "$DRIVE_RC" = 0 ] || record_failure "$dir" open_docs "" "loadgen open-docs ended with exit status $DRIVE_RC (see open-docs.log)"
  container_snapshot "$dir/containers-after.tsv"
  crash_check "$dir/containers-before.tsv" "$dir/containers-after.tsv" "$dir"
  drive_verdict "$name" "$dir" "$gcp" "$multiple" || verdict=$?
  ((verdict != 2)) || die "open-docs $name: the drive has no verdict (above); its files are in $dir"
  return "$verdict"
}

# ---- steps ----------------------------------------------------------------------------------------

# The jq program that turns the run's pods into one line per sampled container: role, pod,
# container, restartCount, lastState.terminated.reason.
# shellcheck disable=SC2016 # $m, $r, $role and $role_label are jq's variables
SNAPSHOT_JQ='.items[] | select(.metadata.deletionTimestamp == null) | .metadata as $m
  | ($m.labels[$role_label] // "") as $r | .status.containerStatuses[]?
  | (if $r == "dispatch" and .name == "envoy-dispatch" then "dispatch"
     elif $r == "dispatch" and .name == "pprof" then "pprof"
     elif $r == "postgres" and .name == "postgres" then "postgres"
     elif $r == "nats" and .name == "nats" then $m.name
     elif $r == "listener" and .name == "envoy-listener" then "listener"
     elif $r == "runner" and .name == "runner" then "runner"
     else empty end) as $role
  | [$role, $m.name, .name, (.restartCount | tostring), (.lastState.terminated.reason // "-")] | @tsv'

# container_snapshot FILE: every sampled container's restart record, one line each. The pods it
# lists stay in COPY_PODS for write_copy_meta and save_pod_logs.
container_snapshot() {
  COPY_PODS=$(kube get pods -l "$RUN_LABEL=$RUN" -o json) || die "kubectl could not list the copy's pods"
  jq -r --arg role_label "$ROLE_LABEL" "$SNAPSHOT_JQ" <<<"$COPY_PODS" | sort >"$1"
}

# record_failure DIR KIND ROLE DETAIL: one reason in DIR/step-failed.json, in cgroup.go's shape
# ({"reasons": [{kind, role, detail}]}), keeping every reason and key the file holds.
record_failure() {
  local dir=$1 f=$1/step-failed.json tmp
  tmp=$(mktemp "$dir/.step-failed.XXXXXX")
  if [ -f "$f" ]; then
    jq --arg k "$2" --arg r "$3" --arg d "$4" \
      '.reasons = ((.reasons // []) + [{kind: $k} + (if $r == "" then {} else {role: $r} end) + {detail: $d}])' "$f" >"$tmp"
  else
    jq -n --arg k "$2" --arg r "$3" --arg d "$4" '{reasons: [{kind: $k} + (if $r == "" then {} else {role: $r} end) + {detail: $d}]}' >"$tmp"
  fi
  mv -- "$tmp" "$f"
  note "step ${dir##*/} failed: $2${3:+ of $3}: $4"
}

# crash_check BEFORE AFTER DIR: a sampled container that restarted between the two snapshots (its
# restartCount rose, its pod was replaced, or its role has no pod after) is a restart reason.
crash_check() {
  local before=$1 after=$2 dir=$3 role pod ctr n reason now
  local -A apod=() arest=() areason=()
  while IFS=$'\t' read -r role pod ctr n reason; do
    apod[$role]=$pod arest[$role]=$n areason[$role]=$reason
  done <"$after"
  while IFS=$'\t' read -r role pod ctr n reason; do
    if [ -z "${apod[$role]:-}" ]; then
      record_failure "$dir" restart "$role" "container $ctr of pod $pod: the role has no running pod after the step"
    elif [ "${apod[$role]}" != "$pod" ]; then
      record_failure "$dir" restart "$role" "pod $pod was replaced by ${apod[$role]} during the step (container $ctr, lastState.terminated.reason ${areason[$role]})"
    elif now=${arest[$role]} && ((now > n)); then
      record_failure "$dir" restart "$role" "container $ctr of pod $pod restarted during the step: restartCount $n -> ${arest[$role]}, lastState.terminated.reason ${areason[$role]}"
    fi
  done <"$before"
}

cpu_model() {
  kube_read exec "$1" -c "$2" -- grep -m1 '^model name' /proc/cpuinfo | sed 's/^model name[[:space:]]*:[[:space:]]*//' || echo unknown
}

# save_pg_settings FILE: SHOW ALL of the copy's Postgres.
save_pg_settings() { psql_at postgres 'show all' >"$1" || die "SHOW ALL failed in the copy's Postgres"; }

# write_copy_meta FILE DIR PHASE READS_ONLY: loadgen run's -copy-meta object (recorded under
# meta.json copy): the step's phase and whether it sends reads alone, which say what the run did,
# so that loadgen curves places the step by the run and not by its name (curves.go, classify);
# the images, Postgres's version and the sha256 of its SHOW ALL (DIR/postgres-settings.txt), the
# node CPU model in the Dispatch and Postgres containers, the namespace, the run id and each copy
# pod's resources as the live pods have them (COPY_PODS, container_snapshot's listing).
write_copy_meta() {
  local file=$1 dir=$2 phase=$3 reads=$4 version sha dpod cpu_d cpu_p pods
  [ "$reads" = true ] || [ "$reads" = false ] || die "write_copy_meta: reads_only '$reads' is not true or false"
  version=$(psql_at postgres 'select version()') || die "select version() failed in the copy's Postgres"
  save_pg_settings "$dir/postgres-settings.txt"
  sha=$(sha256_of "$dir/postgres-settings.txt")
  dpod=$(running_pod "$COPY_PODS" dispatch)
  [ -n "$dpod" ] || die "no running Dispatch pod for the copy meta"
  cpu_d=$(cpu_model "$dpod" envoy-dispatch)
  cpu_p=$(cpu_model postgres-0 postgres)
  pods=$(jq -c '[.items[] | select(.metadata.deletionTimestamp == null)
    | {pod: .metadata.name, node: .spec.nodeName, containers: [.spec.containers[] | {name, image, resources}]}]' <<<"$COPY_PODS")
  jq --arg version "$version" --arg sha "$sha" --arg cpu_d "$cpu_d" --arg cpu_p "$cpu_p" --argjson pods "$pods" \
    --arg phase "$phase" --argjson reads "$reads" \
    '{namespace, run_id: .run, phase: $phase, reads_only: $reads, dispatch_commit, production_repo, pg_major, images,
      postgres: {version: $version, settings_sha256: $sha, settings_file: "postgres-settings.txt", tier: .postgres.tier, cpu: .postgres.cpu, memory: .postgres.memory, volume: .postgres.volume, settings: .postgres.settings},
      node_cpu_model: {dispatch: $cpu_d, postgres: $cpu_p}, pods: $pods}' "$STATE" >"$file"
}

# save_pod_logs DIR SINCE: the copy's logs since the step's start, into DIR, fetched at once; the
# Dispatch and listener pods are COPY_PODS's.
save_pod_logs() {
  local dir=$1 since=$2 pod i pids=()
  pod=$(running_pod "$COPY_PODS" dispatch)
  if [ -n "$pod" ]; then
    kube logs "$pod" -c envoy-dispatch --since-time="$since" >"$dir/dispatch.log" 2>&1 &
    pids+=($!)
  fi
  pod=$(running_pod "$COPY_PODS" listener)
  if [ -n "$pod" ]; then
    kube logs "$pod" -c envoy-listener --since-time="$since" >"$dir/listener.log" 2>&1 &
    pids+=($!)
  fi
  kube logs postgres-0 -c postgres --since-time="$since" >"$dir/postgres.log" 2>&1 &
  pids+=($!)
  for i in 0 1 2; do
    kube logs "nats-$i" -c nats --since-time="$since" >"$dir/nats-$i.log" 2>&1 &
    pids+=($!)
  done
  # These fetches alone: this shell may also be the parent of the heartbeat and sampler daemons.
  wait "${pids[@]}" || true
}

# run_step NAME FACTOR DURATION READS_ONLY PHASE [SCHEDULE]: one step (see the header), into
# steps/NAME; with --typing (TYPING), browser typing into typing_plan_step's documents, the ones its
# own loadgen run plans the most versions for; with --open-docs (OPEN_DOCS), the open-documents
# drive beside its load, in DRIVE_PROJECT. With SCHEDULE (loadgen run -schedule), DURATION is
# ignored: the window is the schedule's total.
run_step() {
  local name=$1 factor=$2 duration=$3 reads=$4 phase=$5 schedule=${6:-}
  local scheduled=()
  if [ -n "$schedule" ]; then
    [[ $schedule =~ ^[0-9]+(\.[0-9]+)?x:[1-9][0-9]*(s|m|h)(,[0-9]+(\.[0-9]+)?x:[1-9][0-9]*(s|m|h))*$ ]] ||
      die "--schedule '$schedule' is not <factor>x:<duration>,... with whole s, m or h durations"
    local segment total=0
    for segment in ${schedule//,/ }; do
      total=$((total + $(duration_seconds "${segment#*:}")))
    done
    duration=${total}s
    scheduled=(-schedule "$schedule")
  fi
  valid step "$name" || die "step name '$name' may hold only letters, digits, '.', '_' and '-'"
  if ! valid factor "$factor" || ! awk -v f="$factor" 'BEGIN { exit !(f > 0) }'; then
    die "factor '$factor' is not a number above 0"
  fi
  valid duration "$duration" || die "--duration '$duration' is not a whole number of s, m or h"
  local dir=$RUN_DIR/steps/$name
  [ ! -e "$dir" ] || die "$dir exists: name another step, or remove it"
  [ -f "$RUN_DIR/seed.json" ] || die "no $RUN_DIR/seed.json: cluster.sh seed first"
  ensure_daemons
  local events requests sessions rng_seed=1 warmup=30s
  events=$(awk -v f="$factor" 'BEGIN { printf "%g", 4 * f }')
  requests=$(awk -v f="$factor" 'BEGIN { printf "%g", 60 * f }')
  sessions=$(loadgen_local series-sessions "$factor") || die "loadgen series-sessions $factor failed"
  [ "$reads" = true ] && events=0
  if [ -n "$TYPING" ]; then
    [ "$events" != 0 ] ||
      die "step $name: --typing with --reads-only has no agent write to choose the typed documents by; run it without --reads-only"
    typing_plan_step "$name" "$RUN_DIR/seed.json" "$sessions" "$TYPING_DOCS" "$events" "$warmup" "$duration" "$rng_seed" "${scheduled[@]}"
    typing_chosen "$name"
  fi
  mkdir -p -- "$dir" "$RUN_DIR/phases"
  printf '%s\n' "$name" >>"$RUN_DIR/phases/$phase"
  note "step $name: factor $factor, $events events/s, $sessions sessions, $requests requests/s, window $duration"

  reset_copy "$dir/reset.json"
  container_snapshot "$dir/containers-before.tsv"
  write_copy_meta "$dir/copy-meta.json" "$dir" "$phase" "$reads"
  put_loadgen
  runner_has "$RUN_DIR/seed.json" /work/seed.json -f || runner_put "$RUN_DIR/seed.json" /work/seed.json
  runner_exec mkdir -p /work/meta /work/steps "$TYPING_DIR" || die "mkdir in the runner failed"
  runner_put "$dir/copy-meta.json" "/work/meta/$name.json"

  endpoints "step-$name"
  local step_seconds=$((30 + $(duration_seconds "$duration") + 20))
  # A drive beside the load (--open-docs) holds through the load's warm-up (30 s), window and grace
  # (20 s), and DRIVE_BESIDE_EXTRA_SECONDS more.
  OPEN_DOCS_PROJECT=$DRIVE_PROJECT OPEN_DOCS_SECONDS=$((step_seconds + DRIVE_BESIDE_EXTRA_SECONDS))
  # -heap-samples: the step's heap-live series, which CURVES.md and TREND.md show. A step measures
  # the copy's capacity, not one build's CPU against another's, so the heap profile Dispatch
  # writes every 15 s is worth its cost here; a replay, which is compared on Dispatch's CPU, runs
  # without it (run_replay).
  run_in_runner "$name" "$dir" "step-$name" $((step_seconds + RUNNER_RUN_SLACK_SECONDS)) \
    /work/loadgen run -allow-foreign -name "$name" -out "/work/steps/$name" \
    -seed /work/seed.json -copy-meta "/work/meta/$name.json" -build-commit "$(state .dispatch_commit)" \
    -events "$events" -sessions "$sessions" -requests "$requests" -duration "$duration" \
    -warmup "$warmup" -grace 20s -rng-seed "$rng_seed" -heap-samples "${scheduled[@]}" "${ENDPOINTS[@]}"
  note "step $name done: $dir"
}

# runner_step_remove NAME: the step's directory and its copy-meta file removed from the runner,
# so the runner's disk holds only the steps still to come. It goes through runner_exec, so a copy
# the lock no longer gives this run keeps everything, and it returns 1 when nothing was removed,
# so its caller records where the files are instead of claiming they are gone.
runner_step_remove() {
  local name=$1 src="/work/steps/$1"
  runner_exec rm -rf "$src" "/work/meta/$name.json" || {
    note "step $name: removing the step's files from the runner failed; they stay at $src"
    return 1
  }
}

# runner_heap_note NAME DIR TEXT: TEXT as a note of step NAME, and the same words in
# DIR/heap-missing.txt. The step is a whole one without its heap profile, so it holds no
# step-failed.json and nothing in it would otherwise say why heap.txt is not there: the marker
# file says it, beside the files it belongs to and inside collect's tar of the step.
runner_heap_note() {
  note "step $1: $3"
  printf '%s\n' "$3" >"$2/heap-missing.txt"
}

# runner_copy_back NAME DIR: the runner's /work/steps/NAME into DIR, in two gzip-compressed
# streams: every file but heap.txt first, then heap.txt alone. With typing at 10x, heap.txt (the
# step-end heap profile in text form) passed 1 GB, and one uncompressed tar stream of it through
# kubectl exec ended early ("Unexpected EOF in archive", run lt-20261029t115927-655c, r16-typing),
# which lost meta.json and summary.json with it. Each stream is tried twice.
#
# It returns 1 only when the first stream failed: the step's files are missing here, and the
# caller records the step as failed (kind copy_back), the runner keeping everything. Every other
# path returns 0, the step being whole here, and clears the runner itself: with heap.txt back (or
# none there), the step's directory and its copy-meta file go; with the existence check failed,
# nothing goes, since the heap.txt that may be there would go with it; with both tries of an
# existing heap.txt failed, everything but that heap.txt goes. Each of those two leaves the step a
# complete one that lacks its heap profile, in a note and in DIR/heap-missing.txt. That marker is
# written after the removal it describes and from its result, never before it: it is collected
# with the step, so a removal that failed must read as files that stayed in the runner.
#
# The first stream is extracted into a scratch directory beside DIR and its files are moved into
# DIR only once the stream ended cleanly, so a stream cut mid-file never leaves a truncated
# summary.json in DIR for loadgen curves and tables to read; heap.txt lands the same way, through
# heap.txt.part.
runner_copy_back() {
  local name=$1 dir=$2 src="/work/steps/$1" try scratch copied has got kept
  for try in 1 2; do
    scratch=$(mktemp -d "$dir/.copy-back.XXXXXX") || return 1
    copied=no
    if kube exec runner -c runner -- tar -C "$src" --exclude=./heap.txt -czf - . | tar -C "$scratch" -xzf - &&
      find "$scratch" -mindepth 1 -maxdepth 1 -exec mv -f -t "$dir" -- {} +; then
      copied=yes
    fi
    rm -rf -- "$scratch"
    [ "$copied" = no ] || break
    ((try < 2)) || return 1
    note "step $name: copying $src back failed (try $try of 2); retrying"
  done
  # shellcheck disable=SC2016 # expanded by the runner's sh
  has=$(kube_read exec runner -c runner -- sh -c 'if test -f "$1"; then echo yes; else echo no; fi' sh "$src/heap.txt") || {
    runner_heap_note "$name" "$dir" "could not read whether $src/heap.txt exists; the rest of the step is here, and codepaths shows - for the MemStats rows. Nothing of the step was removed from the runner."
    return 0
  }
  if [ "$has" = yes ]; then
    got=no
    for try in 1 2; do
      if kube exec runner -c runner -- gzip -1 -c "$src/heap.txt" | gzip -d >"$dir/heap.txt.part" &&
        mv -- "$dir/heap.txt.part" "$dir/heap.txt"; then
        got=yes
        break
      fi
      rm -f -- "$dir/heap.txt.part"
      note "step $name: copying $src/heap.txt back failed (try $try of 2)"
    done
    if [ "$got" = no ]; then
      kept="heap.txt (the step-end heap profile in text) was not copied back; it stays in the runner at $src/heap.txt; every other file of the step is here"
      # Everything of the step but that heap.txt, which the find keeps: the one removal that is
      # not runner_step_remove's, and the only caller that needs one.
      # shellcheck disable=SC2016 # expanded by the runner's sh
      if runner_exec sh -c 'rm -f "/work/meta/$1.json" &&
        find "/work/steps/$1" -mindepth 1 -maxdepth 1 ! -name heap.txt -exec rm -rf -- {} +' sh "$name"; then
        runner_heap_note "$name" "$dir" "$kept and was removed from the runner, and codepaths shows - for the MemStats rows."
      else
        runner_heap_note "$name" "$dir" "$kept; removing them from the runner failed, so they stay at $src, and codepaths shows - for the MemStats rows."
      fi
      return 0
    fi
  fi
  runner_step_remove "$name" || true
  return 0
}

# step_at_exit: the EXIT trap run_in_runner sets before the step's load: the step's disk watcher
# ended, its browser typing stopped and its open-documents drive ended, so none outlives the step
# that started it.
step_at_exit() {
  pg_disk_watch_stop
  typing_stop_at_exit
  drive_at_exit
}

# run_in_runner NAME DIR JOB SECONDS CMD...: a step's loadgen run CMD as the runner job JOB (at
# most SECONDS), given the copy's credentials in the runner for as long as it runs (runner_start
# -c, into the JOB_SECRETS the caller's endpoints JOB gave CMD's flags), with the Postgres data
# volume read before the load and refusing it with too little free space (pg_disk_low: the step
# fails with kind pg_disk and sends nothing), a watcher reading it while the load runs
# (pg_disk_watch, which this shell's pid and start time end when this shell is killed outright),
# Postgres's write-out counters before and after it
# (pg-stats-before.json, pg-stats-after.json) and, with --typing, browser typing from just before
# it (typing_start) until the stored-order command ends (typing_stop, and at the latest when the
# step ends); with --open-docs, the open-documents drive from before it, holding its documents
# before the load starts (drive_beside_start, which fails the step with no load sent when the
# drive does not), until the load has ended (drive_beside_stop); then the
# after-work of every step: DIR/pg-disk.json, /work/steps/NAME copied back into DIR (and cleared
# in the runner by the copy back itself; one that failed is a step failure, kind copy_back, and
# leaves the files in the runner, while a heap.txt that alone did not come back is a note and
# DIR/heap-missing.txt, not a failure: the step is whole without it), the crash
# check, the container logs, a non-zero exit recorded, the stored-order check while Dispatch still
# runs (one that dies leaves the step going), the drive's verdict (drive_beside_verdict),
# cgroup-merge and tables.
run_in_runner() {
  local name=$1 dir=$2 job=$3 seconds=$4 started rc readings=$2/.pg-disk.jsonl
  local shell_pid=$BASHPID shell_start
  shell_start=$(proc_start "$shell_pid")
  shift 4
  trap step_at_exit EXIT
  pg_disk_sample "$readings" || true
  if pg_disk_low; then
    record_failure "$dir" pg_disk postgres "$(pg_disk_detail); the step sent no load, so Postgres keeps the room it has left"
    pg_disk_write "$dir" "$readings"
    return 1
  fi
  pg_stats "$dir/pg-stats-before.json"
  started=$(utc_now)
  drive_beside_start "$name" "$dir" || {
    pg_disk_write "$dir" "$readings"
    return 1
  }
  typing_start "$name" "$dir" "$seconds"
  runner_start -c "$JOB_SECRETS" "$job" "$@"
  pg_disk_watch "$name" "$dir" "$job" "$readings" "$shell_pid" "$shell_start" &
  PG_DISK_WATCHER=$! PG_DISK_WATCH_STEP=$name
  rc=$(runner_wait "$job" "$seconds" "$dir" "$shell_pid" "$shell_start")
  pg_disk_watch_stop
  drive_beside_stop "$name"
  pg_disk_sample "$readings" || true
  pg_disk_write "$dir" "$readings"
  pg_stats "$dir/pg-stats-after.json"
  [ ! -f "$dir/$job.log" ] || mv -- "$dir/$job.log" "$dir/loadgen.out"
  runner_copy_back "$name" "$dir" ||
    record_failure "$dir" copy_back "" "copying /work/steps/$name back from the runner failed, so the step's files are missing here; they stay in the runner at /work/steps/$name"

  container_snapshot "$dir/containers-after.tsv"
  crash_check "$dir/containers-before.tsv" "$dir/containers-after.tsv" "$dir"
  save_pod_logs "$dir" "$started"
  [ "$rc" = 0 ] || record_failure "$dir" loadgen_exit "" "loadgen run ended with exit status $rc (see run.log and loadgen.out)"
  go_on "step $name: the stored-order check" stored_order_check "$name" "$dir"
  go_on "step $name: stopping browser typing" typing_stop "$name" "$dir"
  go_on "step $name: the open-documents drive's verdict" drive_beside_verdict "$name" "$dir"
  loadgen_local cgroup-merge "$dir" "$RUN_DIR/cgroup.jsonl" || note "step $name: loadgen cgroup-merge failed"
  loadgen_local tables "$dir" || note "step $name: loadgen tables failed"
}

# isolated CMD...: CMD in a subshell with errexit in force, its exit status in ISOLATED_RC. A
# subshell called in an `||` or `if` context runs with errexit off, so this one is not.
isolated() {
  set +e
  (
    set -e
    "$@"
  )
  ISOLATED_RC=$?
  set -e
}

# go_on WHAT CMD...: CMD isolated, so that a CMD that dies leaves the run going, and a note naming
# WHAT when it does.
go_on() {
  local what=$1
  shift
  isolated "$@"
  ((ISOLATED_RC == 0)) || note "$what did not complete (exit $ISOLATED_RC); the run goes on"
}

# run_step_logged ARGS: run_step, so that a step that dies leaves the run going.
run_step_logged() { go_on "step $1" run_step "$@"; }

run_series() {
  local duration=$1 f
  for f in 1 2 3 5 7 10; do
    run_step_logged "${f}x" "$f" "$duration" false series
  done
  run_step_logged 10x-reads 10 "$duration" true series
}

# phase_dirs PHASE...: the step directories that the phases' lists (phases/<phase>) name and that
# exist, into DIRS.
phase_dirs() {
  local p name
  DIRS=()
  for p in "$@"; do
    [ -f "$RUN_DIR/phases/$p" ] || continue
    while read -r name; do
      if [ -d "$RUN_DIR/steps/$name" ]; then DIRS+=("$RUN_DIR/steps/$name"); fi
    done <"$RUN_DIR/phases/$p"
  done
}

# steps_in_run_order: every step directory of the run, in the order the steps ran, into DIRS: by
# meta.json's start, else by reset.json's started (a step whose loadgen run wrote no meta.json);
# a directory with neither goes last.
steps_in_run_order() {
  local d key
  DIRS=()
  while IFS=$'\t' read -r key d; do
    DIRS+=("$d")
  done < <(
    for d in "$RUN_DIR"/steps/*/; do
      [ -d "$d" ] || continue
      d=${d%/}
      key=$(jq -r '.start // empty' "$d/meta.json" 2>/dev/null || true)
      [ -n "$key" ] || key=$(jq -r '.started // empty' "$d/reset.json" 2>/dev/null || true)
      printf '%s\t%s\n' "${key:-~}" "$d"
    done | sort
  )
}

# refine_run DURATION: the refinement, after the grid and the control. loadgen curves over
# the steps of the phases series and refinement writes KNEES.md and refine.txt into <run>/curves:
# one factor per knee whose bracket it can still narrow, at most two refinement steps per knee.
# Each factor F runs as step <F>x for DURATION, then curves again, until refine.txt is empty.
refine_run() {
  local duration=$1 f factors=()
  while :; do
    phase_dirs series refinement
    ((${#DIRS[@]})) || die "refinement: no step of the series has a directory, so there is nothing to refine"
    loadgen_local curves -out "$RUN_DIR/curves" "${DIRS[@]}" || die "refinement: loadgen curves failed"
    [ -f "$RUN_DIR/curves/refine.txt" ] || die "refinement: loadgen curves wrote no $RUN_DIR/curves/refine.txt"
    mapfile -t factors < <(grep -v '^[[:space:]]*$' "$RUN_DIR/curves/refine.txt")
    ((${#factors[@]})) || break
    note "refinement: refine.txt names the factors ${factors[*]}"
    for f in "${factors[@]}"; do
      valid factor "$f" || die "refinement: refine.txt line '$f' is not a factor"
      # A factor that comes back, or a step that leaves no directory, would loop for ever.
      [ ! -e "$RUN_DIR/steps/${f}x" ] || die "refinement: refine.txt names factor $f again, but step ${f}x has run; stopping"
      run_step_logged "${f}x" "$f" "$duration" false refinement
      [ -d "$RUN_DIR/steps/${f}x" ] || die "refinement: step ${f}x did not start; stopping"
    done
  done
  phase_dirs refinement
  note "refinement done: refine.txt is empty; refinement steps run: ${#DIRS[@]}; $RUN_DIR/curves/KNEES.md names the knees"
}

# resize_postgres CPU GI: the Postgres StatefulSet at the tier of CPU and GI (resources and
# settings), restarted on the same PVC, whose size (up --pg-volume) the new tier keeps; cpu.max
# must then read CPU × 100000 per 100000.
resize_postgres() {
  local cpu=$1 gi=$2 tier got want
  tier=$(pg_tier "$cpu" "$gi")
  # shellcheck disable=SC2016 # $tier is jq's variable
  state_set '.postgres = $tier + {volume: .postgres.volume}' --argjson tier "$tier"
  # Dispatch and the listener hold Postgres connections; the next step's reset starts both again.
  stop_copy
  apply_manifest postgres.yaml
  kube_for 960 rollout status statefulset/postgres --timeout=900s >/dev/null ||
    die "the Postgres StatefulSet did not roll out within 15 min"
  kube_for 960 wait --for=condition=Ready pod/postgres-0 --timeout=900s >/dev/null ||
    die "postgres-0 was not ready within 15 min"
  want="$((cpu * 100000)) 100000"
  got=$(kube_read exec postgres-0 -c postgres -- cat /sys/fs/cgroup/cpu.max) || die "reading postgres-0's cpu.max failed"
  [ "$got" = "$want" ] || die "postgres-0's cpu.max reads '$got', not '$want'"
  save_pg_settings "$RUN_DIR/postgres-settings.txt"
  note "Postgres at $(state .postgres.tier): cpu.max $got; SHOW ALL in $RUN_DIR/postgres-settings.txt"
}

# ---- the replay -----------------------------------------------------------------------------------

# replay_manifest_valid MANIFEST: refuse a file that is not a schema 1 replay manifest.
replay_manifest_valid() {
  [ -f "$1" ] || die "no replay manifest at $1"
  [ "$(jq -r .schema "$1" 2>/dev/null)" = 1 ] || die "$1 is not a schema 1 replay manifest"
}

# replay_seed_refusal MANIFEST: why the manifest's seed may not be prepared, nothing when it may:
# no seed (INFRA-639's seed is not uploaded yet), or a seed check that failed. INFRA-514's architect
# requires check.passed true, version_size_mismatches 0 (each synthetic version's byte delta is the
# real version's size change) and anchors_outside_logged_block 0 (each anchor sits in its logged
# block, or the bundle counts it under the stated rule for a block that no longer exists).
replay_seed_refusal() {
  if [ "$(jq '.seed == null' "$1")" = true ]; then
    printf "the manifest %s names no seed (seed is null): INFRA-639's seed is not uploaded yet\n" "${1##*/}"
    return 0
  fi
  jq -r '.seed.check as $c | if ($c | type) != "object" then "the manifest'"'"'s seed has no check"
    else [(if $c.passed != true then "check.passed is \($c.passed)" else empty end),
      (if $c.version_size_mismatches != 0 then "version_size_mismatches is \($c.version_size_mismatches)" else empty end),
      (if $c.anchors_outside_logged_block != 0 then "anchors_outside_logged_block is \($c.anchors_outside_logged_block)" else empty end)]
      | if length == 0 then empty else "the seed check failed: \(join(", "))" end end' "$1"
}

# replay_checksum DB: loadgen replay-checksum of the copy's database DB (its line of JSON), from
# the runner, which needs its loadgen (put_loadgen). It runs in the foreground, its credentials
# written from the exec's standard input into a directory of its own (endpoints,
# RUNNER_CREDENTIALS), which the runner's sh removes once loadgen has ended, or on a HUP, INT or
# TERM of that sh (RUNNER_SECRETS_CLEANUP). Writing them is a write into the runner, so it goes
# through runner_exec, and a runner the lock gives another run gets none.
replay_checksum() {
  local out input
  input=$(credentials) || return 1
  endpoints replay-checksum
  # shellcheck disable=SC2016 # expanded by the runner's sh
  out=$(runner_exec -t 1800 -i sh -c 'secrets=$1; shift; '"$RUNNER_CREDENTIALS"'; '"$RUNNER_SECRETS_CLEANUP"'"$@"' \
    sh "$JOB_SECRETS" /work/loadgen replay-checksum -allow-foreign "${ENDPOINTS[@]}" -db "$1" <<<"$input") || return 1
  jq -ce . <<<"$out"
}

# The jq program over cgroup.jsonl lines: Dispatch's cores over the newest span of at least 30 s
# between two good reads of pod $pod taken at or after $since (epoch seconds), with no restart
# (usage going down) in it; nothing while there is no such span.
# shellcheck disable=SC2016 # jq's variables
QUIET_JQ='def secs: (sub("\\.[0-9]+Z$"; "Z") | fromdateiso8601) + ((capture("\\.(?<f>[0-9]+)Z$").f // "0") | "0." + . | tonumber);
  [inputs | fromjson? | select(.role == "dispatch" and .pod == $pod and .error == "" and .usage_usec != null)
    | {t: (.at | secs), u: .usage_usec} | select(.t >= $since)] | sort_by(.t)
  | (last // empty) as $l | (map(select(.t <= $l.t - 30)) | last // empty) as $f
  | map(select(.t >= $f.t)) as $s
  | if any(range(1; $s | length); $s[.].u < $s[. - 1].u) then empty else ($l.u - $f.u) / 1e6 / ($l.t - $f.t) end'

# wait_dispatch_quiet: until the sampler's reads of Dispatch's container (cgroup.jsonl) give below
# 0.05 cores over 30 s, at most 900 s; the seconds it took go into QUIET_SECONDS.
wait_dispatch_quiet() {
  local since=$EPOCHSECONDS pod cores=""
  local deadline=$((since + 900)) logged=$since
  pod=$(find_pod dispatch) || die "kubectl could not list the Dispatch pod"
  [ -n "$pod" ] || die "no running Dispatch pod for the quiet check"
  note "waiting for Dispatch ($pod) to idle below 0.05 cores over 30 s in the sampler's cgroup reads"
  while :; do
    cores=$(tail -n 2000 -- "$RUN_DIR/cgroup.jsonl" 2>/dev/null | jq -nRr --arg pod "$pod" --argjson since "$since" "$QUIET_JQ") || cores=""
    if [ -n "$cores" ] && awk -v c="$cores" 'BEGIN { exit !(c < 0.05) }'; then break; fi
    ((EPOCHSECONDS < deadline)) || die "Dispatch did not idle below 0.05 cores over 30 s within 900 s (last: ${cores:-no 30 s span of good reads})"
    if ((EPOCHSECONDS - logged >= 30)); then
      note "Dispatch: ${cores:-no 30 s span of good reads yet} cores over the last 30 s; waiting"
      logged=$EPOCHSECONDS
    fi
    sleep 5
  done
  QUIET_SECONDS=$((EPOCHSECONDS - since))
  note "Dispatch is quiet: $cores cores over 30 s, after $QUIET_SECONDS s"
}

# wait_block_index DB: until the block-index backfill tables that DB has are empty
# (document_block_versions with a null version, block_grammar_owed), at most 3600 s.
wait_block_index() {
  local db=$1 parts=() sql pending started=$EPOCHSECONDS logged=$EPOCHSECONDS
  if pg_has_table "$db" document_block_versions; then parts+=("(select count(*) from document_block_versions where version is null)"); fi
  if pg_has_table "$db" block_grammar_owed; then parts+=("(select count(*) from block_grammar_owed)"); fi
  if ((${#parts[@]} == 0)); then
    note "database $db has no block-index backfill tables"
    return 0
  fi
  sql="select $(
    IFS=+
    printf '%s' "${parts[*]}"
  )"
  note "waiting for Dispatch's block-index backfill in $db (at most 3600 s)"
  while :; do
    pending=$(psql_at "$db" "$sql") || die "counting the block-index entries owed in $db failed"
    [ "$pending" != 0 ] || break
    ((EPOCHSECONDS - started < 3600)) || die "Dispatch still owes $pending block-index entries after 3600 s"
    if ((EPOCHSECONDS - logged >= 30)); then
      note "block-index backfill: $pending entries owed after $((EPOCHSECONDS - started)) s"
      logged=$EPOCHSECONDS
    fi
    sleep 2
  done
  note "block-index backfill done after $((EPOCHSECONDS - started)) s"
}

# replay_prepare_start_dispatch SECONDS: scale Dispatch to 1 on the restored replay seed and wait
# for its rollout within SECONDS. A replay seed at migration 114 whose project names no
# default_assignee makes migration 20261111210103_projects_default_assignee_not_null refuse once
# migration 0116_project_default_assignee adds the column. While waiting for the rollout, once the
# column exists and any project's default_assignee is null, apply that migration's own repair once
# (naming the projects and the login) and delete the crash-looping pod so it starts again at once,
# then wait for the rollout within the remaining bound. A seed with no people row dies naming the
# migration's message.
replay_prepare_start_dispatch() {
  local seconds=$1 deadline col missing login rem
  copy_is_ours "deployment dispatch" ||
    die "refusing to scale deployment dispatch to 1 in $NS: the lock does not give this run that deployment (above), and scaling it would start or stop another run's copy under it"
  kube scale deployment dispatch --replicas 1 >/dev/null || die "kubectl could not scale deployment dispatch to 1"
  deadline=$(($(now) + seconds))
  while :; do
    if kube rollout status deployment/dispatch --timeout=5s >/dev/null 2>&1; then
      return 0
    fi
    col=$(psql_at dispatch "select 1 from information_schema.columns where table_schema = 'public' and table_name = 'projects' and column_name = 'default_assignee'" 2>/dev/null) || col=""
    if [ "$col" = 1 ]; then
      missing=$(psql_at dispatch "select string_agg(key, ', ' order by key) from projects where default_assignee is null" 2>/dev/null) || missing=""
      if [ -n "$missing" ]; then
        login=$(psql_at dispatch "select lower(email) from people order by email limit 1") ||
          die "replay-prepare: reading people for migration 20261111210103 repair failed"
        [ -n "$login" ] ||
          die "replay-prepare: 20261111210103 refuses: no issue of these project(s), and no person who created them, names somebody who has signed in, so they name no default assignee: $missing; and the seed's people table has no row to name"
        psql_write dispatch "update projects set default_assignee = (select lower(email) from people order by email limit 1) where default_assignee is null" >/dev/null ||
          die "replay-prepare: setting projects.default_assignee on project(s) $missing failed"
        note "replay-prepare: filled null projects.default_assignee on project(s) $missing with $login (migration 20261111210103_projects_default_assignee_not_null repair)"
        copy_is_ours "deployment dispatch's pod" ||
          die "refusing to delete deployment dispatch's pod in $NS: the lock does not give this run the copy (above)"
        kube delete pod -l "$RUN_LABEL=$RUN,$ROLE_LABEL=dispatch" --ignore-not-found --wait=false >/dev/null ||
          note "replay-prepare: deleting the Dispatch pod to restart it at once failed; waiting for the deployment's rollout anyway"
        rem=$((deadline - $(now)))
        ((rem > 0)) || die "deployment dispatch was not ready within $seconds s (kubectl -n $NS describe deployment dispatch says why)"
        kube_for $((rem + 60)) rollout status deployment/dispatch --timeout="${rem}s" >/dev/null ||
          die "deployment dispatch was not ready within $seconds s (kubectl -n $NS describe deployment dispatch says why)"
        return 0
      fi
    fi
    (($(now) < deadline)) ||
      die "deployment dispatch was not ready within $seconds s (kubectl -n $NS describe deployment dispatch says why)"
    sleep 3
  done
}

# replay_prepare_move_ids: the restored replay seed's id map and anchors under the names loadgen
# reads. replay-seed writes them as public.loadtest_replay_ids and public.loadtest_replay_anchors,
# the tables loadgen run -source replay, replay-check-seed and the replay's browser typing read; an
# older seed dump holds them as loadtest.replay_ids and loadtest.replay_anchors, and the replay
# stops at once on it. Such
# a seed (loadtest.replay_ids and no public.loadtest_replay_ids) has both tables moved into public
# under those names in one transaction, which drops the schema loadtest too unless it holds
# anything else, and one note names the tables. Their columns and primary keys (kind, logged_id)
# are the ones replay-seed creates. A seed with the public names is left as it is.
replay_prepare_move_ids() {
  local old sql gone left
  old=$(psql_at dispatch "select to_regclass('loadtest.replay_ids') is not null and to_regclass('public.loadtest_replay_ids') is null") ||
    die "replay-prepare: reading where the restored seed keeps its id map failed"
  [ "$old" = t ] || return 0
  sql='begin; alter table loadtest.replay_ids set schema public; alter table public.replay_ids rename to loadtest_replay_ids;'
  sql+=' alter table loadtest.replay_anchors set schema public; alter table public.replay_anchors rename to loadtest_replay_anchors;'
  # shellcheck disable=SC2016 # SQL's dollar quotes
  sql+=' do $$ begin drop schema loadtest; exception when dependent_objects_still_exist then null; end $$; commit'
  psql_write dispatch "$sql" >/dev/null ||
    die "replay-prepare: moving the seed's loadtest.replay_ids and loadtest.replay_anchors to public.loadtest_replay_ids and public.loadtest_replay_anchors failed"
  gone=$(psql_at dispatch "select to_regnamespace('loadtest') is null") ||
    die "replay-prepare: reading whether the schema loadtest is left failed"
  left='kept the schema loadtest, which holds other objects'
  [ "$gone" != t ] || left='dropped the schema loadtest, which held nothing else'
  note "replay-prepare: moved the seed's loadtest.replay_ids and loadtest.replay_anchors to public.loadtest_replay_ids and public.loadtest_replay_anchors, the names loadgen reads (the seed is older than their move into public), and $left"
}

# replay_prepare_run MANIFEST FROM_DIR: replay-prepare (see the header), on a manifest that its
# caller has checked (replay_manifest_valid, replay_seed_refusal).
replay_prepare_run() {
  local manifest=$1 from_dir=$2 rdir=$RUN_DIR/replay rec=$RUN_DIR/replay-prepared.json
  local dump_sha t0 total0=$EPOCHREALTIME
  dump_sha=$(jq -er .seed.dump_sha256 "$manifest")
  cp -- "$manifest" "$RUN_DIR/replay-manifest.json"
  if [ -f "$rec" ] && [ "$(jq -r .seed_dump_sha256 "$rec")" = "$dump_sha" ] && db_exists "$REPLAY_TEMPLATE"; then
    note "replay-prepare: the template $REPLAY_TEMPLATE of seed dump $dump_sha exists ($rec); reused"
    return 0
  fi
  ensure_daemons

  # INFRA-639's parts, downloaded and verified on the worker as stack.sh replay-get does.
  local s_inputs s_stream s_restore s_migrate s_backfill s_vacuum s_checksum bundle_meta_sha seed_parts
  t0=$EPOCHREALTIME
  replay_get_bundle "$manifest" "$rdir" "$from_dir" loadgen_local
  bundle_meta_sha=$(jq -r '.bundle_meta_sha256 // ""' <<<"$REPLAY_BUNDLE_VERIFIED")
  replay_fetch_parts "$manifest" seed "$rdir/parts" "$from_dir"
  seed_parts=("${REPLAY_PARTS[@]}")
  s_inputs=$(elapsed_since "$t0")

  # The dump, restored into a fresh database dispatch.
  rm -f -- "$rec"
  stop_copy
  psql_write postgres "drop database if exists $REPLAY_TEMPLATE with (force)" >/dev/null || die "drop database $REPLAY_TEMPLATE failed"
  psql_write postgres 'drop database if exists dispatch with (force)' >/dev/null || die "drop database dispatch failed"
  psql_write postgres 'create database dispatch' >/dev/null || die "create database dispatch failed"
  t0=$EPOCHREALTIME
  note "streaming the seed dump (sha256 $dump_sha) into postgres-0:$REPLAY_POD_DUMP"
  # shellcheck disable=SC2016 # expanded by the pod's sh
  cat -- "${seed_parts[@]}" | postgres_exec -t 3600 -i sh -c 'cat >"$1"' sh "$REPLAY_POD_DUMP" ||
    die "streaming the seed dump into the Postgres pod failed"
  local got
  got=$(kube_for 900 exec postgres-0 -c postgres -- sha256sum "$REPLAY_POD_DUMP" | cut -d' ' -f1)
  [ "$got" = "$dump_sha" ] || die "the dump in the Postgres pod has sha256 '$got', not the manifest's $dump_sha"
  s_stream=$(elapsed_since "$t0")
  t0=$EPOCHREALTIME
  local log=$RUN_DIR/logs/replay-restore.log
  note "pg_restore --no-owner --no-privileges -j 8 of the seed dump into database dispatch; log $log"
  if ! postgres_exec -t 7200 pg_restore --no-owner --no-privileges -j 8 -U dispatch -d dispatch "$REPLAY_POD_DUMP" >"$log" 2>&1; then
    postgres_exec rm -f "$REPLAY_POD_DUMP" >/dev/null ||
      note "removing $REPLAY_POD_DUMP from the Postgres pod failed too; it stays there"
    tail -n 20 -- "$log" >&2 || true
    die "pg_restore of the replay seed failed; see $log"
  fi
  # The dump is a path in the Postgres pod, which is postgres-0 in every run, so it goes through
  # postgres_exec: a lock that names another run ends replay-prepare here, before the copy that
  # the lines below start is that run's.
  postgres_exec rm -f "$REPLAY_POD_DUMP" ||
    die "removing $REPLAY_POD_DUMP from the Postgres pod failed"
  local before want_before
  before=$(psql_at dispatch 'select max(version) from schema_migrations') || die "reading the restored seed's migration failed"
  want_before=$(jq -r .seed.migration "$manifest")
  [ "$before" = "$want_before" ] || die "the restored seed is at migration $before, the manifest says $want_before"
  replay_prepare_move_ids
  s_restore=$(elapsed_since "$t0")

  # The listener first (it creates ENVOY_NOTIFICATIONS on three replicas), then Dispatch at the
  # run's commit, which migrates the seed forward before it serves /healthz.
  t0=$EPOCHREALTIME
  nats_purge
  scale_to listener 1
  note "starting Dispatch at $(state .dispatch_commit) on the seed (migration $before); it migrates it forward"
  replay_prepare_start_dispatch 1800
  wait_dispatch_healthy 1800
  check_stream_replicas
  local schema
  schema=$(jq -r '.schema_version // empty' <<<"$HEALTHZ")
  [[ $schema =~ ^[0-9]+$ ]] || die "Dispatch's /healthz reports no schema_version: $HEALTHZ"
  s_migrate=$(elapsed_since "$t0")
  t0=$EPOCHREALTIME
  wait_block_index dispatch
  s_backfill=$(elapsed_since "$t0")
  wait_dispatch_quiet
  stop_copy

  t0=$EPOCHREALTIME
  psql_write dispatch 'vacuum analyze' >/dev/null || die "vacuum analyze of database dispatch failed"
  s_vacuum=$(elapsed_since "$t0")
  local after checksum
  after=$(psql_at dispatch 'select max(version) from schema_migrations') || die "reading the migrated seed's migration failed"
  t0=$EPOCHREALTIME
  put_loadgen
  checksum=$(replay_checksum dispatch) || die "loadgen replay-checksum of the restored template failed"
  s_checksum=$(elapsed_since "$t0")
  psql_write postgres "alter database dispatch rename to $REPLAY_TEMPLATE" >/dev/null || die "renaming dispatch to $REPLAY_TEMPLATE failed"
  jq -n --arg template "$REPLAY_TEMPLATE" --arg manifest "${manifest##*/}" --arg dump "$dump_sha" \
    --arg tar "$(jq -r .bundle.tar_zst_sha256 "$manifest")" --arg meta "$bundle_meta_sha" \
    --arg commit "$(state .dispatch_commit)" --arg image "$(state .images.dispatch)" \
    --argjson before "$before" --argjson after "$after" --argjson schema "$schema" --argjson checksum "$checksum" \
    --arg pg "$(psql_at postgres 'select version()')" --arg at "$(utc_now)" \
    --argjson inputs "$s_inputs" --argjson stream "$s_stream" --argjson restore "$s_restore" \
    --argjson migrate "$s_migrate" --argjson backfill "$s_backfill" --argjson quiet "$QUIET_SECONDS" \
    --argjson vacuum "$s_vacuum" --argjson csum "$s_checksum" --argjson total "$(elapsed_since "$total0")" \
    '{template: $template, manifest: $manifest, seed_dump_sha256: $dump, bundle_tar_zst_sha256: $tar,
      bundle_meta_sha256: $meta, dispatch_commit: $commit, dispatch_image: $image,
      migration_before: $before, migration_after: $after, schema_version: $schema, checksum: $checksum,
      postgres_version: $pg, prepared_at: $at,
      seconds: {inputs: $inputs, stream: $stream, restore: $restore, migrate: $migrate, backfill: $backfill,
        quiet: $quiet, vacuum: $vacuum, checksum: $csum, total: $total}}' >"$rec"
  note "replay-prepare done: template $REPLAY_TEMPLATE; $(jq -c '{migration_before, migration_after, schema_version, checksum, seconds}' "$rec")"
}

# replay_residual_notes NOTES MANIFEST: the residual notes file NOTES, then two list lines from the
# seed check (seed.check) of the replay manifest MANIFEST: the anchors by placement rule, with the
# share on the nearest surviving block (placed approximately), and the versions whose size change
# has its sign flipped. A count that the check does not hold, or a MANIFEST that is not there,
# reads "not recorded", never 0.
replay_residual_notes() {
  cat -- "$1" || return 1
  { if [ -f "$2" ]; then cat -- "$2"; else echo null; fi; } | jq -r '
    def count: if type == "number" then tostring else "not recorded" end;
    (try .seed.check catch null) as $c
    | (if ($c | type) == "object" then $c else {} end) as $c
    | (if ($c.anchor_rules | type) == "object" then $c.anchor_rules else {} end) as $r
    | [$r.logged_quote, $r.in_logged_block, $r.nearest_surviving_block] as $n
    | (if all($n[]; type == "number") then
        ($n | add) as $sum
        | if $sum == 0 then "0 (none placed approximately)"
          else (($n[2] * 1000 / $sum) | round) as $t | "\($sum) (\($t / 10 | floor).\($t % 10)% placed approximately)" end
      else "not recorded (share placed approximately not recorded)" end) as $of
    | "- Anchors by placement rule (seed check): \($n[0] | count) on the logged quote, \($n[1] | count) on a sentence in the logged block, \($n[2] | count) on the nearest surviving block, of \($of).",
      "- Seed versions with the size change'"'"'s sign flipped (seed check): \($c.sign_flipped | count)."'
}

# replay_codepaths DIR OFFSET: loadgen codepaths of the replay step DIR beside the outage: its
# heap profiles, the outage's cores and memory, the run's residual notes (replay_residual_notes of
# replay-residual.md and the prepared manifest, into <run>/replay-residual.md) and the window's
# offset from 22:55.
replay_codepaths() {
  local notes=$RUN_DIR/replay-residual.md
  replay_residual_notes "$here/replay-residual.md" "$RUN_DIR/replay-manifest.json" >"$notes" || return 1
  loadgen_local codepaths -step "$1" -out "$1" -heap-start "$1/heap-start.pprof" -heap-end "$1/heap-end.pprof" \
    -outage-cores "$OUTAGE_CORES" -outage-memory "$OUTAGE_MEMORY_GIB" -residual-notes "$notes" -window-offset "$2"
}

# run_replay NAME FROM TO PHASE: one replay step (see the header), into steps/NAME; with --typing
# (TYPING), browser typing into typing_docs_replay's documents, mapped through the reset
# database's public.loadtest_replay_ids; with --open-docs (OPEN_DOCS), the open-documents drive
# beside the replay, in the project of the replay bundle's state.json. It gives loadgen run no
# -heap-samples: the replay is compared on Dispatch's CPU over the window, and Dispatch writes any
# heap profile the harness asks for, so the heap of a replay is read at the window's edges alone
# (heap-start.pprof, heap-end.pprof).
run_replay() {
  local name=$1 from=$2 to=$3 phase=$4 window
  valid step "$name" || die "step name '$name' may hold only letters, digits, '.', '_' and '-'"
  valid offset "$from" || die "--from '$from' is not 0 or a whole number of s, m or h"
  valid duration "$to" || die "--to '$to' is not a whole number of s, m or h"
  window=$(($(duration_seconds "$to") - $(duration_seconds "$from")))
  ((window > 0)) || die "--to $to is not after --from $from"
  local dir=$RUN_DIR/steps/$name rec=$RUN_DIR/replay-prepared.json
  [ ! -e "$dir" ] || die "$dir exists: name another step, or remove it"
  { [ -f "$rec" ] && [ -f "$RUN_DIR/replay/bundle/bundle.meta.json" ]; } || die "no prepared replay ($rec and the bundle): cluster.sh replay-prepare first"
  if [ -n "$OPEN_DOCS" ]; then
    OPEN_DOCS_PROJECT=$(jq -r '.project // empty' "$RUN_DIR/replay/bundle/state.json" 2>/dev/null || true)
    valid project "$OPEN_DOCS_PROJECT" ||
      die "replay $name: --open-docs seeds the drive into the replay bundle's project, and $RUN_DIR/replay/bundle/state.json names none"
    # The drive holds through the replay's warm-up (30 s), window and grace (20 s), and
    # DRIVE_BESIDE_EXTRA_SECONDS more.
    OPEN_DOCS_SECONDS=$((30 + window + 20 + DRIVE_BESIDE_EXTRA_SECONDS))
  fi
  ensure_daemons
  mkdir -p -- "$dir" "$RUN_DIR/phases"
  printf '%s\n' "$name" >>"$RUN_DIR/phases/$phase"
  note "replay $name: LINUX's write log from $from to $to after 22:55 at rate 1, on Postgres $(state .postgres.tier)"

  put_loadgen
  reset_copy "$dir/reset.json" "$REPLAY_TEMPLATE"
  container_snapshot "$dir/containers-before.tsv"
  write_copy_meta "$dir/copy-meta.json" "$dir" "$phase" false
  cp -- "$rec" "$dir/replay-prepared.json"
  if [ -n "$TYPING" ]; then
    local ids=$RUN_DIR/tmp/replay-ids-$name.txt
    typing_replay_ids "$ids" || die "replay $name: reading public.loadtest_replay_ids for browser typing failed"
    mapfile -t TYPING_LIST < <(typing_docs_replay "$RUN_DIR/replay/bundle" "$(duration_seconds "$from")" "$(duration_seconds "$to")" "$TYPING_DOCS" "$ids")
    rm -f -- "$ids"
    typing_chosen "$name"
  fi
  # What loadgen run reads under $LOADTEST_ROOT for the replay's inputs: the reset
  # (seed_dump_sha256) and the build (dispatch_commit).
  jq -n --slurpfile p "$rec" --slurpfile r "$dir/reset.json" \
    '{template: $r[0].template, seed_dump_sha256: $p[0].seed_dump_sha256, checksum: $r[0].checksum,
      migration: $p[0].migration_after, prepared: $p[0], reset_at: $r[0].ended}' >"$dir/last-reset.json"
  jq -n --slurpfile p "$rec" '{dispatch_commit: $p[0].dispatch_commit, dispatch_image: $p[0].dispatch_image,
    newest_migration: $p[0].schema_version}' >"$dir/envoy-dispatch.json"
  # shellcheck disable=SC2016 # $1 is expanded by the runner's sh
  runner_exec sh -c 'rm -rf /work/bundle /work/root && mkdir -p /work/meta /work/steps /work/root/replay /work/root/bin "$1"' sh "$TYPING_DIR" ||
    die "replay $name: preparing the runner's directories failed"
  tar -C "$RUN_DIR/replay" -cf - bundle | runner_exec -t 900 -i tar -C /work -xf - ||
    die "copying the bundle into the runner failed"
  kube exec runner -c runner -- /work/loadgen replay-verify-bundle -dir /work/bundle >/dev/null ||
    die "the bundle copied into the runner does not verify"
  runner_put "$dir/last-reset.json" /work/root/replay/last-reset.json
  runner_put "$dir/envoy-dispatch.json" /work/root/bin/envoy-dispatch.json
  runner_put "$dir/copy-meta.json" "/work/meta/$name.json"
  # Dispatch's GOMAXPROCS is its container's CPU limit, rounded up (Go's default in a cgroup).
  local dpod cmax gomaxprocs
  dpod=$(find_pod dispatch) || die "kubectl could not list the Dispatch pod"
  cmax=$(kube_read exec "$dpod" -c envoy-dispatch -- cat /sys/fs/cgroup/cpu.max) || die "reading Dispatch's cpu.max failed"
  [[ $cmax =~ ^([0-9]+)\ ([0-9]+)$ ]] || die "Dispatch's cpu.max reads '$cmax': no CPU limit, so its GOMAXPROCS is not known"
  gomaxprocs=$(((BASH_REMATCH[1] + BASH_REMATCH[2] - 1) / BASH_REMATCH[2]))

  endpoints "replay-$name"
  run_in_runner "$name" "$dir" "replay-$name" $((30 + window + 300 + RUNNER_RUN_SLACK_SECONDS)) \
    env LOADTEST_ROOT=/work/root "LOADTEST_GOMAXPROCS=$gomaxprocs" \
    /work/loadgen run -allow-foreign -source replay -name "$name" -out "/work/steps/$name" \
    -events 0 -requests 0 -replay-inputs /work/bundle -replay-rate 1 -replay-from "$from" -replay-to "$to" \
    -rng-seed 1 -warmup 30s -copy-meta "/work/meta/$name.json" -build-commit "$(state .dispatch_commit)" "${ENDPOINTS[@]}"
  replay_codepaths "$dir" "$from" || note "replay $name: loadgen codepaths failed"
  note "replay $name done: $dir"
}

# run_replay_logged ARGS: run_replay, so that a replay that dies leaves the run going.
run_replay_logged() { go_on "replay $1" run_replay "$@"; }

# ---- collect --------------------------------------------------------------------------------------

# zstd_compress: stdin to stdout as zstd (level 19), through the zstandard wheel at a pinned
# version; the worker image carries no zstd command.
zstd_compress() {
  uv run -q --with zstandard==0.23.0 --no-project python3 -c \
    'import sys, zstandard; zstandard.ZstdCompressor(level=19, threads=-1).copy_stream(sys.stdin.buffer, sys.stdout.buffer)'
}

# pack_tar NAME ISSUE STAMP DIR PATH...: the PATHs under DIR as one zstd tar, split into parts
# under 24 MiB (upload/cluster-load-test-<run id>-raw-<NAME>.tar.zst.partNN: the run id, which
# begins with the run's date and time, keeps two runs of one day apart on the issue); with ISSUE,
# each part goes to that Dispatch issue. upload/NAME.packed keeps a copy of the file STAMP (the phase's list
# of steps) as it was at the last pack, so a tar packed and uploaded from the same list is left
# alone, and a list that gained a step, however soon after the last pack, packs again. The copy is
# compared, not the two files' times, since two steps of a phase can end within one tick of the
# file system's clock. With no STAMP, the tar is packed and uploaded again. A step's
# stored-order-evidence/ (document text, which a replay recreates from a production bundle) is left
# out: it stays on the pod, never uploaded.
pack_tar() {
  local name=$1 issue=$2 stamp=$3 dir=$4 up=$RUN_DIR/upload base part
  shift 4
  mkdir -p -- "$up"
  base=$up/cluster-load-test-$RUN-raw-$name.tar.zst.part
  if [ -z "$stamp" ] || ! cmp -s -- "$stamp" "$up/$name.packed"; then
    rm -f -- "$base"[0-9][0-9] "$up/$name.uploaded" "$up/$name.packed"
    tar -C "$dir" --exclude=stored-order-evidence -cf - "$@" | zstd_compress | split -b 24000000 -d -a 2 - "$base" ||
      die "packing phase $name failed"
    if [ -n "$stamp" ]; then cp -- "$stamp" "$up/$name.packed"; else : >"$up/$name.packed"; fi
    note "phase $name packed: $(printf '%s ' "$base"[0-9][0-9])"
  fi
  if [ -n "$issue" ] && [ ! -f "$up/$name.uploaded" ]; then
    for part in "$base"[0-9][0-9]; do
      # --force, because a phase that packs again writes the same part names: the upload is
      # refused for a name the issue already holds, and the repack above is what makes that
      # second upload the one the reader wants.
      dispatch artifact --issue "$issue" --name "${part##*/}" --path "$part" --force >/dev/null ||
        die "dispatch artifact of ${part##*/} to $issue failed"
    done
    : >"$up/$name.uploaded"
    note "phase $name uploaded to $issue"
  fi
}

# pack_phase PHASE [ISSUE]: the phase's step directories (pack_tar), packed again only when the
# phase has run a step since.
pack_phase() {
  phase_dirs "$1"
  ((${#DIRS[@]})) || return 0
  pack_tar "$1" "${2:-}" "$RUN_DIR/phases/$1" "$RUN_DIR/steps" "${DIRS[@]##*/}"
}

# pack_results [ISSUE]: the phase results (pack_tar), packed and uploaded again on every collect:
# curves/, TABLES.md, STORED-ORDER.md, and each step's CODEPATHS.md and codepaths.json, which
# collect writes after the step's own phase was packed.
pack_results() {
  local paths=() f
  [ ! -d "$RUN_DIR/curves" ] || paths+=(curves)
  [ ! -f "$RUN_DIR/TABLES.md" ] || paths+=(TABLES.md)
  [ ! -f "$RUN_DIR/STORED-ORDER.md" ] || paths+=(STORED-ORDER.md)
  for f in "$RUN_DIR"/steps/*/CODEPATHS.md "$RUN_DIR"/steps/*/codepaths.json; do
    if [ -f "$f" ]; then paths+=("${f#"$RUN_DIR"/}"); fi
  done
  ((${#paths[@]})) || return 0
  pack_tar results "${1:-}" "" "$RUN_DIR" "${paths[@]}"
}

# collect_run [ISSUE]: the cross-step outputs, with every step in the order the steps ran:
# STORED-ORDER.md over every step directory, TABLES.md over the steps that wrote summary.json,
# loadgen curves over every step directory but the phase replay's, those that ran browser typing
# (browsertype.json: the curves run without it) and those the open-documents drive ran in (the
# phase open-docs, and each step with an open-docs.json, whose load ran beside the drive's) into
# <run>/curves, and loadgen codepaths in each step directory that holds summary.json (a step that
# wrote none has no profile;
# a replay step's as replay_codepaths runs it); then each phase's tar and the results tar. A
# failure is reported, the rest still runs, and collect_run returns 1. Every command here runs on
# this pod (loadgen, tar, dispatch artifact) and none reaches the copy, which is why collect may
# read a run the lock does not name (cmd_collect).
collect_run() {
  local issue=${1:-} ran=() names=() curve_dirs=() replays=" " drives=" " d p rc=0
  [ ! -f "$RUN_DIR/phases/replay" ] || replays+="$(tr '\n' ' ' <"$RUN_DIR/phases/replay")"
  [ ! -f "$RUN_DIR/phases/open-docs" ] || drives+="$(tr '\n' ' ' <"$RUN_DIR/phases/open-docs")"
  steps_in_run_order
  for d in "${DIRS[@]}"; do
    if [ -f "$d/summary.json" ]; then ran+=("$d") names+=("${d##*/}"); fi
    if [[ $replays != *" ${d##*/} "* && $drives != *" ${d##*/} "* ]] && [ ! -f "$d/browsertype.json" ] && [ ! -f "$d/open-docs.json" ]; then
      curve_dirs+=("$d")
    fi
  done
  if stored_order_table "${DIRS[@]}"; then
    note "wrote $RUN_DIR/STORED-ORDER.md over ${#DIRS[@]} steps, in the order they ran"
  else
    note "writing $RUN_DIR/STORED-ORDER.md failed"
    rc=1
  fi
  if ((${#ran[@]})); then
    if loadgen_local tables -tops=false -out "$RUN_DIR/TABLES.md" "${ran[@]}"; then
      note "wrote $RUN_DIR/TABLES.md over ${#ran[@]} steps, in the order they ran: ${names[*]}"
    else
      note "loadgen tables across the steps failed"
      rc=1
    fi
  else
    note "no step directory holds summary.json; no TABLES.md"
  fi
  if ((${#curve_dirs[@]})); then
    if loadgen_local curves -out "$RUN_DIR/curves" "${curve_dirs[@]}"; then
      note "wrote $RUN_DIR/curves over ${#curve_dirs[@]} step directories"
    else
      note "loadgen curves over the step directories failed"
      rc=1
    fi
  else
    note "no step directory outside the replay; no curves"
  fi
  for d in "${ran[@]}"; do
    if [[ $replays == *" ${d##*/} "* ]]; then
      replay_codepaths "$d" "$(jq -r '.replay.inputs.from_s // 0' "$d/summary.json")s"
    else
      loadgen_local codepaths -step "$d" -out "$d"
    fi || {
      note "step ${d##*/}: loadgen codepaths failed"
      rc=1
    }
  done
  for p in "$RUN_DIR"/phases/*; do
    if [ -f "$p" ]; then pack_phase "${p##*/}" "$issue"; fi
  done
  pack_results "$issue"
  ((rc == 0)) || note "collect: a command failed (above); every other output was written"
  return "$rc"
}

# ---- down -----------------------------------------------------------------------------------------

# down_run: remove the run's hold, stop its daemons, delete everything labelled with it (the lock
# too, when it names this run), and wait until nothing of it is left; then print that listing. A
# run another PID namespace started has daemons this command cannot see, let alone stop: it says
# so, and they stop on their own, the heartbeat because the lock is gone and the sampler because
# the heartbeat is.
down_run() {
  local name deadline listing
  if [ -d "$RUN_DIR" ]; then
    rm -f -- "$RUN_DIR/hold-until"
    if pid_ns_foreign; then
      note "down: run $RUN was started in PID namespace $PID_NS_RECORDED, not this one ($PID_NS_HERE), so this command can stop no daemon of it: it drops their pidfiles here, and they stop on their own, the heartbeat once the lock below is gone and the sampler once that heartbeat is."
      rm -f -- "$RUN_DIR/heartbeat.pid" "$RUN_DIR/sampler.pid"
    else
      for name in sampler heartbeat; do stop_daemon "$name"; done
    fi
  fi
  kube delete "$DELETE_KINDS" -l "$RUN_LABEL=$RUN" --ignore-not-found --wait=false >/dev/null ||
    die "kubectl delete of run $RUN's objects failed"
  deadline=$((EPOCHSECONDS + 900))
  while :; do
    listing=$(kube get "$COPY_KINDS" -l "$RUN_LABEL=$RUN" -o name) || listing="(kubectl get failed)"
    [ -n "$listing" ] || break
    ((EPOCHSECONDS < deadline)) || die "15 min after the delete, run $RUN still has: $(tr '\n' ' ' <<<"$listing")"
    sleep 5
  done
  printf '$ kubectl -n %s get %s -l %s=%s\n' "$NS" "$COPY_KINDS" "$RUN_LABEL" "$RUN"
  kube get "$COPY_KINDS" -l "$RUN_LABEL=$RUN" 2>&1
}

# ---- subcommands ----------------------------------------------------------------------------------

cmd_up() {
  parse "namespace storage-class dispatch-commit pg-major production-repo pg-volume dispatch-memory listener-image stored-order-source stored-order-checker-commit browsertype-commit" "" "$@"
  positional 0 "no positional arguments"
  trap up_exit EXIT
  up_run
  trap - EXIT
}

# up_exit: up's trap: the checker's scratch directory removed; a failure after the lock was taken
# names the command that removes what up made.
up_exit() {
  local rc=$?
  checker_tmp_remove
  if ((rc != 0)) && [ -n "${RUN_TAKEN:-}" ]; then
    note "up failed after it took the lock for run $RUN; cluster.sh down --namespace $NS --run $RUN removes what it made"
  fi
}

# up_session: RUN_SESSION, the session that runs up, which every pod of the copy names in its
# SESSION_LABEL label (The session label, above): the first of OMP_SESSION_ID,
# DISPATCH_SESSION_ID and PI_SESSION_ID that is set and not empty, named in one note. Dies, naming
# the variable, on a value that is no Kubernetes label value, which no pod could carry; empty,
# after one note that says so, when none of the three is set.
up_session() {
  local name
  RUN_SESSION=""
  for name in OMP_SESSION_ID DISPATCH_SESSION_ID PI_SESSION_ID; do
    [ -n "${!name:-}" ] || continue
    valid label_value "${!name}" ||
      die "up: $name '${!name}' is not a Kubernetes label value (at most 63 characters, letters, digits, '-', '_' and '.', beginning and ending with a letter or digit), and every pod of the copy names the session that runs up in its $SESSION_LABEL label; set $name to the session's id, or unset it"
    RUN_SESSION=${!name}
    note "the copy's pods carry $SESSION_LABEL=$RUN_SESSION ($name), so the compute spend accounting charges their cost to that session"
    return 0
  done
  note "none of OMP_SESSION_ID, DISPATCH_SESSION_ID and PI_SESSION_ID is set, so the copy's pods carry no $SESSION_LABEL label and the compute spend accounting charges their cost to no session"
}

# up_run: up from OPT (also all's first phase).
up_run() {
  local sc=${OPT[storage-class]:-} commit=${OPT[dispatch-commit]:-} major=${OPT[pg-major]:-}
  local so_source=${OPT[stored-order-source]:-} so_checker=${OPT[stored-order-checker-commit]:-} bt_commit=${OPT[browsertype-commit]:-}
  local pg_volume=${OPT[pg-volume]:-$PG_VOLUME_DEFAULT} dispatch_memory=${OPT[dispatch-memory]:-$DISPATCH_MEMORY_DEFAULT}
  PRODUCTION_REPO=${OPT[production-repo]:-}
  local tool
  for tool in kubectl jq curl gh go git setsid timeout sha256sum awk tar gzip base64; do
    command -v "$tool" >/dev/null || die "up needs $tool on PATH"
  done
  [ -n "$sc" ] || die "up: --storage-class is required (for GKE: premium-rwo)"
  valid storage_class "$sc" || die "up: --storage-class '$sc' is not a storage class name"
  valid volume "$pg_volume" ||
    die "up: --pg-volume '$pg_volume' is not a whole number of Gi (for example $PG_VOLUME_DEFAULT)"
  ((${pg_volume%Gi} <= PG_VOLUME_MAX_GI)) ||
    die "up: --pg-volume $pg_volume is more than the ${PG_VOLUME_MAX_GI}Gi the namespace's quota leaves for the Postgres claim (requests.storage ${PG_QUOTA_STORAGE_GI}Gi, of which NATS's three claims take ${NATS_VOLUME_GI}Gi)"
  valid dispatch_memory "$dispatch_memory" ||
    die "up: --dispatch-memory '$dispatch_memory' is not a whole number of Gi from 1 to 96 (for example 21Gi; default $DISPATCH_MEMORY_DEFAULT): Dispatch's memory request and limit"
  [ -n "$commit" ] || die "up: --dispatch-commit is required: the 40-hex commit whose envoy image Dispatch runs"
  valid commit "$commit" || die "up: --dispatch-commit '$commit' is not a full 40-hex commit sha"
  case $major in
    18) ;;
    "") die "up: --pg-major is required: 18, production's Postgres major" ;;
    *) die "up: --pg-major '$major' is not 18, the only major with a pinned pgvector-textsearch image" ;;
  esac
  [ -n "$PRODUCTION_REPO" ] || die "up: --production-repo is required: the owner/repo whose main pins production's Dispatch"
  valid repo "$PRODUCTION_REPO" || die "up: --production-repo '$PRODUCTION_REPO' is not owner/repo"
  HOLDER_POD=$(hostname)
  valid pod "$HOLDER_POD" || die "up: this pod's name '$HOLDER_POD' is not a pod name"
  valid uid "${POD_UID:-}" || die "up: POD_UID ('${POD_UID:-}') is not a pod uid; the lock names its holder's uid (a Legion pod sets POD_UID)"
  valid issue "${LEGION_ISSUE:-}" || die "up: LEGION_ISSUE ('${LEGION_ISSUE:-}') is not an issue key; the lock names it (a Legion pod sets LEGION_ISSUE)"
  up_session
  stored_order_args "$commit" "$so_source" "$so_checker"
  prebuilt_valid LOADTEST_CLUSTER_LOADGEN up
  prebuilt_valid LOADTEST_CLUSTER_CHECKER up
  if [ -n "$bt_commit" ]; then
    valid commit "$bt_commit" || die "up: --browsertype-commit '$bt_commit' is not a full 40-hex commit sha"
    commit_source browsertype-commit "$bt_commit" packages/envoy/loadtest/browsertype \
      "so it has no browsertype for browser typing (INFRA-707)"
  fi

  # Production's facts, from the production repository's main.
  local prod_major listener_ref
  prod_major=$(production_file dispatch/main.go | sed -n 's/^[[:space:]]*databaseVersion[[:space:]]*=[[:space:]]*"POSTGRES_\([0-9][0-9]*\)".*$/\1/p' | head -n1)
  [ -n "$prod_major" ] || die "up: $PRODUCTION_REPO main's dispatch/main.go holds no databaseVersion = \"POSTGRES_<n>\""
  [ "$prod_major" = "$major" ] || die "up: --pg-major $major differs from production's Postgres $prod_major ($PRODUCTION_REPO main, dispatch/main.go databaseVersion POSTGRES_$prod_major); the copy runs production's major"
  listener_ref=${OPT[listener-image]:-}
  if [ -z "$listener_ref" ]; then
    listener_ref=$(production_file dispatch/Pulumi.prod.yaml | sed -n 's/^[[:space:]]*[A-Za-z0-9_.-]*:listenerImage:[[:space:]]*"\{0,1\}\([^"[:space:]]*\)"\{0,1\}.*$/\1/p' | head -n1)
    [ -n "$listener_ref" ] || die "up: $PRODUCTION_REPO main's dispatch/Pulumi.prod.yaml holds no <project>:listenerImage; give --listener-image"
  fi

  # Every image by digest, before anything is created.
  local dispatch_image listener_image socat_image runner_image nats_images
  dispatch_image=$(image_for_commit "$commit")
  listener_image=$(resolve_image "$listener_ref") || die "up: the listener image does not resolve"
  socat_image=$(resolve_image "$SOCAT_IMAGE") || die "up: the pprof sidecar image does not resolve"
  runner_image=$(resolve_image "$RUNNER_IMAGE") || die "up: the runner image does not resolve"
  nats_images=$(nats_manifest_images) || die "up: manifests/nats.yaml names an image that does not resolve"

  # The stored-order checker, before the lock, so a checker that does not build is refused.
  stored_order_build "$commit" "$so_source" "$so_checker"
  # browsertype too, before the lock, so a driver that does not build or whose -help lists no
  # -protect or no -person is refused with nothing taken.
  if [ -n "$bt_commit" ]; then
    note "building browsertype (static) of commit $bt_commit, for browser typing"
    build_at_commit "$bt_commit" ./loadtest/browsertype "$CHECKER_TMP/browsertype" || die "up: go build of browsertype at commit $bt_commit failed"
    local bt_help
    bt_help=$("$CHECKER_TMP/browsertype" -help 2>&1 || true)
    [[ $bt_help == *-protect* ]] ||
      die "up: browsertype of commit $bt_commit has no -protect flag: it would type into loadgen's '$TYPING_PROTECT' paragraph and fail every later edit and upload of the typed documents; give a commit of INFRA-707's driver that has -protect"
    [[ $bt_help == *-person* ]] ||
      die "up: browsertype of commit $bt_commit has no -person flag: Dispatch admits only the identity service's person into a document room (sjawhar/legion#2541), so a driver that connects with the copy's agent token types nothing; give a commit of INFRA-707's driver at or after 67ac05a4, which takes -person and -identity-header"
  fi
  # loadgen too, before the lock: once the lock is taken up mints the copy's token issuer with its
  # oidc-mint (mint_identity), so a loadgen that does not build, or answers no oidc-mint -sub, is
  # refused with nothing taken (loadgen_mints), a prebuilt one (LOADTEST_CLUSTER_LOADGEN) as well.
  if [ -n "${LOADTEST_CLUSTER_LOADGEN:-}" ]; then
    note "loadgen: the prebuilt $LOADTEST_CLUSTER_LOADGEN (LOADTEST_CLUSTER_LOADGEN), the run's; nothing is built here"
    install -m 755 -- "$LOADTEST_CLUSTER_LOADGEN" "$CHECKER_TMP/loadgen" ||
      die "up: copying the prebuilt loadgen $LOADTEST_CLUSTER_LOADGEN (LOADTEST_CLUSTER_LOADGEN) failed"
  else
    note "building loadgen (static), the run's"
    (cd -- "$ENVOY_DIR" && CGO_ENABLED=0 go build -o "$CHECKER_TMP/loadgen" ./loadtest) || die "up: go build of loadgen failed"
  fi
  loadgen_mints "$CHECKER_TMP/loadgen"

  set_run "lt-$(date -u +%Y%m%dt%H%M%S)-$(random_hex 2)"
  kube_lock_take
  RUN_TAKEN=1
  note "took the lock $LOCK in $NS for run $RUN"
  (umask 077 && mkdir -p -- "$RUN_DIR/logs" "$RUN_DIR/tmp" "$RUN_DIR/steps")
  register_command
  mv -- "$CHECKER_TMP/envoy-dispatch" "$STORED_ORDER_BIN" || die "moving the stored-order checker into $STORED_ORDER_BIN failed"
  [ -z "$bt_commit" ] || mv -- "$CHECKER_TMP/browsertype" "$BROWSERTYPE_BIN" || die "moving browsertype into $BROWSERTYPE_BIN failed"
  mv -- "$CHECKER_TMP/loadgen" "$LOADGEN" || die "moving loadgen into $LOADGEN failed"
  checker_tmp_remove
  # The copy's own token issuer, inside the namespace, since the namespace's pods reach nothing
  # outside it, the cluster's own issuer among the rest (mint_identity, manifests/oidc-issuer.yaml).
  local oidc_issuer=http://oidc-issuer.$NS.svc:8080
  local tier
  tier=$(pg_tier 16 60)
  tier=$(jq -c --arg v "$pg_volume" '. + {volume: $v}' <<<"$tier")
  # The four credentials are files jq reads (--rawfile from a pipe random_hex writes, which ends in
  # no newline), never arguments: an argument of jq is readable by every user of this pod while it
  # runs (/proc/<pid>/cmdline).
  (umask 077 && jq -n --arg ns "$NS" --arg run "$RUN" --arg sc "$sc" --arg commit "$commit" --arg major "$major" \
    --arg issuer "$oidc_issuer" \
    --argjson stored_order "$STORED_ORDER_STATE" \
    --arg repo "$PRODUCTION_REPO" --arg created "$(utc_now)" --arg holder "$HOLDER_POD" --arg pidns "$(pid_ns)" \
    --arg session "$RUN_SESSION" --arg dispatch_memory "$dispatch_memory" \
    --arg dispatch "$dispatch_image" --arg listener "$listener_image" --arg listener_ref "$listener_ref" \
    --arg pg "$PG_IMAGE" --arg socat "$socat_image" --arg runner "$runner_image" --argjson nats "$nats_images" \
    --argjson tier "$tier" --rawfile pgpw <(random_hex 24) --rawfile dt <(random_hex 32) --rawfile lt <(random_hex 32) \
    --rawfile sk <(random_hex 32) '{namespace: $ns, run: $run, storage_class: $sc, dispatch_commit: $commit, oidc_issuer: $issuer,
      pg_major: $major, production_repo: $repo, created: $created, holder_pod: $holder, pid_ns: $pidns,
      session: (if $session == "" then null else $session end),
      images: ({dispatch: $dispatch, listener: $listener, postgres: $pg, socat: $socat, runner: $runner} + $nats),
      image_sources: {listener: $listener_ref}, postgres: $tier, dispatch_memory: $dispatch_memory, stored_order: $stored_order, browsertype: null,
      secrets: {pg_password: $pgpw, dispatch_token: $dt, listener_token: $lt, signing_key: $sk}}' >"$STATE")
  chmod 600 "$STATE"
  start_daemon heartbeat

  mint_identity
  if [ -n "$bt_commit" ]; then
    # shellcheck disable=SC2016 # $c and $s are jq's variables
    state_set '.browsertype = {commit: $c, sha256: $s}' --arg c "$bt_commit" --arg s "$(sha256_of "$BROWSERTYPE_BIN")"
  fi

  note "installing the copy in $NS"
  apply_manifest secrets.yaml.tmpl
  apply_manifest postgres.yaml
  apply_manifest nats.yaml
  apply_manifest oidc-issuer.yaml
  apply_manifest listener.yaml
  apply_manifest dispatch.yaml
  apply_manifest runner.yaml create -f -
  kube_for 960 rollout status statefulset/postgres --timeout=900s >/dev/null || die "Postgres was not ready within 15 min"
  kube_for 960 rollout status statefulset/nats --timeout=900s >/dev/null || die "NATS was not ready within 15 min"
  kube_for 960 rollout status deployment/nats-box --timeout=900s >/dev/null || die "nats-box was not ready within 15 min"
  kube_for 960 wait --for=condition=Ready pod/runner --timeout=900s >/dev/null || die "the runner was not ready within 15 min"
  kube_for 960 rollout status deployment/oidc-issuer --timeout=900s >/dev/null ||
    die "the copy's token issuer (deployment oidc-issuer) was not ready within 15 min, and without it the listener takes no send's role mark from Dispatch (an older listener exits, a newer one answers Dispatch's token 503)"
  start_copy
  check_dispatch_identity
  put_loadgen
  put_executable "$STORED_ORDER_BIN" /work/envoy-dispatch
  [ -z "$bt_commit" ] || put_executable "$BROWSERTYPE_BIN" /work/browsertype
  save_pg_settings "$RUN_DIR/postgres-settings.txt"
  psql_at postgres 'select version()' >"$RUN_DIR/postgres-version.txt" || die "select version() failed"
  start_daemon sampler
  note "the copy is up: run $RUN, $(<"$RUN_DIR/postgres-version.txt")"
  print_resources
}

# nats_manifest_images: the three images manifests/nats.yaml pins, each confirmed at its registry,
# as a JSON object.
nats_manifest_images() {
  local nats reloader box ref
  nats=$(grep -oE 'image: [^ ]+/library/nats@sha256:[0-9a-f]{64}' "$MANIFESTS/nats.yaml" | head -n1)
  reloader=$(grep -oE 'image: [^ ]+/nats-server-config-reloader@sha256:[0-9a-f]{64}' "$MANIFESTS/nats.yaml" | head -n1)
  box=$(grep -oE 'image: [^ ]+/nats-box@sha256:[0-9a-f]{64}' "$MANIFESTS/nats.yaml" | head -n1)
  for ref in "$nats" "$reloader" "$box"; do
    [ -n "$ref" ] || {
      note "manifests/nats.yaml lacks one of its three images by digest (render-nats.sh writes them)"
      return 1
    }
    resolve_image "${ref#image: }" >/dev/null || return 1
  done
  jq -n --arg n "${nats#image: }" --arg r "${reloader#image: }" --arg b "${box#image: }" '{nats: $n, nats_reloader: $r, nats_box: $b}'
}

# print_resources: each copy container's requests and limits, and the size of the Postgres data
# volume, which is the claim's and no container's.
print_resources() {
  local jp='{range .items[*]}{.metadata.name}{range .spec.containers[*]}{"\t"}{.name}{": requests "}{.resources.requests}{", limits "}{.resources.limits}{end}{"\n"}{end}'
  printf 'postgres-0\tdata volume (claim data-postgres-0 on %s): %s\n' "$(state .storage_class)" "$(state .postgres.volume)"
  printf '$ kubectl -n %s get pod -l %s=%s -o jsonpath='"'"'%s'"'"'\n' "$NS" "$RUN_LABEL" "$RUN" "$jp"
  kube get pod -l "$RUN_LABEL=$RUN" -o jsonpath="$jp" || die "kubectl could not read the copy's pods"
}

cmd_seed() {
  parse "namespace run" "" "$@"
  positional 0 "no positional arguments"
  use_run
  seed_run
}

seed_run() {
  [ ! -f "$RUN_DIR/seed.json" ] || die "run $RUN is seeded already ($RUN_DIR/seed.json)"
  ! db_exists dispatch_seed || die "the copy's Postgres already holds the template database dispatch_seed"
  ensure_daemons
  local started t0 rc
  started=$(utc_now) t0=$EPOCHREALTIME
  wait_dispatch_healthy
  put_loadgen
  endpoints seed
  note "seeding through Dispatch's Service from the runner (the harness's 4 projects, 1,000 issues, 8 comments each)"
  runner_start -c "$JOB_SECRETS" seed /work/loadgen seed -allow-foreign "${ENDPOINTS[@]}" -out /work/seed.json
  rc=$(runner_wait seed 5400)
  [ "$rc" = 0 ] || die "loadgen seed ended with $rc; see $RUN_DIR/logs/seed.log"
  # The reference seed, as stack.sh seed writes it: 1,000 cited documents and their citations, so
  # the references route does the work it does in production.
  note "writing the production-shaped references through Dispatch's Service from the runner"
  endpoints seed-refs
  runner_start -c "$JOB_SECRETS" seed-refs /work/loadgen seed-refs -allow-foreign "${ENDPOINTS[@]}" -seed /work/seed.json
  rc=$(runner_wait seed-refs 5400)
  [ "$rc" = 0 ] || die "loadgen seed-refs ended with $rc; see $RUN_DIR/logs/seed-refs.log"
  endpoints seed-finish
  runner_start -c "$JOB_SECRETS" seed-finish /work/loadgen seed-finish -pg-file "$JOB_SECRETS/pg-url" -timeout 15m
  rc=$(runner_wait seed-finish 2400)
  [ "$rc" = 0 ] || die "loadgen seed-finish ended with $rc; see $RUN_DIR/logs/seed-finish.log"
  kube_read exec runner -c runner -- cat /work/seed.json >"$RUN_DIR/seed.json.tmp" || die "copying seed.json back failed"
  mv -- "$RUN_DIR/seed.json.tmp" "$RUN_DIR/seed.json"
  local migration counts
  migration=$(psql_at dispatch 'select max(version) from schema_migrations') || die "reading the seed's migration failed"
  counts=$(psql_at dispatch "$SEED_COUNTS_SQL") || die "counting the seed failed"
  stop_copy
  psql_write postgres 'alter database dispatch rename to dispatch_seed' >/dev/null || die "renaming dispatch to dispatch_seed failed"
  jq -n --argjson migration "$migration" --arg commit "$(state .dispatch_commit)" --arg at "$started" \
    --argjson seconds "$(elapsed_since "$t0")" --argjson counts "$counts" \
    '{migration: $migration, build_commit: $commit, created_at: $at, seed_seconds: $seconds, counts: $counts}' >"$RUN_DIR/seed.meta.json"
  note "seed done: template database dispatch_seed; $(jq -c . "$RUN_DIR/seed.meta.json")"
}

cmd_step() {
  parse "namespace run duration schedule typing-peers typing-rate typing-docs open-docs" "reads-only typing" "$@"
  positional 2 "NAME FACTOR"
  use_run
  typing_parse
  open_docs_parse
  local reads=false
  [ -z "${OPT[reads-only]:-}" ] || reads=true
  [ -z "${OPT[schedule]:-}" ] || [ -z "${OPT[duration]:-}" ] ||
    die "step: --schedule sets the window, so give it without --duration"
  run_step "${POS[0]}" "${POS[1]}" "${OPT[duration]:-10m}" "$reads" steps "${OPT[schedule]:-}"
}

cmd_series() {
  parse "namespace run duration" "" "$@"
  positional 0 "no positional arguments"
  use_run
  local d=${OPT[duration]:-10m}
  valid duration "$d" || die "--duration '$d' is not a whole number of s, m or h"
  run_series "$d"
  refine_run "$d"
}

cmd_soak() {
  parse "namespace run duration" "" "$@"
  positional 0 "no positional arguments"
  use_run
  run_step 10x-hour 10 "${OPT[duration]:-60m}" false soak
}

cmd_db_size() {
  parse "namespace run" "" "$@"
  positional 2 "CPU MEMORY (for example 4 15Gi)"
  valid cpu "${POS[0]}" || die "db-size: CPU '${POS[0]}' is not a whole number of cores"
  valid memory "${POS[1]}" || die "db-size: MEMORY '${POS[1]}' is not a whole number of Gi (for example 15Gi)"
  use_run
  require_own_issuer
  ensure_daemons
  resize_postgres "${POS[0]}" "${POS[1]%Gi}"
}

cmd_redeploy() {
  parse "namespace run dispatch-commit" "" "$@"
  positional 0 "no positional arguments"
  local commit=${OPT[dispatch-commit]:-} image
  [ -n "$commit" ] || die "redeploy: --dispatch-commit is required"
  valid commit "$commit" || die "redeploy: --dispatch-commit '$commit' is not a full 40-hex commit sha"
  use_run
  require_own_issuer
  prebuilt_valid LOADTEST_CLUSTER_CHECKER redeploy
  image=$(image_for_commit "$commit")
  ensure_daemons
  # shellcheck disable=SC2016 # $c and $i are jq's variables
  state_set '.dispatch_commit = $c | .images.dispatch = $i' --arg c "$commit" --arg i "$image"
  scale_to dispatch 0
  apply_manifest dispatch.yaml
  note "Dispatch now runs $image (commit $commit)"
  if [ -n "${LOADTEST_CLUSTER_CHECKER:-}" ]; then
    install -m 755 -- "$LOADTEST_CLUSTER_CHECKER" "$STORED_ORDER_BIN" ||
      die "redeploy: copying the prebuilt checker $LOADTEST_CLUSTER_CHECKER (LOADTEST_CLUSTER_CHECKER) failed"
    # shellcheck disable=SC2016 # $c and $s are jq's variables
    state_set '.stored_order = {dispatch_commit: $c, built_from: $c, overlay_source: null, overlay_files: [], registration: null,
      renderer_matches: true, sha256: $s, prebuilt: true}' --arg c "$commit" --arg s "$(sha256_of "$STORED_ORDER_BIN")"
    note "the stored-order checker is now the prebuilt $LOADTEST_CLUSTER_CHECKER, named as dispatch commit $commit's (sha256 $(state .stored_order.sha256))"
  elif [ "$(state '.stored_order.dispatch_commit // empty')" != "$commit" ]; then
    note "WARNING: the stored-order checker was built for dispatch commit $(state '.stored_order.dispatch_commit // "none"'), not $commit: its renderer may differ from this Dispatch's, so each step's stored-order.json records renderer_matches false"
  fi
  if db_exists dispatch_seed; then
    reset_copy "$RUN_DIR/logs/redeploy-$commit-reset.json"
  else
    start_copy
  fi
}

# collect: the run's own outputs, read from its directory on this pod. It reaches no pod of the
# copy (collect_run runs loadgen on this pod and uploads with dispatch), so its run is the one
# --run names even when the lock names another: a worker whose run is down packs and uploads it
# while the next run holds the namespace.
cmd_collect() {
  parse "namespace run upload-issue" "" "$@"
  positional 0 "no positional arguments"
  local issue=${OPT[upload-issue]:-}
  [ -z "$issue" ] || valid issue "$issue" || die "--upload-issue '$issue' is not an issue key"
  use_run any-run
  collect_run "$issue"
}

cmd_replay_prepare() {
  parse "namespace run manifest from-dir" "" "$@"
  positional 0 "no positional arguments"
  local manifest=${OPT[manifest]:-$REPLAY_MANIFEST} from_dir=${OPT[from-dir]:-} why
  replay_manifest_valid "$manifest"
  why=$(replay_seed_refusal "$manifest")
  [ -z "$why" ] || die "replay-prepare: $why; refusing before it touches the copy"
  # The manifest names no issue; the operator does, and the parts are read from it.
  [ -n "${LOADTEST_REPLAY_ISSUE:-}" ] ||
    die "replay-prepare: LOADTEST_REPLAY_ISSUE is not set: set it to the issue the replay's parts are file artifacts of (the manifest names none); refusing before it touches the copy"
  [ -z "$from_dir" ] || [ -d "$from_dir" ] || die "replay-prepare: --from-dir $from_dir is not a directory"
  use_run
  replay_prepare_run "$manifest" "$from_dir"
}

cmd_replay() {
  parse "namespace run from to typing-peers typing-rate typing-docs open-docs" "typing" "$@"
  positional 1 "NAME"
  use_run
  typing_parse
  open_docs_parse
  run_replay "${POS[0]}" "${OPT[from]:-0}" "${OPT[to]:-39m}" replay
}

# open-docs: the open-documents drive alone (see the header); its flags are refused before the
# run is read, and open_docs_run refuses the rest before it touches the copy.
cmd_open_docs() {
  parse "namespace run multiple warmup duration updates-per-minute" "" "$@"
  positional 1 "NAME"
  local name=${POS[0]} multiple=${OPT[multiple]:-} warmup=${OPT[warmup]:-5m} duration=${OPT[duration]:-1h} rate=${OPT[updates-per-minute]:-1}
  valid step "$name" || die "step name '$name' may hold only letters, digits, '.', '_' and '-'"
  [ -n "$multiple" ] || die "open-docs: --multiple is required: how many times the drive holds the reading's documents open, a whole number from 1 to 100"
  valid multiple "$multiple" || die "open-docs: --multiple '$multiple' is not a whole number from 1 to 100"
  valid offset "$warmup" || die "open-docs: --warmup '$warmup' is not 0 or a whole number of s, m or h"
  valid duration "$duration" || die "open-docs: --duration '$duration' is not a whole number of s, m or h"
  positive_rate "$rate" ||
    die "open-docs: --updates-per-minute '$rate' is not a number of updates per minute above 0 (for example 1 or 0.5)"
  use_run
  open_docs_run "$name" "$multiple" "$warmup" "$duration" "$rate"
}

# status: the lock, the run (its PID namespace and its hold), its daemons and its pods.
cmd_status() {
  parse "namespace run" "" "$@"
  positional 0 "no positional arguments"
  local lock run=${OPT[run]:-} name hold pid
  lock=$(kube_lock_get)
  if [ -n "$lock" ]; then
    jq -r '.data | "lock: run \(.run), holder pod \(."holder-pod") (uid \(."holder-uid"), issue \(.issue)), started \(.started), heartbeat \(.heartbeat)"' <<<"$lock"
    printf 'heartbeat age: %s s\n' "$(heartbeat_age "$(jq -r .data.heartbeat <<<"$lock")")"
    [ -n "$run" ] || run=$(jq -r .data.run <<<"$lock")
  else
    printf 'lock: none in %s\n' "$NS"
  fi
  [ -n "$run" ] || return 0
  valid run "$run" || die "run id '$run' is not one cluster.sh makes"
  set_run "$run"
  if [ -f "$STATE" ]; then
    jq -r '"run \(.run): commit \(.dispatch_commit), Postgres \(.postgres.tier), created \(.created)"' "$STATE"
    printf 'run directory: %s\n' "$RUN_DIR"
    if pid_ns_foreign; then
      printf 'PID namespace: %s, not this one (%s): only the role that ran up can drive this run; status and down work from here\n' "$PID_NS_RECORDED" "$PID_NS_HERE"
    fi
    hold=$(hold_until)
    if [ -z "$hold" ]; then
      printf 'hold: none\n'
    elif ((EPOCHSECONDS < hold)); then
      printf 'hold: until %s (%s s left; cluster.sh hold --namespace %s --for DURATION extends it)\n' "$(hold_at "$hold")" "$((hold - EPOCHSECONDS))" "$NS"
    else
      printf 'hold: expired at %s (%s s ago)\n' "$(hold_at "$hold")" "$((EPOCHSECONDS - hold))"
    fi
    for name in heartbeat sampler; do
      if pid=$(daemon_pid "$name"); then printf '%s: running (pid %s)\n' "$name" "$pid"; else printf '%s: not running\n' "$name"; fi
    done
  else
    printf 'run %s has no directory in %s on this pod\n' "$run" "$CLUSTER_ROOT"
  fi
  kube get pods -l "$RUN_LABEL=$run" -o wide || die "kubectl could not list the run's pods"
}

cmd_down() {
  parse "namespace run" "" "$@"
  positional 0 "no positional arguments"
  local lock lock_run="" run=${OPT[run]:-} holder
  lock=$(kube_lock_get)
  [ -z "$lock" ] || lock_run=$(jq -r '.data.run // ""' <<<"$lock")
  if [ -z "$run" ]; then
    [ -n "$lock_run" ] || die "down: namespace $NS has no lock ConfigMap $LOCK; name the run to remove with --run"
    run=$lock_run
    valid run "$run" || die "down: the lock names run '$run', which is not one cluster.sh makes"
    if [ "$(jq -r '.data."holder-uid" // ""' <<<"$lock")" != "${POD_UID:-}" ] || [ ! -f "$CLUSTER_ROOT/$run/state.json" ]; then
      note "down: the lock is held by another run:"
      holder=$(jq -r '.data | "run \(.run), holder pod \(."holder-pod") (uid \(."holder-uid"), issue \(.issue)), heartbeat \(.heartbeat)"' <<<"$lock")
      note "  $holder"
      die "down: refusing to remove another run's copy and lock; pass --run $run to remove them"
    fi
  fi
  valid run "$run" || die "down: run id '$run' is not one cluster.sh makes"
  set_run "$run"
  if [ -n "$lock_run" ] && [ "$lock_run" != "$run" ]; then
    note "down: the lock names run $lock_run, not $run; it stays, and only run $run's objects go"
  fi
  down_run
}

# hold: set or extend the hold on the run that is up, so its heartbeat renews the lock while no
# command of it runs. It starts the run's daemons again when they stopped before it.
cmd_hold() {
  parse "namespace run for" "" "$@"
  positional 0 "no positional arguments"
  local d=${OPT[for]:-$KEEP_FOR_DEFAULT}
  valid duration "$d" || die "hold: --for '$d' is not a whole number of s, m or h (for example 2h)"
  use_run
  hold_set "$(duration_seconds "$d")"
  ensure_daemons
  note "run $RUN is held until $(hold_at "$(hold_until)") ($d from now): its heartbeat renews the lock with no command of it running. cluster.sh hold --namespace $NS --for DURATION extends it; cluster.sh down --namespace $NS --run $RUN removes the copy."
}

cmd_all() {
  parse "namespace storage-class dispatch-commit pg-major production-repo pg-volume dispatch-memory listener-image stored-order-source stored-order-checker-commit browsertype-commit profile manifest upload-issue keep-for" "keep" "$@"
  positional 0 "no positional arguments"
  local step_d hour_d replay_to refine collect_rc issue=${OPT[upload-issue]:-} manifest=${OPT[manifest]:-$REPLAY_MANIFEST} why
  case ${OPT[profile]:-} in
    quick) step_d=2m hour_d=5m replay_to=5m refine=false ;;
    full) step_d=10m hour_d=60m replay_to=39m refine=true ;;
    *) die "all: --profile quick or --profile full is required" ;;
  esac
  ALL_KEEP=${OPT[keep]:-}
  ALL_KEEP_FOR=${OPT[keep-for]:-$KEEP_FOR_DEFAULT}
  [ -n "$ALL_KEEP" ] || [ -z "${OPT[keep-for]:-}" ] ||
    die "all: --keep-for is valid only with --keep: without --keep the run is torn down at the end, so there is nothing to hold"
  valid duration "$ALL_KEEP_FOR" || die "all: --keep-for '$ALL_KEEP_FOR' is not a whole number of s, m or h (for example 2h)"
  [ -z "$issue" ] || valid issue "$issue" || die "--upload-issue '$issue' is not an issue key"
  replay_manifest_valid "$manifest"
  # A seeded manifest runs the replay phases, whose parts are file artifacts of the operator's
  # issue; a null-seed manifest skips them and needs none.
  [ "$(jq '.seed == null' "$manifest")" = true ] || [ -n "${LOADTEST_REPLAY_ISSUE:-}" ] ||
    die "all: LOADTEST_REPLAY_ISSUE is not set: set it to the issue the replay's parts are file artifacts of (the manifest names none)"
  RUN_TAKEN=""
  trap all_exit EXIT
  up_run
  seed_run
  run_series "$step_d"
  pack_phase series "$issue"
  if [ "$refine" = true ]; then
    go_on "the refinement" refine_run "$step_d"
    pack_phase refinement "$issue"
  else
    note "skipped phase refinement: profile quick runs no refinement steps"
  fi
  run_step_logged 10x-hour 10 "$hour_d" false soak
  pack_phase soak "$issue"
  # The replay on the 16 vCPU database, then on the 4 vCPU one after its 1x step.
  local replay_ready=false
  why=$(replay_seed_refusal "$manifest")
  if [ -n "$why" ]; then
    note "skipped phase replay-prepare: $why"
    note "skipped phase replay r16: replay-prepare was skipped, so there is no template $REPLAY_TEMPLATE"
  else
    isolated replay_prepare_run "$manifest" ""
    if ((ISOLATED_RC == 0)); then
      replay_ready=true
      run_replay_logged r16 0 "$replay_to" replay
      pack_phase replay "$issue"
    else
      why="replay-prepare did not complete (exit $ISOLATED_RC)"
      note "skipped phase replay r16: $why"
    fi
  fi
  isolated resize_postgres 4 15
  if ((ISOLATED_RC == 0)); then
    run_step_logged 1x-db4 1 "$step_d" false db4
  else
    note "db-size 4 15Gi failed (exit $ISOLATED_RC); step 1x-db4 is skipped"
  fi
  pack_phase db4 "$issue"
  if [ "$replay_ready" = true ]; then
    run_replay_logged r4 0 "$replay_to" replay
    pack_phase replay "$issue"
  else
    note "skipped phase replay r4: $why"
  fi
  isolated collect_run "$issue"
  collect_rc=$ISOLATED_RC
  if [ -z "$ALL_KEEP" ]; then
    down_run
    RUN_TAKEN=""
  fi
  ((collect_rc == 0)) || die "all: collect ended with exit $collect_rc; its messages above name what failed"
}

# all_exit: all's trap: up's scratch directory for the checker removed; any exit with a run taken
# runs down, unless --keep, which instead holds the run for --keep-for, so its heartbeat renews the
# lock while the caller types steps and replays and no up of another worker calls it stale.
all_exit() {
  local rc=$?
  trap - EXIT
  checker_tmp_remove
  if [ -n "${RUN_TAKEN:-}" ] && [ -z "${ALL_KEEP:-}" ]; then
    note "all: exiting with status $rc; tearing run $RUN down (--keep skips this)"
    isolated down_run
    ((ISOLATED_RC == 0)) || note "all: down failed; run: cluster.sh down --namespace $NS --run $RUN"
  elif [ -n "${RUN_TAKEN:-}" ]; then
    if hold_set "$(duration_seconds "$ALL_KEEP_FOR")"; then
      note "all: --keep: run $RUN stays up, held until $(hold_at "$(hold_until)") (--keep-for $ALL_KEEP_FOR): until then its heartbeat renews the lock with no command running, so no other worker's up calls it stale. cluster.sh hold --namespace $NS --for DURATION extends the hold."
    else
      note "all: --keep: run $RUN stays up, with no hold: it has no directory in $CLUSTER_ROOT on this pod"
    fi
    note "all: cluster.sh down --namespace $NS --run $RUN removes run $RUN"
  fi
  exit "$rc"
}

main() {
  CMD=${1:-}
  [ $# -eq 0 ] || shift
  case $CMD in
    up) cmd_up "$@" ;;
    seed) cmd_seed "$@" ;;
    step) cmd_step "$@" ;;
    series) cmd_series "$@" ;;
    soak) cmd_soak "$@" ;;
    db-size) cmd_db_size "$@" ;;
    redeploy) cmd_redeploy "$@" ;;
    replay-prepare) cmd_replay_prepare "$@" ;;
    replay) cmd_replay "$@" ;;
    open-docs) cmd_open_docs "$@" ;;
    collect) cmd_collect "$@" ;;
    status) cmd_status "$@" ;;
    down) cmd_down "$@" ;;
    all) cmd_all "$@" ;;
    hold) cmd_hold "$@" ;;
    _heartbeat) cmd__heartbeat "$@" ;;
    _sampler) cmd__sampler "$@" ;;
    *) usage ;;
  esac
}

# render-nats.sh and cluster.test.sh source this file for its functions.
if [[ ${BASH_SOURCE[0]} == "$0" ]]; then
  main "$@"
fi
