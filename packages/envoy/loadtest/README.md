# Dispatch load test (`loadtest/`)

This package reproduces the load of the 2026-10-26 Dispatch outage on one 2-core machine. It runs
a local stack (Postgres, a latency proxy, NATS, the Envoy listener and Dispatch, all built from this
checkout), puts a measured load on it and writes tables of what happened.

- The outage-load reproduction report of 2026-10-27 (the root report, below), which ran on a
  2-vCPU pod, is the source of the tables' shape. This harness is the committed form of the
  harness that report used.

The harness measures. It changes no Dispatch, listener or outbox code. A fix of the outage runs the
same step before and after its change, and compares the two rows.

## Files

| File | What it is |
| --- | --- |
| `main.go` | The `loadgen` binary: subcommands `proxy`, `seed`, `seed-refs`, `seed-polls`, `refs-shape`, `refs-fetch`, `run`, `loop-seed-plan`, `loop-seed-write`, `loop-seed-check`, `loop-seed-export`, `plan-docs`, `tables`, `seed-finish`, `stub-embed`, `cgroup-merge`, `vm-sample`, `cloudsql-cpu`, `pg-statements`, `pg-size`, `curves`, `step-check`, `server-latency`, `codepaths`, `backlog`, `restart-report`, `series-sessions`, `open-docs-day`, `open-docs`, `open-docs-series`, `open-docs-judge`, `trigger-sql`, `box-busy`, `replay-fetch`, `replay-pack`, `replay-unpack`, `replay-verify-bundle`, `replay-seed`, `replay-check-seed`, `replay-checksum`, `replay-logical-dump`, `replay-plan` |
| `api.go` | The Dispatch HTTP client, with the request trace that gives the arrival time; the refusal code of a failed answer and the class of a connection-level failure; `callRaw` sends a body of any type (a multipart upload), and `callKeyed` and `callRetryKeyed` send a write under an idempotency key |
| `seed.go` | The seed: 4 projects, 1,000 issues and 8,000 comments through Dispatch's API, and `seed.json` |
| `seedfinish.go` | `loadgen seed-finish`: the steps after the seed (the wait for the outbox, the wait for the block-index backfill, `vacuum analyze`, the commit-time trigger), which `stack.sh seed` and `cluster.sh seed` both run |
| `refs.go` | The reference seed: the plan of 1,000 cited documents and their citations, the writes, the shape check (`refs-shape`) and the answer fetch (`refs-fetch`) |
| `seed_polls.go` | `loadgen seed-polls`: the polls run's fixtures planned from `seed.json`, written through Dispatch, read back, and recorded in `polls-seed.json` (The polls run, below) |
| `seed_polls_write.go` | Its writes: each fixture class through Dispatch's API under an idempotency key, and the id of a write that landed with no answer to give, read back from its route's own list |
| `seed_polls_check.go` | Its waits for Dispatch's settlement of the block asks and the copied_from tuples, and its read-back of every fixture class before it writes `polls-seed.json` |
| `loopseed.go` | `loadgen loop-seed-plan`: the Verified Linux spec loop's own seed, planned from `proposals-64796913-byid.tsv` alone, with no stack and no network, under the caps a Dispatch document and a comment body have (The spec loop's seed, below). `-rehearsal n` cuts the plan to its first n proposals. `loopseed_test.go` pins the totals and the cut. |
| `loopseed_write.go` | `loadgen loop-seed-write`: that plan sent through Dispatch's API — the project, one issue per proposal, its part documents in order, the requirement threads anchored on their own quote rows with their replies and resolves, and each live proposal's review pages and review index. Every created object is recorded in `public.loadtest_loop_ids` the moment it exists, so a second run of the same plan writes exactly the objects that map lacks; a refusal is counted by route and error code and the run goes on. |
| `loopseed_check.go` | `loadgen loop-seed-check`: what a seeded database holds of a plan, beside what the plan expected, one line per check. Every expected number comes from the plan file, so a rehearsal checks against its own totals. |
| `loopseed_export.go` | `loadgen loop-seed-export`: `loopseed.seed.json`, which `loadgen run -loop-seed` reads — per proposal its issue key, its part documents with the last marked, its spare quote rows, its review pages and index, a capped sample of its open and resolved thread ids, and its requirement-id count. It is also this package's reader of that file and the weighted draw a step lands a read or a write with. |
| `proposals-64796913-byid.tsv` | The seed's source: one row per proposal of the spec loop, by requirement id, as the loop held them on 2026-10-26. Its verified totals are the seed's identity, and a file that disagrees with one of them is refused by that total's name rather than planned under this seed's name. |
| `stubembed.go` | `loadgen stub-embed`: Dispatch's own Azure embeddings contract, served over https with a certificate it writes, for a deployment that has no Azure resource (The embedding gate and the stub embedder, below) |
| `run.go` | One step: its phases (the dashboard probe, the window, the dashboard streams, the event and request generators on one open-loop schedule, the probes) and `summary.json` |
| `schedule.go` | The `-schedule` parser and the rate plan that the open-loop schedule follows |
| `recovery.go` | The recovery after the schedule's last drop, in 10 s windows |
| `pacing.go` | What the generators sent against their schedule, per second, and the largest lateness of an arrival of each kind (`arrivals.json`), and the set-aside rule over it (`summary.json` `pacing`, `set_aside`): its threshold `overScheduleLimit`, its smallest judged schedule `minJudgedSchedule`, its lateness tolerance `lateTolerance` (an arrival at most 100 ms late counts in its scheduled second), and its refusal to judge a step that recorded nothing scheduled of a kind it was to send (`paceTargets`; The set-aside rule, below) |
| `accept.go` | The 1 s sampler of the API listener's accept backlog (`/proc/net/tcp` and `tcp6`) and the box's TCP opens (`/proc/net/snmp`): `accept-backlog.json` and `summary.json` `accept` (The set-aside rule, below) |
| `plandocs.go` | `loadgen plan-docs`: the documents a step's in-window edits and uploads plan the most versions for, from `seed.json` and the step's own flags, without a stack (The load, below) |
| `pgclock.go` | `meta.json`'s `pg_clock`: Postgres's clock against `loadgen`'s, from 10 timed reads at the step's start and after its window |
| `copymeta.go` | `loadgen run -copy-meta`: the cluster copy's description, which `meta.json` records under `copy` |
| `sessions.go` | The simulated sessions: their NATS subscriptions and receipts, their listener registrations and heartbeats |
| `relay.go` | Consumer delivery of the simulated sessions, the only way a session is delivered to: relay frames, their replies and receipts, `relay-frames.csv`, and the pull-request spy |
| `loopsessions.go` | The spec loop's own sessions (`loadgen run -unit-starts`): the short-lived unit sessions, one per proposal, and the one driver session, their registrations, heartbeats, exit messages and the four times the delivery join reads a session's life from (Sessions, below) |
| `backlog.go` | `loadgen backlog`: the publisher of a session backlog, for the listener restart (The listener restart, below) |
| `restartreport.go` | `loadgen restart-report`: one restart run's backlog times and duplicate verdicts |
| `events.go` | The five write kinds, the event mix and each write's plan |
| `marker.go` | The write marker `lgm<nonce><counter>x`: its format, the run's nonce and the parse that keeps one run's markers |
| `routes.go` | The route-mix file parser and the request paths |
| `delivery.go` | The join of writes, database commits and receipts into delivery latencies, and `lost-pairs.json` (Sessions, below) |
| `sample.go` | The 5 s sampler: CPU, RSS, Postgres connections, goroutines, pool waiters, Dispatch's `/metrics`, NATS `/varz`, and the heap every 15 s under `-heap-samples`. The transaction-id probe. |
| `metrics.go` | The parser of Dispatch's Prometheus `/metrics` text, and its summary for the Pools and admission table |
| `lockprobe.go` | The one-second sampler of the commit-order lock |
| `locksampler.go` | The 1 s sampler of every ungranted lock in `pg_locks` |
| `xactsampler.go` | The 10 ms sampler of `pg_stat_activity` that times how long each Dispatch transaction holds a transaction id (`-xact-interval`) |
| `pgpoll.go` | The poll loop of the lock probes and the transaction-id hold sampler (`pollPG`) and of the room sampler (`poll`), and the error policy of the probes' reads, which the 5 s sampler shares: failed reads are counted, the first three are logged, and so is their total past three |
| `live.go` | The dashboard live sockets' reader of `GET /ws/live` event frames, and the live frame latencies |
| `editors.go` | The browser-editor workload: Yjs peers on the document websocket, the relay latency and the durable-latency probe (Editors, below) |
| `rooms.go` | The document rooms' measurements: the 100 ms sampler of the connections rooms hold, and the window's readings of the proxy's wire counts, `dispatch_rooms` and `artifact_versions` (Document rooms, below) |
| `opendocs.go` | `loadgen open-docs`, the open-documents drive: it holds a whole-number multiple of the reading file's documents open on one Dispatch, each of its row's size with its row's sockets, each socket an editor of `editors.go` that types at the drive's rate, and writes `open-docs.json` (Open documents, below) |
| `opendocs_lines.go` | The document sockets' access lines: the parse of Dispatch's access line; the readers of Cloud Logging (`entries:list`), of the extract file (`-lines`) and of Dispatch's own stderr text (`-access-log`), each of which drops a copied entry; the extract's writer (`-lines-out`); the count of open documents by R1's rule, and a day's `peak.json` |
| `opendocs_monitoring.go` | Each Dispatch pod's memory over a day from Cloud Monitoring (working set, limit and restart count), the memory extract (`-memory`, `-memory-out`), and a day's memory readings each 60 s |
| `opendocs_mix.go` | The reading file: its form, its size and socket bands, and the checks `open-docs` makes of it |
| `opendocs_series.go` | `series.json`, the series form the judge reads, and `loadgen open-docs-series`: one run of the drive as a series each 15 s, with its completeness gate |
| `opendocs_day.go` | `loadgen open-docs-day`: one production day as a series, its `peak.json` and, with `-dispatch-url`, the reading file; and the read of a document's size at an instant |
| `opendocs_judge.go` | `loadgen open-docs-judge`: one series judged by eight clauses, into `judge.txt` and `open-docs-judge.json` |
| `open-docs-2026-11-30.json` | The reading file: production's peak of open documents of 2026-11-30 (35 documents at 23:13:45Z, 49 sockets), each of those documents' size and sockets, their size and socket bands, and the source and its query. The binary carries it, and `open-docs` holds its rows when `-mix` is not given. |
| `sse.go` | The reader of `GET /api/v1/events`, the dashboard's stream on a Dispatch build that serves no `/ws/live` (The dashboard stream, below) |
| `dashboard.go` | The probe that chooses between the two, once, before the window |
| `reconnect.go` | The live sockets' loop, with `-live-resume` the dashboard's reconnect, the stale sockets and the refetch, and the reconnect table's numbers |
| `restart.go` | `-restart-at`: `stack.sh restart-dispatch` inside the window, and the CPU in the minute after it |
| `mentions.go` | `-mention-frac`: the mentions of the comment writes, and their write latencies |
| `proxy.go` | The TCP latency proxy toward Postgres, and toward the listener for `--envoy-rtt`, and its wire-count endpoint |
| `pgwire.go` | The proxy's reading of the Postgres wire protocol: round trips, room work and the timing of version inserts |
| `tables.go` | `TABLES.md` from one or more `summary.json` files, the pprof tops and the goroutine summary |
| `cgroup.go` | `loadgen cgroup-merge`: a step's `cgroup.json` from the cluster sampler's `cgroup.jsonl` (cores, working set and per-minute figures per container, and the sampler-gap failure) |
| `vmsample.go` | `loadgen vm-sample`: one long-lived ssh per virtual machine, each running `vm/sample.sh`, every reading appended to the `cgroup.jsonl` that `cgroup-merge` already merges |
| `cloudsqlcpu.go` | `loadgen cloudsql-cpu`: a step's Cloud SQL instance CPU and memory over its window, from Cloud Monitoring's `database/cpu/utilization` and `database/memory/total_usage` at their own 60 s alignment, as `cloudsql-cpu.json`. It is where the database's cores and bytes come from when the database is an instance and not a container, and pass criterion (h) reads it. |
| `pgstats.go` | `loadgen pg-statements` and `loadgen pg-size`: the step's own `pg-statements.json` (the window's slowest statements, after a reset at its start, and the lock waits its samples of `pg_locks` saw) and `pg-size.json` (the database's size before and after the load) |
| `cgrouptables.go` | How `tables` and `curves` read a step's `cgroup.json` and `step-failed.json` |
| `curves.go` | `loadgen curves`: `CURVES.md`, `curves.csv`, `KNEES.md` and `refine.txt` from cluster step directories (the pass rule, the knee rule and the refinement factors) |
| `stepcheck.go` | `loadgen step-check`: one step directory judged against acceptance A3 of dispatch://INFRA-988, one line per clause, exit 1 on a failed one (The step directory, below) |
| `server_latency.go` | `loadgen server-latency`: the server's time per route from a step's `dispatch.log` request lines, its verdict per route, and with `--scheduled` each listed route's 200s against the generator's schedule (The polls run, below) |
| `curvetrend.go` | `TREND.md`: the hour step's least-squares trend of Dispatch's cores, working set and heap |
| `codepaths.go` | `loadgen codepaths`: `CODEPATHS.md` and `codepaths.json`, Dispatch's CPU and memory by code path beside the outage |
| `outage-2026-10-26-buckets.csv` | Production's 10-minute buckets of the outage (Dispatch's cores and memory, mean and max), the default of `codepaths -outage-buckets` |
| `guard.go` | `stack.json`, the endpoint flags and the check that every endpoint is the stack's own |
| `util.go` | Helpers that several files share: the sleep, the profile fetch, the JSON file write and the collector of a step's records |
| `replay_bundle.go` | The replay bundle: a project's state at an instant plus its window of writes (`state.json`, `docs/`, `window.jsonl`, `created-docs/`, `roster.json`, `bundle.meta.json`), with each document's listed version sizes, the open and answered asks and the resolved typed ask blocks still in their document's text (with the resolution), the version each typed ask block's answer or resolve landed at, and the current blocks of every anchored document; `readBundle`, which verifies every file's sha256, and `keepIssue`, the per-issue sample |
| `replay_fetch.go` | `loadgen replay-fetch`: reads a project's issues, event logs, artifact listings, document texts and anchored documents' blocks from a Dispatch, read-only (`DISPATCH_URL`, `DISPATCH_TOKEN_FILE`), caches every response under `<out>/raw/` |
| `replay_reconstruct.go` | What `replay-fetch`'s cached logs, listings and texts make of a bundle: the state at the instant, the window, each document's version sizes and blocks, the roster, the counts and the anchor rules |
| `replay_pack.go` | `loadgen replay-pack` and `replay-unpack`: a bundle (not `raw/`) as deterministic zstd tar parts, and back |
| `replay_get.go` | `loadgen replay-verify-bundle`: `readBundle` on an unpacked bundle (every file against `bundle.meta.json`'s sha256), then one line of counts; `stack.sh replay-get`'s last check |
| `replay-2026-10-26.json` | The replay manifest (The replay, below): the bundle's and the seed dump's parts, each a file artifact of the replay's issue (`LOADTEST_REPLAY_ISSUE`; the manifest names no issue) with its slug, version, bytes and sha256 |
| `replay_seed_plan.go` | What the replay seed sends, decided from the bundle alone: issue numbers and placeholders (`-keys-file`), which comments are recreated and in what order, the sentences an anchor may fall back to, approval and issue-field mappings |
| `replay_anchor.go` | The rest of the seed's pure decisions: `chooseAnchor`, where an anchor lands (its logged quote, else a sentence of its logged block or of the nearest surviving one), which the replay source calls as `substituteAnchor`; and `planHistory`, the size of every synthetic version so each changes as many bytes as production's, built from a padding paragraph and a removed run of sections |
| `replay_seed.go` | `loadgen replay-seed`: recreates a bundle's state through Dispatch's API, mapping every logged id to its local one in `public.loadtest_replay_ids` and each anchor's rule in `public.loadtest_replay_anchors` as it goes, so a killed seed resumes; `-ops-log` writes one CSV row per write with Dispatch's CPU ticks around it |
| `replay_seed_asks.go` | The seed's step 4 and step 5: an issue's asks (each one's thread, its answer and the version the answer landed at) and then its fields and claim |
| `replay_seed_ids.go` | `public.loadtest_replay_ids`, the cached logged-to-local id map the seed writes as it goes and a resumed seed reads |
| `replay_check.go` | `loadgen replay-check-seed` (each seeded document's version, version size changes, open anchored items, text and anchors against the bundle, the open-anchored-root distribution of the window's written documents, and `-out`, the results file stack.sh keeps) and `replay-checksum` (row counts and an md5 of the versions and comment bodies) |
| `replay_dump.go` | `loadgen replay-logical-dump` (a seed with every uuid and timestamp masked, for `cmp`) |
| `replay_plan.go` | The replay request source's plan (`loadgen run -source replay`, The replay below): the pure plan of a bundle's window (transactions, issue sampling, each logged write's CLI requests, read actions) and `loadgen replay-plan` |
| `replay_run.go` | The replay's sending (`loadgen run -source replay`): the setup taken from the bundle before the step, id resolution through `public.loadtest_replay_ids` and the run's own responses, one connection and one 60 s deadline per action |
| `replay_edit.go` | The replay's edit ops: from the logged diff (`replace` of changed words, `insert` of an added paragraph) or substitutes, each one Dispatch 35efd326's edit route accepts on the client's text (The replay below); `TestReplayEditsBundle` (with `LOADTEST_REPLAY_BUNDLE`) replays every edit `replay-plan` plans at rate 1 against a model of those rules |
| `replay_record.go` | The replay's per-run record: `summary.json` `replay` (Dispatch's CPU over the window from `/proc`, cores at the full rate, idle-corrected, drain, writes, saturation) and `meta.json` `replay` |
| `replay-seed-len16.patch` | The allocation-free `len16` that `stack.sh replay-seed` applies to Dispatch at 35efd326 for the seed, with its tests (The replay, below) |
| `zz_loadtest_pprof.go.txt` | The pprof listener a Dispatch tree without `cmd/dispatch/pprof.go` gets when `stack.sh` builds it from another commit |
| `commit-trigger.sql` | The commit-time trigger for the delivery latency from commit |
| `refs-sample-2026-10-27.json` | The reference seed's input: for each of 160 production issues sampled on 2026-10-27, the version count of every member of its references answer. 160 arrays of numbers, no issue key and no name. |
| `routes-2026-10-26-1719Z.txt` | The default route mix |
| `routes-spec-loop-2026-11-03.txt` | The spec loop's route mix: the seven routes of its driver's reads (Route mix, below) |
| `routes-spec-loop-sensitivity-2026-11-07.txt` | That mix with its two meaning searches served by the proposal's own comment listing, for INFRA-988's report (The sensitivity mix, below) |
| `routes-polls.txt` | The polls run's route mix: the question map and the answers poll at ten times production's mean rates (The polls run, below) |
| `testdata/request-lines-production.txt`, `testdata/request-lines-stack.txt` | Dispatch's request lines as production's log and a stack's `dispatch.log` wrote them, each with the command that captured it on its first lines, which `server_latency_test.go` reads |
| `testdata/summary-polls.json` | The `requests.routes` and `set_aside` of the polls capture step's `summary.json`, with the command that captured it, which `server_latency_test.go` reads |
| `stack.sh` | The local stack: `setup`, `start`, `seed`, `reset` (and `reset --replay`), `restart-dispatch`, `stop`, `status`, `build-info`, `loadgen`, `replay-seed-patch-check`, `replay-seed`, which seeds the LINUX replay, runs `replay-check-seed` and dumps the database only when it passed, and the replay's `replay-manifest`, `replay-get` and `replay-prepare` |
| `replay.sh` | The LINUX replay's `stack.sh` commands, sourced by it: `replay-seed-patch-check`, `replay-seed`, `replay-manifest`, `replay-get`, `replay-prepare` and the `reset --replay` that resets from a prepared template |
| `run-step.sh` | The one command for a named step |
| `run-series.sh` | The series of six steps, 0.25x to 10x |
| `polls-limits.sh` | The polls' limits at a base and a head commit on one seed, and the negative control (The polls run, below) |
| `polls-check.sh` | The polls steps' `--before-window` check: the poll fixtures' counts in the database that takes the load (The polls run, below) |
| `restart-step.sh` | One step whose listener is killed in the middle of the window, and its report (The listener restart, below) |
| `common.sh` | What the step scripts share, sourced by each: the `LOADTEST_ROOT`, `LOADTEST_SRC` and `LOADTEST_DISPATCH_SRC` paths, the run lock (One run at a time, below), and the setup, start, seed and migration check before a step. The CPU lists' checks (`check_cpu_lists`, which settles the generator's list against the pod's CPU quota with `generator_cpus`, `quota_cpus` and `cpu_quota`, and `check_cpu_affinity`, whose verdict that the pin binds is kept in `$LOADTEST_ROOT/affinity.json` for the rest of the boot; Environment, below), the server list's CPU count (`server_cpu_count`), Dispatch's `GOMAXPROCS` and its refusal (`gomaxprocs`), the refusal a step's `meta.json` gives (`gomaxprocs_refusal`), the wait for a step's window, which a step that ends without one ends at once with its not-run record (`wait_for_window`, `not_run_record`, `window_start`; Acting at a moment of the window, below), and the quiet-box gate before a step (`wait_for_quiet_box`, which reads the box with `box_busy_reading`; A quiet box before each step, Environment, below). Also the replay's download and verify of the manifest's parts, file artifacts of `LOADTEST_REPLAY_ISSUE` (`replay_fetch_parts`, `replay_get_bundle`), which `stack.sh replay-get` and `cluster/cluster.sh replay-prepare` both call |
| `*_test.go` | Unit tests. They need no Postgres and no NATS: `cd packages/envoy && go test ./loadtest/` |
| `testdata/opendocs/` | The captured, scrubbed fixtures of the open-documents commands' tests: Cloud Logging and Cloud Monitoring pages, Dispatch's own stderr text and an artifact answer. Its `README.md` gives the command that captured each file and what the scrub replaced. |
| `run-step.test.sh` | The test of the run lock, and of the refusals a step makes before its build: a `--replay` step's flags, CPU lists that overlap or that `taskset` refuses, a generator list too wide for the pod's CPU quota, and a `LOADTEST_GOMAXPROCS` (`--gomaxprocs`) other than the server list's CPU count; on a faked `stack.sh`, that a step beside the server list under a CPU quota runs `loadgen run` on the generator list `auto` gives, its list unset or `auto`, and on none without a quota; that a step `loadgen run` refused for a `GOMAXPROCS` other than that count closes on that refusal; that a step refused at a flag, at the lock another run holds, in its build, by its setup, at that refusal, or whose `loadgen run` ended before its window, leaves its not-run record, which never makes a later run of the step refuse it; that `wait_for_window` gives the start of the window a step opens, or the record within a second of the end of a step that opens none; and that the quiet-box gate, its readings faked through the faked `stack.sh`'s `loadgen box-busy`, starts a step on a quiet box at once, waits for a busy one and starts naming its readings, refuses one still busy past `LOADTEST_QUIET_WAIT` with every reading, the bar and the wait in its not-run record, and follows `LOADTEST_MAX_BUSY_BEFORE` and `LOADTEST_QUIET_WAIT`. It fakes `go` and `uv` and needs no stack: `cd packages/envoy && bash loadtest/run-step.test.sh` |
| `common.test.sh` | The test of `lock_root`: a series step keeps the lock after its parent dies, a refusal names the live holder, a token without the holder's descriptor is refused, a lock held by a process that this PID namespace cannot see is refused as held (never as free), a caller takes the lock once its holder has ended, two callers waiting at once never name each other as the holder, and a record of another PID namespace whose pid runs here is refused without naming that pid. Also of the ports, the CPU lists' checks, the pod's CPU quota from cgroup v2, cgroup v1 or neither (`cpu_quota`, `quota_cpus`) and the generator's list it sizes (`generator_cpus`: `auto` and an unset list beside the server list under a quota, a list too wide for the quota refused, and no quota changing nothing), the decision whether a CPU pin binds (`affinity_verdict`, driven with given times) and the check around it (`check_cpu_affinity`, its timings faked: three tries, and the verdict kept for its boot alone and never when refused), Dispatch's `GOMAXPROCS`: its default, the refusal of one that is not the server list's CPU count, and the refusal of a step whose `meta.json` records one (`gomaxprocs`, `gomaxprocs_refusal`), `wait_for_window`: the window start, never an earlier run's, and the not-run record within a second of the end of a step that opens no window, and the quiet-box gate (`wait_for_quiet_box`, its readings and pauses faked): a start at once on a reading at or under the bar, pauses of 30 s while the box is busier, the refusal past `LOADTEST_QUIET_WAIT` naming every reading, and both variables followed. It needs no stack: `cd packages/envoy && bash loadtest/common.test.sh` |
| `cluster/cluster.sh` | The load test on a full-size copy in a Kubernetes namespace (Running on a cluster copy, below) |
| `cluster/manifests/` | The copy's templates: `postgres.yaml`, `dispatch.yaml`, `listener.yaml`, `oidc-issuer.yaml` (the copy's own token issuer, Dispatch's identity at the copy's listener, below), `runner.yaml`, `secrets.yaml.tmpl`, and `nats.yaml`, the committed render of chart `nats/nats` 2.15.1 |
| `cluster/manifests/drive.yaml` | The Job the open-documents drive runs in on the cluster copy: one pod of 4 CPUs and 8Gi, apart from the runner (Open documents, below) |
| `cluster/render-nats.sh`, `cluster/nats-values.yaml`, `cluster/nats-2.15.1.tgz` | The render of `manifests/nats.yaml` from the chart's archive, vendored here so that no render downloads it and checked against its published sha256 before helm reads it, and from its values, with every image pinned by digest |
| `cluster/replay-residual.md` | What the replay on the copy does not reproduce: `loadgen codepaths -residual-notes` lists it under each replay's residual |
| `cluster/cluster.test.sh` | The test of `cluster.sh`. It fakes `kubectl`, `gh`, `curl`, `go`, `git`, `uv`, `dispatch`, `hostname` and `sleep` and needs no cluster: `cd packages/envoy && bash loadtest/cluster/cluster.test.sh <part>`. From `packages/envoy`, `bash loadtest/cluster/cluster.test.sh --parts` lists `refusals`, `path`, `all-quick`, `all-seeded`, `all-full`, `typing`, `open-docs`, `checker-quota`, `identity`, `units`, `daemons`, `stops` and `waits`. With no part or an unknown one, the harness exits 2. To run every part, each alone, and fail if any part fails, run from `packages/envoy`: `rc=0; for p in $(bash loadtest/cluster/cluster.test.sh --parts); do bash loadtest/cluster/cluster.test.sh "$p" \|\| rc=1; done; [ "$rc" = 0 ]`. When `go` is on PATH, section (h) in part `units` also renders `manifests/nats.yaml` again. That render runs the `helm` on PATH where it answers the version `render-nats.sh`'s `HELM` pins (v3.20.2; CI installs it with `.github/actions/install-helm`), and needs no network then; otherwise it runs that helm through `go run` and so needs go's module proxy. With no network and no such helm, part `units` fails at (h); when helm is in your module cache, run it with `GOPROXY=file://$(go env GOMODCACHE)/cache/download` |
| `vm/vm.sh` | The load test on the deployment of virtual machines (Running on the deployment, below) |
| `vm/sample.sh` | The sampler that runs on a load-test VM: one reading per watched container from its cgroup v2 files, and one for the machine from `/proc`, every `-i` seconds. `loadgen vm-sample` embeds it and sends it on ssh's standard input, so a VM needs nothing installed. |
| `vm/vm.test.sh` | The test of `vm.sh`. It fakes `ssh`, `docker`, `curl`, `psql`, `nc`, `loadgen`, `sleep` and the profiling tunnel's `ssh -N -L`, and needs no VM, no instance and no network. It runs in parts: `bash loadtest/vm/vm.test.sh --parts` prints them, and `bash loadtest/vm/vm.test.sh` with no part prints the loop that runs them all, each alone. A part runs the shared setup and its own cases in a temporary directory of its own, so parts can run beside each other: `cd packages/envoy && bash loadtest/vm/vm.test.sh <part>` |
| `vm/sample.test.sh` | The test of `sample.sh`. It fakes `getconf` and `sleep` and reads a prepared tree, so it needs no cgroup and no `/proc` of its own: `cd packages/envoy && bash loadtest/vm/sample.test.sh` |

This loop runs every part of `vm/vm.test.sh`, each alone, and fails when any part fails, as CI's
fourteen pool entries do. The subshell keeps its `exit` from ending your shell.

```sh
cd packages/envoy && (rc=0; for p in $(bash loadtest/vm/vm.test.sh --parts); do bash loadtest/vm/vm.test.sh "$p" || rc=1; done; exit "$rc")
```

## Requirements

- A Linux machine with 2 vCPUs, the shape of a Legion issue pod. The root report ran on such a
  pod: `nproc` 2, 19 GiB of memory, a gVisor sandbox. The samplers read `/proc`, so the harness
  runs on Linux only.
- No other heavy work on the machine during a step. `meta.json` records `box_busy_before`: the
  share of the box's CPU time that was busy over 5 s just before the step, from two `/proc/stat`
  reads. `run-step.sh` takes it before its reset, while Dispatch is stopped and the rest of the
  stack is idle (`loadgen box-busy`), so Dispatch's own start-up work is not in it; an idle box
  reads 0%. When it is above 10%, `run.log` warns that another process on the machine uses CPU; before it, `run-step.sh` waits for a box at most 10% busy and refuses the step when the box stays busier (A quiet box before each step, Environment, below). The
  load average proves nothing here: on gVisor `/proc/loadavg` always reads 0.00. Each Legion role
  runs in its own PID namespace, so the processes of other roles in the same pod are invisible to
  `ps` and to the sampler, but their CPU shows in this number.
- One run at a time on a `LOADTEST_ROOT` (One run at a time, below).
- The Go toolchain (`go`). `stack.sh setup` builds the binaries and installs `nats-server` with it.
  `loadgen tables` uses `go tool pprof`.
- `uv`. `stack.sh setup` installs Python 3.12 and the `pgserver` wheel (0.1.4) with it. The wheel
  holds Postgres 16.2 and pgvector. The harness uses no Docker.
- `gcc`, the compiler the wheel's `pg_config` names. The wheel holds no contrib extension, and
  Dispatch's migrations create `btree_gin`, so `stack.sh setup` builds it from PostgreSQL 16.2's
  source (each file checked against a pinned sha256) into the wheel's Postgres.
- `jq`, `curl` and `flock` (util-linux), and `taskset` (util-linux) when a CPU list is set
  (Environment, below).
- `git` is optional. Without it, `meta.json` and `seed.meta.json` record the build commit as
  `unknown`.
- Disk space under `LOADTEST_ROOT`. In the measured runs, each step directory held 20-25 MB, most
  of it `heap.txt`, and the Postgres data directory held about 520 MB: the seed template and the
  step's copy of it.

### Environment

| Variable | Default | What it sets |
| --- | --- | --- |
| `LOADTEST_ROOT` | `${TMPDIR:-/tmp}/dispatch-loadtest` | The directory that holds all the stack's state, binaries and step output. On a Legion pod, `$TMPDIR` is `/legion/scratch/tmp`, the issue's volume. |
| `LOADTEST_SRC` | The checkout that holds the script | The checkout that `stack.sh setup` builds `envoy-listener` and `loadgen` from, and `envoy-dispatch` unless `LOADTEST_DISPATCH_SRC` or `LOADTEST_DISPATCH_COMMIT` names another. |
| `LOADTEST_DISPATCH_SRC` | `LOADTEST_SRC` | The checkout that `stack.sh setup` builds `envoy-dispatch` from. It need not hold this package (Before and after across commits, below). `build-info`, `meta.json` and `seed.meta.json` record its commit. |
| `LOADTEST_PG_PORT` | `B + 10k` | The Postgres port. |
| `LOADTEST_PROXY_PORT` | `B + 1 + 10k` | The latency proxy port. |
| `LOADTEST_PROXY_STATS_PORT` | `B + 8 + 10k` | The latency proxy's wire-count port (`GET /stats`, Document rooms, below). |
| `LOADTEST_NATS_PORT` | `B + 2 + 10k` | The NATS client port. |
| `LOADTEST_NATS_MONITOR_PORT` | `B + 3 + 10k` | The NATS monitoring port (`/varz`). |
| `LOADTEST_LISTENER_PORT` | `B + 4 + 10k` | The Envoy listener port. |
| `LOADTEST_DISPATCH_PORT` | `B + 5 + 10k` | The Dispatch HTTP port. |
| `LOADTEST_PPROF_PORT` | `B + 6 + 10k` | The Dispatch pprof port (`DISPATCH_PPROF_PORT`). |
| `LOADTEST_METRICS_PORT` | `B + 7 + 10k` | The port the harness uses for #2402's `/metrics` listener. `stack.sh` sets `DISPATCH_METRICS_ADDR=127.0.0.1:<port>` and the 5 s sampler tries to scrape it. This tree's Dispatch does not listen there (Pools and admission, below): it reads no `DISPATCH_METRICS_ADDR` and serves `/metrics` on its own HTTP port (`cmd/dispatch` `dispatchHandler`), where `polls-limits.sh` reads it (The polls run, below). |
| `LOADTEST_ENVOY_PROXY_PORT` | `B + 9 + 10k` | The port of `envoy_proxy`, the latency proxy in front of the listener (`--envoy-rtt`). |
| `LOADTEST_PORT_RANGE_FILE` | `/proc/sys/net/ipv4/ip_local_port_range` | The file the ephemeral range is read from, which decides `B` and the ports `stack.sh` refuses (below). Another file is for a test of a range this machine does not have. |
| `LOADTEST_PROXY_RTT` | `1ms` | The round trip that the proxy adds, as a Go duration. Read when the proxy starts. |
| `LOADTEST_PG_DIRECT` | unset (`1` for a `--replay` step) | `1` connects Dispatch to Postgres directly, without the proxy. Read when Dispatch starts, so set it on `run-step.sh`. `stack.json` and `meta.json` record it as `pg_direct`. |
| `LOADTEST_ENVOY_RTT` | unset | A Go duration: Dispatch's `ENVOY_URL` goes through `envoy_proxy` with that round trip. Read when `stack.sh reset` starts Dispatch. `run-step.sh` sets it from `--envoy-rtt` and clears it otherwise. `stack.json` and `meta.json` record it as `envoy_rtt`. |
| `LOADTEST_DISPATCH_COMMIT` | unset | `stack.sh setup` builds `envoy-dispatch` alone from that commit of `LOADTEST_SRC`, ahead of `LOADTEST_DISPATCH_SRC` (`run-step.sh --replay --dispatch-commit`). |
| `LOADTEST_DISPATCH_ENV` | unset | A file of `NAME=value` lines appended to Dispatch's environment when `stack.sh` starts it, which is how the spec loop's stack points Dispatch at `loadgen stub-embed` (The embedding gate and the stub embedder, below). A line that is not `NAME=value`, and a file that cannot be read, are refused naming the file. It is a file rather than a variable so a key never reaches another process's argv or environment listing. |
| `LOADTEST_GOMAXPROCS` | the number of CPUs in `LOADTEST_SERVER_CPUS` when that is set, else nproc | Dispatch's `GOMAXPROCS` (`run-step.sh --replay --gomaxprocs`), which `stack.sh` sets in Dispatch's environment. An explicit `GOMAXPROCS` overrides Go's own default, which since Go 1.25 follows the CPU affinity mask and the cgroup quota. The unpinned shell's nproc gave Dispatch `GOMAXPROCS` values of 32 and 48 when it was pinned to two CPUs. #2402's server change sizes admission lanes by `runtime.GOMAXPROCS`; this tree's Dispatch has no such lanes. With the server list set, `GOMAXPROCS` is the list's CPU count, each CPU counted once (`common.sh` `gomaxprocs`), and a value that differs from that count is refused, naming both numbers, before anything starts (`run-step.sh`, `run-series.sh`, and every `stack.sh` command that starts Dispatch). `meta.json` records the `GOMAXPROCS` Dispatch runs with, read back from its process, beside `server_cpus` and `server_cpu_count`, and a step where it is not that count is refused before its window opens (The step directory, below). |
| `LOADTEST_REPLAY_ISSUE` | unset | The issue the replay's bundle and seed parts are file artifacts of. `stack.sh replay-get` and a `run-step.sh --replay` step require it and refuse before they start without it; the manifest names no issue. To find it, search Dispatch for the bundle parts' name before `.tar.zst` (the manifest's `bundle.parts[].file`; for this manifest, `dispatch search --query 'linux-replay-2026-10-26'`): among the hits is that issue's comment naming the parts. A search for the manifest's file name does not find it. |
| `DISPATCH_URL`, `DISPATCH_TOKEN_FILE` | unset | Read by `stack.sh replay-get` alone, in its own shell, to download the replay's parts. |
| `LOADTEST_NO_RESUME` | unset | `1`, under consumer delivery, leaves the resume point out of every registration's `delivery`, as a plugin sends that never wrote a frame. `stack.sh loadgen` passes it to `loadgen run`. |
| `LOADTEST_SERVER_CPUS` | unset | A CPU list as `taskset -c` reads it (`0`, `0-3`, `0,2`): `stack.sh` starts Postgres, the latency proxy, NATS, the listener, `envoy_proxy` and Dispatch under `taskset -c` this list, on every start, restart and reset, and `restart-step.sh` restarts its listener on it, and Dispatch's `GOMAXPROCS` is its CPU count (`LOADTEST_GOMAXPROCS`, above). Unset pins nothing. `summary.json` records it as `config.server_cpus`, and `meta.json` as `server_cpus`, with its CPU count, `server_cpu_count`. |
| `LOADTEST_GENERATOR_CPUS` | unset | A CPU list for the generator, or `auto`: every `stack.sh loadgen`, `loadgen run` and its samplers among them, runs under `taskset -c` this list; beside `LOADTEST_SERVER_CPUS` under a pod CPU quota, `auto` and an unset list are the CPUs the quota leaves the generator, and a list too wide for the quota is refused (The pod's CPU quota, below), and otherwise unset pins nothing. `summary.json` records the list the generator ran on as `config.generator_cpus`, and `meta.json` as `generator_cpus`. |
| `LOADTEST_MAX_BUSY_BEFORE` | `0.10` | The busiest the box may be for a step to start, as a fraction of its CPU time over 5 s (`loadgen box-busy`, the measure of `meta.json`'s `box_busy_before`): `run-step.sh` waits for a box above it to go quiet and refuses the step when it has not once its pauses add up to `LOADTEST_QUIET_WAIT` (A quiet box before each step, below); `1` lets every reading through. |
| `LOADTEST_QUIET_WAIT` | `900` (15 minutes) | How long `run-step.sh` pauses, in whole seconds, while it waits for a box above `LOADTEST_MAX_BUSY_BEFORE` to go quiet before a step: it reads the box again every 30 s until its pauses add up to this, and each reading takes its own 5 s besides, so a box that stays busy holds a step about 17.5 minutes at the default; `0` reads it once and refuses a busy box at once. |

Every process listens on `127.0.0.1`. The default ports follow `LOADTEST_ROOT`: the root's block
`k` is the first 8 hex digits of the sha256 of its physical path, modulo 200, and each port is
`B + 10k` plus the offset above, so every port lies between `B` and `B + 1999` and no two ports of
a root meet. `B` keeps every port below the machine's ephemeral range, from which the kernel takes
the source port of every outgoing connection, so no connection of the stack can take a stack port
before its process binds it. `B` is 10000 when the range starts at 12000 or above, as Linux's
default (32768-60999) and a gVisor pod's (16000-65535) do, so the ports lie between 10000 and
11999. Otherwise it is the 2000 ports just below the range. When the range starts too low to leave
2000 ports above 1023, `stack.sh setup` refuses and names both ranges, unless every
`LOADTEST_*_PORT` is set. The block is a hash, not a reservation: two roots land in one block about
1 pair in 200, and then they hold the same 10 ports. Two Legion roles of one pod, each with its own
`LOADTEST_ROOT`, therefore almost always run a stack each with no port variable set; on a collision
`stack.sh start` refuses the second stack (`check_port`, so no stack is ever shared) and the
refusal names the block and the remedies: set the `LOADTEST_*_PORT` variables, or move to another
`LOADTEST_ROOT`, which picks another block with probability 199/200. Each `LOADTEST_*_PORT`
overrides its own port, and `stack.json` keeps the port a `setup` recorded; a port that is not
this root's block default any more is refused without the block explanation, which would name a
block that has nothing to do with the port in use.

The block lies below the ephemeral port range, the ports the kernel hands to outbound
connections: on the Legion pods that range is 16000-65535
(`/proc/sys/net/ipv4/ip_local_port_range`), and the base was 15000 until a root whose block ran
to 16257 lost its Dispatch port to one of the load generator's own connections between steps -
`bind: address already in use`, twice. 10000 also clears the thousand ports the NATS test rig's
gates take just under that range (`internal/testnats`). `stack.sh setup` moves a port `stack.json`
recorded inside the machine's range to the root's default below it, and refuses a port a
`LOADTEST_*_PORT` sets inside it (`check_ephemeral_ports`, which reads that file and passes
everything when it cannot), naming the range, each port inside it and the variable that moves it.
`stack.sh start` refuses a port inside the range (`check_port`), so a `stack.json` written under
the old base is caught there until a `setup` moves it.

`stack.sh setup` writes the ports into `$LOADTEST_ROOT/stack.json`, and `stack.sh status` prints
them with the path of that file. A later `setup` keeps the ports the file records and moves only
those whose variable the environment sets and those inside the ephemeral range, and it refuses to
move or drop a port while a stack process runs. It adds a port that `stack.json` lacks even then:
a `stack.json` written before `ports.metrics` existed gets it at the next `setup`, while the stack
keeps running. `start` refuses a port that another process holds: it names the process when this
PID namespace can see it, and says that it cannot see one when another Legion role of the pod, in
its own PID namespace, holds the port.

Every stack process starts under `env -i` with an explicit environment. The `DISPATCH_URL`,
`ENVOY_URL`, `ENVOY_NATS_URL`, `AWS_*`, `HOME` and `XDG_*` of your shell never reach the stack or
`loadgen`. The stack's `HOME` is `$LOADTEST_ROOT/home`. Dispatch keeps its signing key there, so
the key stays the same across steps. `stack.sh` stops each process by the pid in its pidfile
(`$LOADTEST_ROOT/run/<name>.pid`), never by name.

**CPU pinning.**
On one box the generator and the server side share the CPUs, so a box that stalls one stalls the other, and a generator that runs late then sends a burst (The set-aside rule, below).
`LOADTEST_SERVER_CPUS` and `LOADTEST_GENERATOR_CPUS` hold the two sides to CPUs of their own.
Both are empty by default, and then nothing is pinned and nothing changes.
When either is set, `run-step.sh`, `run-series.sh` and `restart-step.sh` refuse, before anything starts:

- a list `taskset` refuses (a CPU the box lacks, or no list at all), naming the variable, the list
  and `taskset`'s own words; every `stack.sh` command but `stop`, `status` and `build-info` refuses
  it too;
- two lists that share a CPU, naming both lists and the CPUs they share;
- a generator list that, with the server list, asks for more CPUs than the pod's CPU quota, naming the quota, both lists and the list `auto` gives, and `LOADTEST_GENERATOR_CPUS=auto` without the server list (The pod's CPU quota, below).
  Every `stack.sh` command but `stop`, `status` and `build-info` refuses them too;
- a `LOADTEST_GOMAXPROCS` (`run-step.sh --replay --gomaxprocs`) that differs from the server list's
  CPU count, naming both numbers: a Dispatch pinned to N CPUs with M processors is not the bed any
  reading names (Environment, above). Every `stack.sh` command that starts Dispatch (`seed`,
  `reset`, `restart-dispatch`, `replay-seed`, `replay-prepare`) refuses it too, before it stops
  anything;
- a runtime that records the pin and does not enforce it.
  Two busy loops pinned to the first CPU of the server list (else the generator's) are timed against the same two unpinned.
  A pin that binds holds both on one CPU and makes them about twice as slow, so a pinned pair less than 1.6 times as slow fails the try (`AFFINITY_MIN_SLOWDOWN`).
  The check tries three times (`AFFINITY_TRIES`), and refuses only when no try reaches 1.6x, naming every try's two times and, when `/proc/version` or `dmesg` shows it, the runtime.
  gVisor, the sandbox of a Legion pod, sets the mask and ignores it (9.0 s pinned against 8.5 s unpinned), so no try reaches the bar there; the pinned reading is for a runtime that binds, such as runc.
  A box still busy with what an earlier step left pulls a pin that binds short of the bar (a runc bed after a 10x step: 1.39 s against 1.13 s, 1.23x), which the next try can clear.
  A verdict that the pin binds is kept in `$LOADTEST_ROOT/affinity.json`, with its times, every try, the CPU and the boot it was measured on (`/proc/sys/kernel/random/boot_id`).
  A later step of the same boot takes it, says so, and measures nothing, since whether the runtime enforces the mask does not change while the kernel runs; a boot whose id differs or cannot be read measures again.
  A verdict that the pin does not bind is never kept.

**The pod's CPU quota.**
`taskset` pins a process to CPUs and reserves none of them: where the pod's CPU limit is a CFS quota (a Job's `limits: {cpu: "8"}`), CFS throttles every process of the pod once together they pass the quota, and a pinned server side is throttled with the rest.
In INFRA-592's tester round 40 the head steps peaked at 3.3 to 3.4 cores against round 39's 2.8, with `loadgen` at 1.4 to 1.5 against 0.8, and one sample showed `loadgen` at 12.88 cores in a pod of an 8-CPU quota, while neither the quota nor the throttling was recorded.
So `common.sh` reads the quota (`cpu_quota`, `quota_cpus`): cgroup v2's `/sys/fs/cgroup/cpu.max`, where `max <period>` is no quota, else cgroup v1's `cpu/cpu.cfs_quota_us` over `cpu/cpu.cfs_period_us`, where `-1` is none, in whole CPUs rounded down.
Beside `LOADTEST_SERVER_CPUS` under a quota, `LOADTEST_GENERATOR_CPUS=auto` and an unset list are the pod's lowest CPUs outside the server list (`cpuset.cpus.effective`, else the shell's own affinity), as many as the quota's whole CPUs less the server list's count and at least one, so the two lists together ask for no more than the quota: a quota of 8 beside `LOADTEST_SERVER_CPUS=0,1` on a 14-CPU node gives `2,3,4,5,6,7`, which the script names.
A list given whose CPUs and the server list's add up to more than the quota is refused before anything starts, naming the quota, both lists and the list `auto` gives, since such a list lets CFS throttle the pinned server; when the server list alone fills the quota, a list of one CPU, as `auto` gives, passes.
So a Job that gives the generator every other CPU of its cpuset (`2-13` on a 14-CPU node under an 8-CPU quota) is refused, and it leaves the list unset or sets `auto` instead.
Without a quota an unset or given list stands as it is, and `auto` is every CPU of the pod outside the server list; `auto` without the server list is refused.
`check_cpu_lists` settles the list once, in the first script of a run (`run-step.sh`, `run-series.sh`, `restart-step.sh`, which checks the lists before its lock as `run-series.sh` does, or a `stack.sh` command run on its own), and exports it, so every `stack.sh loadgen` runs on it, a later check takes it as given, and `loadgen run` records it in `summary.json` (`config.generator_cpus`) and `meta.json` (`generator_cpus`), beside `meta.json`'s `cpu_quota` (the text `cpu.max` holds, or cgroup v1's two numbers as `<quota> <period>`) and `quota_cpus`, which are those of the pod `loadgen run` runs in.

**Throttling.**
Each step reads the `cpu.stat` of the pod `loadgen run` runs in at the window's start and at its end: cgroup v2's `nr_throttled` and `throttled_usec`, else cgroup v1's `nr_throttled` and `throttled_time` (nanoseconds).
`summary.json` keeps the difference over the window as `resources.cpu_throttled_periods` and `resources.cpu_throttled_ms`, and the Resources table shows the two (`pod CPU throttled periods / ms`, The tables, below); a step that read no `cpu.stat` records `null` there, never 0.
On the local stack that pod is the server's too, and a pinned server is throttled with the rest of the pod whenever the pod's processes together pass its quota, so a reading of the bed is read only where that throttling is zero or named beside it.
On a cluster copy (Running on a cluster copy, below) `loadgen run` runs in the runner pod, so the two figures, and `meta.json`'s `cpu_quota` and `quota_cpus`, are the runner's alone, and Dispatch's throttling is `cgroup.json`'s `throttled_s`.

**A quiet box before each step.**
A step whose box is busy with other work before it starts measures the box, not Dispatch: that work is in every reading the step takes.
The other roles of a Legion pod show in `/proc/stat`, and where `/proc/stat` is the node's, as a runc pod's is, so do the node's other pods.
A stress step on a node 40 to 43% busy before it (`box_busy_before` 0.40 to 0.43, against 0.005 on a quiet node) degraded in every arm, and its readings had to be set aside by hand.
So after the lock and the stack, while Dispatch is stopped, `run-step.sh` reads the box with `loadgen box-busy`, the 5 s `/proc/stat` measure of `box_busy_before` (`common.sh` `wait_for_quiet_box`).
A reading at or under `LOADTEST_MAX_BUSY_BEFORE` (default `0.10`) starts the step at once.
Above it, the step says so and waits for the box to go quiet, reading it again every 30 s until its pauses add up to `LOADTEST_QUIET_WAIT` seconds (default 900, 15 minutes); the first reading at or under the bar starts the step.
`loadgen run` gets every reading and the bar, and `meta.json` keeps them as `box_busy_gate` (the reading the step started on), `box_busy_gate_readings` and `box_busy_gate_max`, beside the step's own `box_busy_before`, which is still read after the gate, just before the reset.
A box still above the bar once the wait is over refuses the step before its reset, and its not-run record (Run one step, below) carries every reading (`box_busy_gate_readings`), the bar (`box_busy_gate_max`) and the wait (`box_busy_gate_wait_s`).
`LOADTEST_MAX_BUSY_BEFORE=1` lets every reading through.

The server side runs on one list: `stack.sh` records it in `stack.json` (`server_cpus`) as its
processes start, and refuses to start one on another list while any of them still runs, since a
reset restarts Dispatch, NATS and the listener but leaves Postgres and the proxy running. `stack.sh
stop`, then a start on the new list, moves it.

Each step's `meta.json` records the `GOMAXPROCS` Dispatch runs with, read back from the running
process's `/proc/<pid>/environ` and not from the variable the script set. This tree's Dispatch
does not expose `GOMAXPROCS` on its API port's `/metrics` or its pprof listener. The Go metrics
in #2402's server change do not expose it either. Dispatch never sets `GOMAXPROCS` itself, so
the value its runtime read from its environment at start is the one it runs with. This appears
beside the server list (`server_cpus`) and its CPU count (`server_cpu_count`, which `stack.sh
loadgen` passes to `loadgen` as `LOADTEST_SERVER_CPU_COUNT`). With the list set, `loadgen run`
refuses a step whose recorded `GOMAXPROCS` is not that count, or could not be read, right after it
writes `meta.json` and before the window opens: it exits 1 with `loadgen run: refused before the
window: Dispatch runs with GOMAXPROCS M (...) and is pinned to LOADTEST_SERVER_CPUS='L', N CPUs: a
Dispatch pinned to N CPUs with GOMAXPROCS M is not the bed any reading names`, and `run-step.sh`
says so first: `STEP <name> IS REFUSED before its window opened, so nothing was measured: ...`.

## Run one step

```bash
packages/envoy/loadtest/run-step.sh <name> --events <per s> --sessions <n> --requests <per s> \
  [--duration 180s] [--warmup 30s] [--grace 20s] [--event-mix <preset or kind=w,...>] \
  [--route-mix <file>] [--human 0.1] [--live <n>] [--rng-seed 1] [--xact-interval 10ms] \
  [--heap-samples] [--out <dir>] \
  [--schedule <factor>x:<duration>,...] [--recovery-ref-p99 <ms>] \
  [--live-resume 0|1] [--live-stale <n>] [--restart-at <duration>] \
  [--mention-frac <0..1>] [--mentions <n>] [--envoy-rtt <duration>] \
  [--editors 0] [--editor-rate 2] [--editor-docs 10] [--before-window <script>]
```

A replay step takes `--replay` and the replay's flags instead (The replay, below).

Example, the 1x step of the root report:

```bash
packages/envoy/loadtest/run-step.sh step-1x --events 4 --sessions 400 --requests 60
```

The step name comes first. It can hold only letters, digits, `.`, `_` and `-`. Every flag takes a
value but `--heap-samples` and `--replay`, which take none.

| Flag | Default | Meaning |
| --- | --- | --- |
| `--events` | required | Writes per second. `0` sends no writes. With `--schedule`, the 1x rate. |
| `--sessions` | required | Simulated sessions, 1 or more. A schedule does not change it. |
| `--requests` | required | GET requests per second. `0` sends no requests. With `--schedule`, the 1x rate. |
| `--duration` | `180s` | The measured window. More than 0. With `--schedule`, the schedule's total; a `--duration` given must equal it, or `loadgen run` refuses the step. |
| `--warmup` | `30s` | Load before the window. Nothing in it is counted. It runs at 1x under a schedule. |
| `--grace` | `20s` | The wait for late receipts after the generators stop. |
| `--event-mix` | `production-2026-10-26` | A preset name or `kind=weight,...` (Event mix, below). |
| `--route-mix` | the committed `routes-2026-10-26-1719Z.txt` | A route-mix file (Route mix, below). It must be a file. |
| `--human` | `0.1` | The share of writes that a person makes, 0 to 1. |
| `--live` | `max(1, round(requests × f / 30))` | Dashboard streams, each subscribed to the event feed as a dashboard tab is, with f the highest factor of `--schedule` (1 without one): 2 at 60 req/s, 20 at 600 req/s, 10 at 60 req/s under a schedule that peaks at 5x. They open `GET /ws/live`, or `GET /api/v1/events` against a build that serves no live socket (The dashboard stream, below). |
| `--rng-seed` | `1` | The seed of the event, request and editor schedules. |
| `--xact-interval` | `10ms` | The interval of the transaction-id hold sampler (Transaction-id holds, below). `0` turns it off, for a control step without its reads. |
| `--heap-samples` | off (no value) | Read Dispatch's heap profile every 15 s inside the window, which fills the `heap live MiB` column. Off by default: Dispatch writes the profile itself, so the read is charged to the CPU the step measures (Resources, below). |
| `--out` | `$LOADTEST_ROOT/runs/<name>` | The step directory. It must not exist, or it must be empty. |
| `--schedule` | none | The load over the window, `<factor>x:<duration>,...` (Load schedule and recovery, below). |
| `--recovery-ref-p99` | the last three recovery windows | Only with a `--schedule` that has a drop: the reference request p99, in ms, of the recovery criterion (Load schedule and recovery, below). |
| `--live-resume` | `0` | `1`: each live socket reconnects as the dashboard does, subscribing with `resume: {since: <last id>}`, and its reconnects are measured (The restart scenario, below). |
| `--live-stale` | `0` | Of the `--live` sockets, how many reconnect once at the restart with `since = max(id) - 12600`. Needs `--live-resume 1`, `--restart-at` and an event log of at least 12,600 rows (`stack.sh seed --min-events 13000`). |
| `--restart-at` | none | A Go duration into the window, less than `--duration`: `stack.sh restart-dispatch` runs then. |
| `--mention-frac` | `0` | The share of comment writes (`comment`, `anchored`, `reply`) that mention `--mentions` live sessions, 0 to 1. |
| `--mentions` | `3` | The sessions each such comment mentions: 1 to 10, and fewer than `--sessions`. |
| `--envoy-rtt` | none | A Go duration such as `200ms`: Dispatch's `ENVOY_URL` goes through a latency proxy with that round trip in front of the listener. `loadgen` itself reaches the listener directly. |
| `--editors` | `0` | Browser editors on document websockets (Editors, below). `0` starts none. `--schedule`'s factors do not scale them. |
| `--editor-rate` | `2` | Updates per second per editor. More than 0. |
| `--editor-docs` | `10` | The documents the editors share: the first N seeded specs in key order. With fewer editors than documents, the editors edit only as many documents as there are editors. |
| `--before-window` | none | An executable script, run with the step's directory once the reset has started Dispatch and before `loadgen run`. Where it exits non-zero, Dispatch and the listener's latency proxy stop and the step is refused before its window. `polls-check.sh` is the polls steps' (The polls run, below). |

Rates are used as given. `0` is a real zero. The event, request and editor schedules are open-loop
Poisson from the RNG seed, so two runs of one step with one seed offer the same arrivals. Without
`--schedule`, a step draws exactly the arrivals that it drew before `--schedule` existed.

`run-step.sh` does these steps in order:

1. `stack.sh setup`: it builds the binaries from the checkout (incremental), so a step always runs
   the checkout's current code.
2. `stack.sh start`, then `stack.sh seed`. Each one does nothing when its work is already done. So
   `run-step.sh` is the one command from a fresh checkout. On the first run, the seed alone takes
   37 to 50 minutes.
3. The migration check (Before and after across commits, below).
4. `stack.sh reset`, with Dispatch's log in the step directory (The reset, below).
5. `loadgen run`. It writes the step's files.
6. It stops Dispatch, and the listener's latency proxy of `--envoy-rtt`. It also stops them when
   the step fails. Postgres, the proxy, NATS and the listener keep running. `stack.sh stop` stops
   them.
7. It copies the listener and NATS logs, and the log of the listener's latency proxy under
   `--envoy-rtt`, into the step directory and runs `loadgen tables` there.

A step of a series skips steps 1 to 3: `run-series.sh` did them once, before its first step (Run
the series, below).

Before step 1, `run-step.sh` takes the run lock of the root (One run at a time, below).

**A step whose stack process exits fails.** The sampler checks every stack process (Dispatch, the
listener, NATS, the proxy, Postgres and the listener's latency proxy) at each 5 s sample, and once
more after the grace. A process is alive while `/proc/<pid>` exists and is not a zombie. At each
sample the sampler reads `stack.json` again, so it follows a Dispatch that `-restart-at` restarted
to its new pid, and Dispatch's absence while `stack.sh restart-dispatch` runs is not an exit. When
one has exited, `loadgen run` still writes `summary.json`, with `stack_exits` (each process's name,
pid and the time it was first seen gone), and the other files that it can take. Then it exits with
status 1: `loadgen run: dispatch (pid N) exited during the step (first seen gone at T); this row
does not measure the load`. `run-step.sh` renders `TABLES.md` for diagnosis, with the mark
`(dispatch exited)` after the step name, and exits with status 1, pointing at `loadgen run`'s
message and at `run.log`. A Dispatch crash or out-of-memory kill at a high step thus never reads as
the overload that the series measures. A restart that fails (Dispatch does not report `/healthz`
within 120 s) leaves no Dispatch, which is such an exit.

**A step whose commit rows cannot be read fails.** The committed counts, the receipts and the
delivery latencies all come from the run's rows of `public.loadtest_event_commits` (Delivery latency,
below). When `loadgen` cannot read them, because the database has no `commit-trigger.sql` or
Postgres does not answer, it still writes `summary.json` with `events.commits_error` (why the read
failed), `meta.json` and `samples.json`. Then it exits with status 1, naming the commit-row read and
`events.commits_error`. `run-step.sh` renders `TABLES.md` for diagnosis, where every cell that
depends on those rows shows `-` and the step name carries the mark `(commit rows not read)` (The
tables, below), and exits with status 1; `run-series.sh` stops there. The other reads of the
database (the lock probe, the ungranted-lock sampler, the 5 s sampler's `pg_stat_activity`, the
transaction-id probe and the Postgres version in `meta.json`) feed none of those columns. A failure
of one of them marks its own table, or `meta.json`, and the step does not fail.

**A step whose stream gains more consumers than its sessions fails.** `loadgen run` reads
`ENVOY_NOTIFICATIONS`'s own `consumer_count` from the stream's info twice, before the sessions
register and after the load and the grace, and writes both under `sessions.stream_consumers`
(`start`, `end`), beside `sessions.registered`. A session's consumer goes with its session's
record, at a clean stop and at the session reaper's pass, so the stream's consumers follow the
fleet rather than its churn: a step whose end count stands more than twice the sessions it
registered above its start count exits with status 1, naming the difference, the bound and the
sessions. The rule judges that difference, the consumers that exist because of this step, and not
the end count, which also holds the population the step inherited: the listener's durable and
Dispatch's stand under every step, and `stack.sh loadgen run` resets nothing, so an earlier run's
consumers stand too. The denominator is the sessions the step registered, which are the sessions
within the gone horizon (one hour): a step runs for minutes, so every session it registered is
inside the horizon when it ends. A read that failed leaves its count `null`, with `start_error`
or `end_error` saying why, and refuses no step: the rule holds no difference then.

**A step whose generator broke its schedule is set aside**, and so is one whose generator recorded
nothing scheduled of a kind the step was to send. It is neither a pass nor a failure (The set-aside
rule, below): `loadgen run` and `run-step.sh` exit 0 for it, as for a step that ran, and say so
first; `TABLES.md` says so before its first table.

To run a step name again, remove its step directory first.

**A step that never opens its window leaves a not-run record.**
Every exit of `run-step.sh` before the window opens writes `<step dir>.not-run.json` beside the step directory: `$LOADTEST_ROOT/runs/<name>.not-run.json`, or `<dir>.not-run.json` under `--out <dir>`.
Whatever refuses the step writes it: a flag, the lock another run holds (the reason names that run), a step directory that already holds a step, the CPU checks, the build, the migration check, the quiet-box gate, the reset, the `GOMAXPROCS` refusal, `loadgen run` ending before the window, or a signal.
It holds `name`, `step_dir`, `exit_status` (`null` for a signal), `reason`, `at` (UTC) and `last_lines`.
Once the quiet-box gate has taken a reading, it also holds `box_busy_gate_readings`, `box_busy_gate_max` and `box_busy_gate_wait_s` (A quiet box before each step, Environment, above).
`reason` is the refusal's own message: the line that `run-step.sh`, or a `stack.sh` it ran, died with, which `die` also writes to the file `LOADTEST_DIE_FILE` names (`common.sh`).
`last_lines` are the last 40 lines that the step wrote, its standard output and standard error together, which `run-step.sh` copies as it goes.
An attempt removes the record an earlier one left as it starts, and a run that opens its window leaves none, so a record is the latest attempt's.
A step that fails after its window opened keeps its step directory and its `summary.json`, as before, and writes no record.
Only a call with no step name, or with a name that is not one, writes none, and a step killed by `SIGKILL` cannot write one.

The record lies beside the step directory, not in it, so it never makes a later run of the step refuse a directory that already holds a step.
It is named after the step directory, so the record of a series step lies in the series directory, where that step's directory would be.
It carries the step's own last lines because the log of the job that ran the step may be gone before anyone reads it.
So a step missing from a series, or from any job's run of steps, is read from its record, and is not taken for a Dispatch that died.

`loadgen run` also takes `-nats-conns` (default 50), the NATS connections that the sessions share.
`run-step.sh` does not pass it.

### Load schedule and recovery

`--schedule <factor>x:<duration>,...` (`loadgen run -schedule`) varies the load over the window.
For example, `--events 4 --sessions 400 --requests 60 --schedule 1x:60s,5x:60s,1x:120s` runs 60 s at
1x, 60 s at 5x (20 events/s and 300 req/s), then 120 s at 1x again: a burst and the drop after it.

- Each factor is a number more than 0 followed by `x`; each duration is a Go duration more than 0.
  `loadgen run` refuses, before any connection, an item that is not `<factor>x:<duration>`, a factor
  that is not a number more than 0 and a duration that is not more than 0, and names the item.
- A factor multiplies the step's own `--events` and `--requests` for its segment. `--sessions` is
  used as given. The `--live` default takes the highest factor: `max(1, round(requests × f / 30))`.
- The warm-up runs at 1x. The window is the schedule's total: a `--duration` given must equal it,
  or `loadgen run` refuses the step.
- The event and request schedules stay open-loop Poisson from the same RNG streams, with a rate that
  changes at each segment's start. Without `--schedule` they draw exactly the arrivals that they drew
  before it existed.
- The target columns show the 1x rate times the schedule's time-weighted mean factor, and the
  below-target mark compares the sent requests with that. `config.events_per_s` and
  `config.requests_per_s` stay the 1x rates; `config.schedule` holds each segment's `factor` and
  `duration_s`. `run.log`'s configuration line names the schedule (`none` without one).

**Recovery.** The drop is the start of the last segment whose factor is lower than the preceding
segment's factor. A schedule with no drop records no recovery.

- The windows are the whole 10 s windows from the drop to the end of that segment. The step
  ignores a remainder shorter than 10 s and all later segments.
- A request counts in the window in which it started (when the client began it), a write in the
  window of its scheduled arrival.
- Per window: the share of requests that got a 2xx status, the committed and offered events
  (committed as Delivery latency, below, defines it, whatever the HTTP status), and the request p99
  (the latency of `req ms`, failures included).
- A window is recovered when at least 99% of its requests got a 2xx status, at least 95% of its
  offered events committed, and its request p99 is at most 2 times the reference. A criterion with
  nothing to measure (no request, no offered event, or no reference) is met, so a window with nothing
  to measure counts as recovered.
- **Recovery seconds** is the time from the drop to the start of the first window from which every
  window, that one included and to the last, is recovered. It is null when the last window is not
  recovered, or when the drop starts a segment with no whole window.
- The reference p99 is `--recovery-ref-p99`, in ms, when given: for example the `req ms p99` of a 1x
  step on the same build, to judge recovery against the unloaded latency. `loadgen run` refuses the
  flag unless the schedule has a drop and the reference is finite and greater than 0 ms. Without the
  flag, the reference is the p99 over the last three recovery windows, or all recovery windows if fewer.

`summary.json` holds the result in `recovery`: `schedule`, `drop_s` (the drop's offset into the
window), `factor_before` and `factor_after` (the factors on either side of the drop), `window_s` (10),
`ref_p99_ms` and `ref_source` (`-recovery-ref-p99` or `last 3 windows`), `recovery_seconds`, and
`windows`: per window `start_s` (after the drop), `requests`, `requests_2xx`, `req_ms` (p50, p90,
p99, max), `offered`, `committed` and `recovered`. The Recovery and Recovery windows tables show it
(The tables, below).

### One run at a time

A step resets the stack and measures the whole box, so one `LOADTEST_ROOT` runs one step or one
series at a time. A second `run-step.sh` on the root of a running step would stop that step's
Dispatch and listener in its reset, and the first step would finish as a row of connection
failures.

`run-step.sh` and `run-series.sh` take an exclusive `flock` on `$LOADTEST_ROOT/.run.lock`, kept on
file descriptor 9, before they touch the stack. The lock lasts until every process that holds that
descriptor has exited: the holder and the children that inherit it. Once locked, the holder empties
the lock file and writes its pid, its PID namespace (`/proc/self/ns/pid`), command, start time and
a random token into it. Another run on the root that sees a live holder is refused at once. While
it sees none, it tries the lock for up to 3 s, on descriptor 8 so that a waiting run never holds
descriptor 9 on the file, and takes it when the lock is freed in that time. These `stack.sh`
commands are refused the same way: `setup`, `start`, `seed`, `reset`, `restart-dispatch` and
`stop`; `stack.sh status`, `build-info` and `loadgen` take no lock. A refusal exits with status 1
and names the root and the holder that it can find:

- the pid in the lock file, when that pid runs in the refused caller's PID namespace. The pid is
  trusted only when the lock file names that namespace;
- else, when that run has exited and its children still hold the lock, those processes;
- else the pid, start time and command that the lock file records for that run. Then the holder
  is not visible in this PID namespace: a run in another PID namespace, such as another Legion
  role in this pod on a shared `LOADTEST_ROOT`. A pid that the lock file records for another PID
  namespace is written as `pid=N in PID namespace pid:[M]`, since pid N here is an unrelated
  process. The refusal says not to remove `.run.lock`: that run still holds the lock, and a run
  that locked a new file would reset the stack under it.

The holder's own children pass: the holder exports the token as `LOADTEST_LOCK_TOKEN`, and a caller
whose token equals the lock file's and whose descriptor 9 is the holder's locked one keeps that
descriptor and goes on without locking. Thus the series' own `run-step.sh` calls, the `stack.sh`
calls of a run, and the `stack.sh restart-dispatch` that `loadgen run -restart-at` makes
(`stack.sh loadgen` passes the token to `loadgen` and `loadgen` inherits descriptor 9) are not
refused, and a series step, with the `loadgen run` that it starts, keeps the root when
`run-series.sh` is killed. A caller with the token but without the descriptor is refused. No stack
process holds the lock: `stack.sh` starts each one with descriptor 9 closed.

### Acting at a moment of the window

A job or a script that acts at a moment of a step's window (a restart, a stopped generator, a read of every document) waits for the window with `wait_for_window` from `common.sh`.
It never writes a loop of its own on a file that a step refused before its window never writes.

```bash
source packages/envoy/loadtest/common.sh && resolve_paths
packages/envoy/loadtest/run-step.sh m-stress-2 --events 4 --sessions 400 --requests 60 &
start=$(wait_for_window m-stress-2 $!) || exit 1 # standard error says why the step did not run
sleep $(($(date -d "$start" +%s) + 120 - $(date +%s))) # 120 s into the window
```

`wait_for_window STEP PID` takes the step's name, or its directory for a step run with `--out`, and the pid of the process that runs the step.
It checks the process every 0.1 s and reads the step's `meta.json` every 0.5 s.
Once `meta.json` names the window's start, it prints that start as `meta.json` writes it and returns 0.
A start from before the process started is an earlier run's, left in a step directory that this run refuses, and is not taken.
Once the process has ended without a window, it returns 1 at once, within a second of the end, and says why on standard error: the exit status and reason of the step's not-run record (Run one step, above), or that the process left none, killed by `SIGKILL` or not a `run-step.sh`.
`restart-step.sh` waits for its window this way.

### The set-aside rule

The generators are open loops (`run.go` `openLoop`): each arrival is sent at its scheduled time,
and an arrival whose time has passed is sent at once (`util.go` `sleepUntil`). So a generator the
box stalls sends nothing while it is stalled and then every arrival it owes in one burst. In the
failing 10x step of INFRA-592 the generator shared a 2-vCPU sandbox with the server and was stalled
for seconds at a time, and `/proc/net/snmp` counted 700 to 3,540 new connections a second against a
schedule of 640: the step did not deliver the load it claimed, and its connection failures measured
the test bed. So every step records what its generators sent, beside what they were to send:

- **Per second** (`arrivals.json`), of the window and of the warm-up apart: the requests and the
  event writes the schedule put in that second (scheduled, from the schedule's own times), and
  those the generator let go in it (sent, when it actually issued them). Every population's
  generators are summed, and a replay's actions count as requests. A request that the in-flight cap
  drops counts as sent when the generator reached it.
- **Lateness.** An arrival counts as sent in the second its schedule put it in, unless it was sent
  **more than 100 ms** after its scheduled time (`pacing.go` `lateTolerance`): then it counts in the
  second it was sent, and one sent so late at or after the window's end is counted apart
  (`*_sent_after_window`). A generator on time sends each arrival a few milliseconds late, and at a
  rate drop those milliseconds carry the faster second's last arrivals into the slower one: counted
  in the second each was sent, the tester's recovery step read 60 sent against 57 scheduled in its
  drop second (1.053x), and `1x:60s,10x:60s,1x:60s` at a constant 5 ms lateness was set aside in 18
  of 400 seeds, at 12 ms in 241 of 400, though nothing fell behind. A stalled generator is seconds
  late, and the second it catches up in holds 5.5 to 18 times its schedule. 100 ms lies far above
  the first and far below the second, so the tolerance moves a rate edge's carry-over back to the
  second it belongs to (at 12 ms every second of that drop step sends exactly what it scheduled)
  and leaves a stalled generator's burst in the second it lands in, all but the newest 100 ms of its backlog, which counts back in the seconds its schedule put it in.
  So **a stall shorter than about 200 ms is seldom set aside**: what a stall moves into the second it ends in is the arrivals it held up for more than 100 ms that the schedule put in an earlier second, at most the stall's length less 100 ms of arrivals, which at a steady rate passes the rule's tenth (100 ms of a second's arrivals) only once the stall passes 200 ms, and then only when it crosses a second's start.
  That loses the rule nothing it is for: a generator on time is milliseconds late, a stall under 200 ms still sends every arrival it held up within a fifth of a second of its time, and a stall that takes from a step the load it claims is seconds long.
  The largest lateness of an arrival of each kind, of the window's and of the warm-up's schedule apart, is recorded beside the counts.
- **The rule.** A step is **set aside** when, in any second of its measured window, the requests or
  the event writes sent exceed that second's schedule by **more than a tenth** (`pacing.go`
  `overScheduleLimit`, 0.1). A generator on time sends each second what it scheduled; a stalled one
  sends the seconds it missed in one, many times a second's schedule. The warm-up is recorded and
  not judged.
- **Small seconds.** Below ten arrivals one arrival across a second's edge is more than a tenth (a
  second scheduled 4 that sends 5 is 25% over), so a second whose schedule holds fewer than ten is
  judged as if it held ten (`minJudgedSchedule`): its edge effects never set a step aside, while a
  burst into it (more than 11 sent) still does. A second scheduled 0 or 1 is thus not judged by its
  own ratio. `sent / max(scheduled, 10)` is the ratio every reading below gives.
- **A kind that recorded nothing.** The rule judges a kind by what its generator recorded, so a
  kind the step was to send (a request rate above 0, or a replay plan that holds an action; an event
  rate above 0) whose generator recorded nothing scheduled, in the warm-up or the window, never
  reached the rule. The rule refuses to judge such a step and sets it aside with that reason
  (`set_aside.unrecorded`), never reading it as on time with empty counts.
- **`summary.json`**: `pacing` holds the rule's three constants (`over_schedule_limit`,
  `min_judged_schedule`, `late_tolerance_ms`) and, for `requests` and for `events`, the window's
  `scheduled`, `sent` and `sent_after_window`, the window's second furthest over its schedule
  (`max_over`, the ratio, and `max_over_second`) and the warm-up's (`warmup_max_over`,
  `warmup_max_over_second`), `null` for a span with nothing scheduled or sent, and the largest
  lateness in ms of the window's arrivals (`max_lateness_ms`) and of the warm-up's
  (`warmup_max_lateness_ms`), `null` for a span that held none. `set_aside` is there only for a
  set-aside step: `why`; `seconds`, every second of the window that broke the rule, each with
  `second`, `kind` (`requests` or `events`), `scheduled`, `sent` and `over` (`[]` when none did);
  and `unrecorded`, each kind the rule refused to judge, absent when there is none.
- **A set-aside step** is marked `(set aside)` after its name in every table, and `TABLES.md` opens
  with it, before its first table, with why. `run.log` has a `SET ASIDE` line and `run-step.sh`
  says so before its last line. Whatever reads a step's pass rule reads it as set aside, neither a
  pass nor a failure: `loadgen curves` writes `set aside` in its Pass table and in `curves.csv`'s
  `passes`, lists it under the Pass table and in `KNEES.md`, and takes no knee and no bracket's end
  from it, under every `-series`; `loadgen step-check` gives its set-aside clause the verdict
  `set aside`, opens its verdict line with `SET ASIDE` and exits 1 (Running on a cluster copy and
  The step directory, below). Run it again where the generator keeps, and records, its schedule
  (CPU pinning, Environment, above).

Beside it, so that a step's connection failures can be read against the queue that gave them, a
sampler reads once a second from the step's start to the window's end (`accept.go`,
`accept-backlog.json`):

- **The accept backlog**: the line of Dispatch's API listener in `/proc/net/tcp` and
  `/proc/net/tcp6`, the LISTEN socket (state `0A`) whose local port is Dispatch's. Its `rx_queue`
  is the connections that completed their handshake and wait for `accept`. Its `tx_queue` is kept as
  read, but it is not the queue's limit: for a LISTEN socket the kernel prints the bytes not yet
  acknowledged there, 0 for a socket that sends nothing (the limit is what `ss` shows as Send-Q).
  The limit is `/proc/sys/net/core/somaxconn`: Go listens with that backlog, and the kernel caps
  every listen at it.
- **The box's TCP opens**: `/proc/net/snmp`'s `Tcp: ActiveOpens` (connections this box opened) and
  `PassiveOpens` (connections it accepted), and their rise per second since the reading before.
  The failing step showed its burst there.
- **`summary.json` `accept`**, over the window's readings: `port`, `readings`, `backlog_max`,
  `backlog_limit`, `seconds_above_half` (the readings whose `rx_queue` was above half the limit),
  `active_opens_max_per_s` and `passive_opens_max_per_s`. A value no reading gave is `null`, never
  0, and `backlog_error`, `limit_error` or `opens_error` says why: a Dispatch URL with no port, a
  port with no LISTEN socket on this box (a foreign run's Dispatch on another machine), a file that
  cannot be read, or a gVisor kernel. gVisor's `/proc/net/tcp` reads every LISTEN socket's queue as
  0 and lists no connection before its `accept`, so on a gVisor kernel (`/proc/version`) the queue
  is not read at all and the opens are; the backlog is read where the kernel publishes it, such
  as runc.

## The listener restart

`restart-step.sh` runs one step and kills its listener in the middle of the window, so that the
step answers two questions: once the listener is back, how long is it before every session has the
backlog that built up while it was down, and does any relay frame reach a session twice?

```bash
packages/envoy/loadtest/restart-step.sh <name> [--events 40] [--sessions 1000] [--requests 600] \
  [--duration 300s] [--out <dir>] [--warm-at 60] [--kill-at 120] [--down 30] \
  [--backlog-per 3] [--backlog-over 25s] [--warm-over 10s] [other run-step.sh flags]
```

`--warm-at`, `--kill-at` and `--down` are whole seconds; `--duration`, `--backlog-over` and
`--warm-over` are durations as Go reads them. Any other flag goes to `run-step.sh`.

The step is a `run-step.sh` step under consumer delivery, as every step is: every session asks
for a consumer of its own. Its defaults are the series' `step-10x` row with a 300 s
window. Counted from the window start (`meta.json` `window_start`):

| When | What happens |
| --- | --- |
| `--warm-at` (60 s) | One envelope to each session (`loadgen backlog -per 1`, event ids from 910,000,000). Each session answers it `done`, so each holds a resume point, as a session that has been running for a while does. With `LOADTEST_NO_RESUME=1` this step is left out and no registration carries a resume point. |
| `--kill-at` (120 s) | The stack's listener is SIGKILLed. |
| +2 s | The backlog: `--backlog-per` envelopes to each session over `--backlog-over` (`loadgen backlog`), so every session has one while the listener is down. |
| `--down` (30 s) after the kill | The listener is started again with the same binary, arguments and environment, read from `/proc/<pid>` before the kill. Its output is appended to the stack's listener log and its pid goes into the stack's pidfile, so `stack.sh stop` stops the new one. A start that exits at once (on gVisor the killed listener's port can still be held: `bind: address already in use`) is started again after 1 s. The restart time is the start that stayed up. |
| The window end | The step ends, and `loadgen restart-report` reads what the run recorded. |

`restart-step.sh` waits for the window start with `wait_for_window` (Acting at a moment of the window, above).
A step that ends before its window opens ends the script at once, which names the step's not-run record.

The step fails by design: its sampler sees the listener's pid exit, so `summary.json` carries
`stack_exits` and `run-step.sh` exits non-zero. `restart-step.sh` accepts that one failure and no
other: a step that exited for anything but the listener it killed fails the script.

Beside what every step writes, the step directory holds `restart.json` (the kill, the first start
attempt, the start that stayed up, its first answer, all in Unix ns, and the start attempts),
`backlog.json` and `warm.json` (the backlog runs' summaries) and `restart-report.json`.

### The backlog publisher

```bash
packages/envoy/loadtest/stack.sh loadgen backlog -sessions 1000 -per 3 -over 25s [-id-base 900000000] -out <file>
```

It publishes `-per` envelopes to each of the first `-sessions` sessions' agent subjects
(`notifications.agent.ses-lg-<i>`), as Dispatch's outbox publishes a message meant for one session.
The envelopes go out in rounds, evenly spread over `-over`: every session has its first envelope
before any has its second. Each one is an agent-sourced envelope whose payload carries its event
id, where `relay.go` and the plugins read it, and each goes over JetStream under a `Nats-Msg-Id` of
its own, so a run started twice by mistake stores one copy of each. The NATS URL is the stack's;
one that differs is refused, as the endpoint flags of `loadgen run` are, and the guard first reads
`/varz` to confirm the server is the stack's own.

The summary names the id range (`id_from`, `id_to`) and counts the publishes: `published` is what
the stream acknowledged, `publish_duplicates` those it acknowledged as a repeat of an id it held,
`publish_errors` those it refused or failed, and `publish_pending` those whose acknowledgement had
not arrived when the wait ran out. Every acknowledgement is waited for, so a failed asynchronous
publish is counted, never taken for a stored message. Such a publish is named on standard error
and does not fail the command, because the restart report shows the count beside the envelopes the
sessions received; a run that stored nothing at all is an error.

### The restart report

```bash
packages/envoy/loadtest/stack.sh loadgen restart-report -run <step dir>
```

It reads the run's `relay-frames.csv`, `restart.json` and `backlog.json`, writes
`restart-report.json` in the run directory and prints it.

| Field | What it holds |
| --- | --- |
| `listener_down_s`, `starts`, `first_start_to_restart_ms`, `restart_to_first_answer_ms` | The kill to the exec of the start that stayed up; the start attempts; the first attempt to that exec (above 0 when a start exited at once and was tried again); that exec to the listener's first answer on `/v1/sessions`. |
| `backlog_ms_after_restart` | Each session's last backlog frame, in ms after that exec, as `n`, `p50`, `p90`, `p99` and `max`. A session's backlog is every first frame whose message the stream stored while the listener was down, and every one stored before the kill but received after it (in flight at the kill). The `max` is the run's "every session has its backlog" time, the one the plan's bar of 10 s applies to. |
| `backlog_ms_after_first_answer_max` | The same maximum counted from the listener's first answer. |
| `sessions_with_backlog`, `backlog_frames`, `backlog_frames_per_session_median` | How much backlog there was. |
| `backlog_published`, `backlog_publish_errors` | The backlog run's own counts, from `backlog.json`. |
| `backlog_envelopes_received_once`, `..._more_than_once`, `..._missing`, `..._missing_ids` | Each published envelope over the id range, by how many sessions got it. A clean run has every envelope received once and none missing. |
| `duplicate_counts`, `duplicates` | Every relay frame whose stream sequence its session already had: its session, event id, stream sequence, subject, whether it came before or after the kill, whether the session had answered the earlier copy `done`, its dedupe identity, and the verdict below. The list is bounded at 500 rows, every defect first; the counts cover them all. |

The verdict on a duplicate is what the real plugin would do with it
(`packages/envoy-client/src/consumer-delivery.ts`, and the ledger `pi-envoy` and `claude-envoy`
persist). A plugin answers a frame `done` once it has written it and recorded its dedupe identity
(the envelope's `event_id`, else its `dedupe_key`) in its ledger, so `relay-frames.csv` carries
both the `done` answer and the `identity` of every frame.

| Verdict | What the plugin does |
| --- | --- |
| `ledger_dedupe` | The earlier copy was answered `done`, so the plugin had written it and its ledger holds the identity. The ledger answers this copy `done` without showing it. |
| `unwritten_redelivery` | The earlier copy was not answered `done`, so the plugin had not written it. A copy that arrives while the first is still held is attached to it by its `<stream id>:<stream sequence>` claim, and a copy that arrives after the first was given up on is that frame's first write. The transcript holds it once either way. |
| `shown_twice` | The earlier copy was written, but the frame carries no dedupe identity, so nothing in the ledger could recognise it and the session would be shown it again. This is a defect: `restart-report` names the run and the frames and exits non-zero, and `restart-step.sh` fails with it. |

## Run the series

```bash
packages/envoy/loadtest/run-series.sh [step flags]
```

The series runs six steps with `run-step.sh`, in order, each from a fresh reset. It writes them
into `$LOADTEST_ROOT/runs/series-<UTC time>/step-<f>x/`, and one `TABLES.md` across them in the
series directory.

| step | events/s | sessions | requests/s | live sockets |
| --- | --- | --- | --- | --- |
| step-0.25x | 1 | 100 | 15 | 1 |
| step-0.5x | 2 | 200 | 30 | 1 |
| step-1x | 4 | 400 | 60 | 2 |
| step-2x | 8 | 467 | 120 | 4 |
| step-5x | 20 | 667 | 300 | 10 |
| step-10x | 40 | 1,000 | 600 | 20 |

- Events are 4/s and requests 60/s at 1x, multiplied by the load factor f.
- Live sockets are `max(1, round(2f))`.
- Sessions are piecewise linear through the spec's three points: 100 at 0.25x, 400 at 1x and
  1,000 at 10x. That is 400·f up to 1x, and 400 + 600·(f − 1)/9 above it.
  `loadgen series-sessions <f>` prints the value.
- The series passes every other flag to each step as given, and `run-step.sh` refuses one that it
  does not know: `--duration`, `--warmup`, `--grace`, `--event-mix`, `--route-mix`, `--human`,
  `--rng-seed`, `--xact-interval`, `--schedule`, `--recovery-ref-p99`, the restart scenario's
  flags, and `--editors`, `--editor-rate` and `--editor-docs` (Editors, below), which it does not
  scale. With `--schedule`, each step's factors multiply that step's events and requests, and its
  live sockets stay the series' `max(1, round(2f))`. The series refuses `--events`, `--sessions`,
  `--requests`, `--live` and `--out`, because it sets them.
- With the default window, a step takes about 5 minutes and a series about 30 minutes.
- `run-series.sh` runs the setup (one build of the checkout), the start, the seed and the migration
  check once, before the series directory exists, and reads the build's commit and dirty flag once
  (`stack.sh build-info`). It passes them to its steps in `LOADTEST_SERIES_BUILD`. Its steps skip
  the setup and record that build in `meta.json`, so every step of a series runs one build, even
  when the checkout changes during the series. A `run-step.sh` that does not hold the series' lock
  ignores `LOADTEST_SERIES_BUILD` and builds the checkout.
- The series holds the run lock for its whole run.
- A failed step stops the series. `run-series.sh` still writes the series `TABLES.md`, over the
  steps that ran (the failed step included when it wrote `summary.json`), and exits with status 1,
  naming the step.

- A step that never opened its window is read from its not-run record in the series directory, `step-<f>x.not-run.json` (Run one step, above).
  Its directory there is absent, or its `meta.json` names no window.

## The polls run

```bash
# From a checkout of the head: the seed at the base, then each commit's polls and writes steps.
packages/envoy/loadtest/polls-limits.sh <base> <head> <out>
# The negative control on that kept seed, Dispatch built from a copy of the head with its change uncommitted.
packages/envoy/loadtest/polls-limits.sh <base> <head> <out> --step control --control-src <copy>
```

`polls-limits.sh` measures Dispatch's two polls, `GET /api/v1/references/questions` and
`GET /api/v1/agents/{session_id}/answers`, at ten times production's mean rates
(`routes-polls.txt`, 641.7 and 374.1 requests a second), at a base and a head commit on one seed.
It refuses a checkout whose `HEAD` is not `<head>`, so that `loadgen`, `stack.sh` and the mix are
the head's, and it holds the run lock for its whole run (One run at a time, above).

- **The seed**, made once by the base's server: `stack.sh setup` with
  `LOADTEST_DISPATCH_COMMIT=<base>`, `start`, and `seed --force --polls`, which runs
  `loadgen seed-polls` after `seed-refs` (The seed, below). With `LOADTEST_REUSE_SEED=1`, and
  always for `--step control`, it takes the kept seed, and refuses one that `seed.meta.json` does
  not mark `polls` or that another Dispatch than `<base>` made. The head's server migrates each
  reset's copy at its boot.
- **The steps**, each into `<out>/<step>`, each after `stack.sh setup` at its commit, refused
  where `bin/envoy-dispatch.json` names another commit, and each with
  `--before-window polls-check.sh`, which reads the poll fixtures' counts back in the database
  that takes the load and refuses the step before its window where one is short:
  - `base-polls` and `head-polls`: `--route-mix routes-polls.txt --requests 1015.8 --events 0
    --sessions 400 --warmup 0s` for `LOADTEST_POLLS_DURATION` (default `30m`);
  - `base-writes` and `head-writes`: `--events 40 --requests 0 --sessions 400` for
    `LOADTEST_WRITES_DURATION` (default `10m`), ten times the stack's event rate, whose report is
    evidence of the revision triggers' cost beside the base's and gates nothing.

  `--step all` (the default) runs the four in that order, `--step base` and `--step head` one
  commit's two, and `--step control` one `control-polls` step whose Dispatch `stack.sh setup`
  builds from `--control-src` (`LOADTEST_DISPATCH_SRC`), refused unless that build names
  `<head>` and is dirty.
- **A set-aside polls step** (The set-aside rule, above) gives no verdict: its directory moves to
  `<out>/<step>.set-aside`, the step runs once more, and the run stops, naming the step, where it
  is set aside again.
- **The verdicts.** Each polls step is judged by `loadgen server-latency` over its
  `dispatch.log` from its window's start, with `--routes` naming both polls and `--scheduled`
  naming its `summary.json` (below). The control passes as a control where its question map fails
  on p95 and its answers poll passes. The script runs every step it was asked for, then exits 1
  where a polls step failed, where the control did not fail as it must, or where a head reading
  below is missing.

| File under `<out>` | What it holds |
| --- | --- |
| `<step>/` | The step directory (Run one step, above) |
| `<step>-latency.txt` | `loadgen server-latency`'s report of the step |
| `routes-polls-judged.txt` | The two polls, the routes a polls step must cover (`--routes`) |
| `head-cache-stats.txt` | `envoy_dispatch_question_blocks_cache_entries` and `envoy_dispatch_question_blocks_cache_bytes` of the head polls step, read every 30 s from its window's start on Dispatch's own `/metrics`, and the last reading at or before the window's end |
| `revision-tables-stat.txt` | `pg_stat_user_tables`' `relname`, `n_live_tup`, `n_dead_tup`, `last_autovacuum` and `autovacuum_count` of `question_document_revisions`, `question_owner_revisions`, `question_project_revisions` and `question_version_revisions` in database `dispatch` after `head-writes` |
| `verdicts.txt` | One line a step |

This tree's Dispatch serves `/metrics` on its HTTP port (`cmd/dispatch` `dispatchHandler`) and
reads no `DISPATCH_METRICS_ADDR`, so the stack's metrics port (`LOADTEST_METRICS_PORT`) refuses
every connection and the 5 s sampler skips every metrics sample. `polls-limits.sh` reads the
cache's two gauges at `http://127.0.0.1:<dispatch port>/metrics` instead, a read that writes no
request line.

### The server's time per route (`server-latency`)

```bash
"$LOADTEST_ROOT/bin/loadgen" server-latency --log <step>/dispatch.log --from <meta.json window_start> \
  [--to <RFC 3339>] [--routes <file>] [--scheduled <step>/summary.json]
```

It reads Dispatch's request lines, the one line each served request writes
(`msg="dispatch: request"`, `internal/dispatch/accesslog`), whose time is in `[--from, --to]`
(`--to` defaults to the log's end), and reduces them by method and route pattern to a table:
the count, p50, p95 and p99 of `elapsed_ms` by nearest rank, the max, the count of 1 s or more,
the 5xx and 503 counts, and the mean of `db_ms`. Each route is judged: p95 at most 300 ms, p99 at
most 1,000 ms, and 1,000 × 5xx at most the count.

- `--routes` lists the routes the run must cover, one `<METHOD> <route pattern>` a line, as the
  request line names them (blank lines and `#` lines skipped). A listed route with no line fails
  the run, and a route it does not list is reported as `not listed` and not judged.
- A request line that does not parse is counted and named by its line number, and fails the run.
  A line that is no request line is skipped and counted.
- `--scheduled` reads the step's `summary.json` and needs `--routes`. Each mix line of
  `requests.routes`, keyed `<caller> GET <template>`, is credited to the one listed route whose
  pattern its template's path (before its `?`) matches segment by segment, a `{...}` segment of
  either matching any one segment, so the answers poll's empty and full window lines sum into its
  one route. A mix line that matches no listed route, or several, fails the run, naming it, and is
  credited to none. Beside each listed route the table gives the generator's `scheduled`,
  `dropped`, `sent` and `answered` counts and the server's `200s` and `304s`, and the route fails
  where nothing was scheduled for it (no mix line is credited to it, or those credited scheduled no
  arrival), where its 200s are more than 5% below its schedule, where it answered any 304 (the mix
  sends no `If-None-Match`, so a 304 read no row), or where a sent request has no request line. A
  step that `summary.json` sets aside takes no verdict: each route's verdict is the set-aside
  reason.
- It exits 1 when the run fails or takes no verdict, after it prints the report.

`server_latency_test.go` holds it to two captured logs: `testdata/request-lines-production.txt`
(production's request log) and `testdata/request-lines-stack.txt` (a stack's `dispatch.log`), each
with the command that captured it on its first lines and with `host`, `address` and `peer` replaced
by documentation values; and to `testdata/summary-polls.json`, the schedule of the polls capture
step (two minutes at 101.58 requests a second, the head's `loadgen` against the base's server).

## The document-room steps

Four named steps measure the document rooms' database work before and after a change. Each is
one `run-step.sh` command. Run each on
the build before the change and on the build after it, back to back, with the same seed, and
give each run its own name (for example `1x-before` and `1x-after`):

```bash
# 1x: the full REST mix of step-1x, plus 20 editors at 2 updates/s on 10 specs.
packages/envoy/loadtest/run-step.sh 1x --events 4 --sessions 400 --requests 60 \
  --editors 20 --editor-rate 2 --editor-docs 10
# 10x: the full REST mix at 10 times 1x, plus 200 editors at 2 updates/s on 100 specs.
packages/envoy/loadtest/run-step.sh 10x --events 40 --sessions 4000 --requests 600 \
  --editors 200 --editor-docs 100
# The editors of 1x over the 0.25x REST mix, which main at c3d09eec survives (plan D7.6).
packages/envoy/loadtest/run-step.sh editors-1x-over-0.25x --events 1 --sessions 100 --requests 15 \
  --editors 20 --editor-docs 10
# The editors of 10x over the 0.25x REST mix.
packages/envoy/loadtest/run-step.sh editors-10x-over-0.25x --events 1 --sessions 100 --requests 15 \
  --editors 200 --editor-docs 100
```

- The 10x step runs 4,000 sessions, as plan D7.6 names it; the series' `step-10x` runs 1,000
  (Run the series, above). Its sessions wrap over the 1,000 issues.
- The editor rate is 2 updates a second in every step (`--editor-rate`'s default).
- The editors' tables are Editors and Document rooms (The tables, below). `loadgen tables` over
  the step directories puts the runs side by side.

## The stack (`stack.sh`)

| Command | What it does |
| --- | --- |
| `stack.sh setup` | Builds `envoy-dispatch` (from `LOADTEST_DISPATCH_SRC`, or `LOADTEST_DISPATCH_COMMIT`'s commit), `envoy-listener` and `loadgen` into `$LOADTEST_ROOT/bin`, with `bin/envoy-dispatch.json`, the build's record. Installs `nats-server` at the version that `packages/envoy/go.mod` pins, with `go install`. Installs Postgres with pgvector from the `pgserver` wheel, and builds `btree_gin` into it. Runs `initdb`. Writes `stack.json`. Each run does it again, incrementally. |
| `stack.sh start` | Starts Postgres, the proxy, NATS and the listener. It keeps a process that already runs. It refuses a port that another process holds, and names that process when this PID namespace can see it. Dispatch (and the listener's latency proxy) start only in `seed` and `reset`. |
| `stack.sh seed [--force] [--min-events N] [--polls]` | Makes the seed template `dispatch_seed` (The seed, below). It does nothing when `dispatch_seed` and `seed.meta.json` exist. `--force` drops the old seed and seeds again. `--min-events N` extends the event log to N rows (The seed, below); on an existing seed with fewer rows, it extends that seed in place, in seconds, without seeding again. `--polls` runs `loadgen seed-polls` after `seed-refs`, links the recorded reply chains' `reply_to` in one statement before `seed-finish`, writes `polls-seed.json` and marks `seed.meta.json` with `polls`; over a kept seed without that mark it is refused, naming `--force --polls` (The polls run, above). |
| `stack.sh reset [LOG]` | Resets the stack to the seed and starts Dispatch, with its log in `LOG` (default `$LOADTEST_ROOT/logs/dispatch.log`). `run-step.sh` does this before each step. |
| `stack.sh reset --replay [LOG]` | The same from this build's prepared replay template (The replay, below), refused without one; before Dispatch starts, `loadgen replay-checksum -db dispatch` into `$LOADTEST_ROOT/replay/last-reset.json`. |
| `stack.sh restart-dispatch` | Stops Dispatch by the pid in its pidfile (SIGTERM, then SIGKILL after 60 s) and starts it again as the last `reset` started it: the binary and database, the Postgres path (`pg_direct`), the listener path (`envoy_rtt`) and the log (`dispatch_log`) that `stack.json` recorded, the log appended after a `stack.sh: restart-dispatch` line. It waits for `/healthz`, and writes the new pid into `stack.json` and the pidfile. The listener's latency proxy keeps running. `loadgen run -restart-at` calls it. |
| `stack.sh replay-manifest --bundle-pack FILE --bundle DIR [--seed-dir DIR] [--part-version N]` | Prints a replay manifest from `replay-pack`'s JSON, the bundle's `bundle.meta.json` and `replay-seed`'s `seed.meta.json` (`"seed": null` without `--seed-dir`), every part at version N (default 1). |
| `stack.sh replay-get [--manifest FILE] [--from-dir DIR]` | Gets, verifies and unpacks the manifest's bundle, and restores its seed dump into the template `dispatch_replay_seed` (The replay, below). |
| `stack.sh replay-prepare` | Makes this build's replay template `dispatch_replay_<key>` from `dispatch_replay_seed` (The replay, below). |
| `stack.sh stop [NAME...]` | Stops `dispatch`, `envoy_proxy`, `listener`, `nats`, `proxy` and `postgres`, or only the named ones. |
| `stack.sh status` | Prints this root's ports and the `stack.json` that records them, each process's pid and ports, and the seed's migration, build commit, counts and event extension. |
| `stack.sh build-info` | Prints the commit of the Dispatch checkout (`LOADTEST_DISPATCH_SRC`) and `true` or `false` for uncommitted changes in its tree, as `<commit> <dirty>`. `run-step.sh` records them in `meta.json`. |
| `stack.sh loadgen ARGS...` | Runs `$LOADTEST_ROOT/bin/loadgen` with the stack's environment, from the root, with `LOADTEST_STACK_SH` (this script's path), the run's `LOADTEST_LOCK_TOKEN`, and, under `LOADTEST_SERVER_CPUS`, that list's CPU count as `LOADTEST_SERVER_CPU_COUNT` (`common.sh` `server_cpu_count`, the count Dispatch's `GOMAXPROCS` defaults to), without which `loadgen run` refuses a server list. `run-step.sh` and `run-series.sh` call `loadgen` this way. |

`setup`, `start`, `seed`, `reset`, `restart-dispatch`, `stop`, `replay-seed`, `replay-get` and
`replay-prepare` take the run lock for their run, and are refused while another run holds it (One
run at a time, above).

The processes:

- **Postgres** 16.2 with pgvector, from the `pgserver` wheel, and `btree_gin` built from
  PostgreSQL 16.2's source. `initdb` adds the root report's settings: `max_connections 800`, `shared_buffers 1GB`, `fsync on`,
  `log_min_duration_statement 50ms`, `log_lock_waits on`. It also adds
  `track_commit_timestamp = on`, for the delivery latency from commit, and
  `unix_socket_directories = ''`, for TCP only. Its logs are in `$LOADTEST_ROOT/pg/log`.
- **The latency proxy**, `loadgen proxy -rtt 1ms -stats 127.0.0.1:<proxy_stats>`. It holds each
  chunk for half the round trip in each direction. Dispatch reaches Postgres through it. In the
  root report, `-rtt 1ms` added about 4 ms per round trip: `select 1` took 4.18 ms p50 through the
  proxy and 0.13 ms directly. A short sleep in gVisor oversleeps. With `-stats`, it also reads the
  Postgres wire protocol of every connection and serves its counts at `GET /stats` (Document
  rooms, below). The parse reads the chunks the relay has already copied, on its own goroutines,
  and never blocks the relay, so the delay is the same with or without it. Its CPU is in the
  `proxy cores` column.

  `stack.sh start` keeps a proxy that already runs. A proxy started from an older `loadgen` serves
  no wire counts, so after a `setup` that rebuilt `loadgen`, run `stack.sh stop proxy` and
  `stack.sh start`. A `stack.json` from before `proxy_stats` gains it at the next `setup`, which
  refuses while a stack process runs: `stack.sh stop` first.
- **NATS** with JetStream: `nats-server -js -a 127.0.0.1 -n <stack name> -m <monitor port>`, on a
  fresh store directory at each start.
- **The listener**, with `ENVOY_MACHINE_ID=<stack name>` and a random API token.
- **Dispatch**, with a random agent token and header identity
  (`DISPATCH_IDENTITY=header:X-Dispatch-User`, `DISPATCH_IDENTITY_HEADER_TRUSTED=1`). It reaches
  the stack's listener (`ENVOY_URL`) and NATS. It gets no `AWS_*` variables, so it calls no
  embedding model. `DISPATCH_WEB_DIST` is an empty directory. `DISPATCH_PPROF_PORT` is the pprof
  port. The harness sets `DISPATCH_METRICS_ADDR=127.0.0.1:<metrics port>` for #2402's server-side
  Prometheus listener. This tree's Dispatch ignores the variable, so the 5 s sampler records each
  scrape as a failed read and the metric columns stay empty (Pools and admission, below).
- **The listener's latency proxy** (`envoy_proxy`), only under `LOADTEST_ENVOY_RTT` (run-step.sh
  `--envoy-rtt`): `loadgen proxy -rtt <d>` from `LOADTEST_ENVOY_PROXY_PORT` to the listener.
  Dispatch's `ENVOY_URL` names it; `loadgen` reaches the listener directly. `reset` starts it
  before Dispatch, and stops an earlier one first. Its log is `$LOADTEST_ROOT/logs/envoy-proxy.out`.

`stack.json` holds the stack name (`loadtest-<random>`), the two random tokens, every port
(`ports.metrics` included) and every pid, and how the running Dispatch was started: `pg_direct`,
`envoy_rtt` and `dispatch_log`. It is mode 600. `loadgen` reads every endpoint and token from it.

## The seed

`stack.sh seed` makes the database that every step starts from. It takes 37 to 50 minutes on a
2-vCPU pod: 14 to 27 minutes for the issues and comments with the wait for the block index
(1,086 s and 1,600 s in two seeds on 2026-10-27, 14 minutes on 2026-10-29), and about 23 minutes
more for the references (2,232 s for the whole seed on 2026-10-29). It does these steps:

1. It creates database `dispatch` and starts Dispatch (log: `$LOADTEST_ROOT/logs/dispatch-seed.log`).
2. `loadgen seed` writes through Dispatch's API with 8 writers (log: `$LOADTEST_ROOT/logs/seed.log`):
   - 4 projects, `LGA`, `LGB`, `LGC` and `LGD`, with 400, 300, 200 and 100 issues.
   - One spec (`spec.md`) per issue. Every fifth issue (20%) gets a 40-50 KB spec with 18-row
     tables. The others get 4-12 KB specs with 4-row tables. Each spec has one `Revision token r0`
     line. Each table row has a unique cell `Requirement <project>-<n>-R<row> holds`, which
     anchored comments quote.
   - 8 comments per issue. Every second comment is anchored to a requirement cell. So each issue
     has 4 anchored and 4 plain root comments.
   - The route of each issue, in key order: issue i goes to session `ses-lg-<i>` (4 digits). Thus
     no step spends its warm-up on route changes.
3. `loadgen seed-refs` adds the `dispatch://` references, with 8 writers (log:
   `$LOADTEST_ROOT/logs/seed-refs.log`), so `GET /api/v1/issues/{key}/references` does the work it
   does in production:
   - 1,000 target documents, `ref-target-<n>.md`, on the 600 issues of `LGB`, `LGC` and `LGD`:
     target n on the n mod 600-th of them, in key order. No step writes a `ref-target-*` document,
     so the targets stay as the seed wrote them.
   - 19,471 versions in all. Each target's version count is drawn from
     `refs-sample-2026-10-27.json`, the per-member version counts of 160 production issues'
     references answers on 2026-10-27. Each target has 1 to 3 writers from a pool of 600, and the
     first of them creates it.
   - Each writer is a session actor whose origin is padded, so its one-actor author list encodes
     to 231 bytes, production's mean per version row.
   - One `references.md` per `LGA` issue i, in key order. It cites as many targets as the sampled
     issue at position i mod 160 had members, each as
     `dispatch://<KEY>/artifact/ref-target-<n>-md`. 310 of the 400 issues get one; the other 90
     cite nothing and get none.
   - The whole plan comes from one generator seeded 650, so every seed writes the same documents
     with the same writers. `refs_test.go` pins it.
4. `loadgen seed-finish` (`seedfinish.go`) runs while Dispatch still runs. It reaches Postgres
   directly, not through the proxy. It waits until the outbox publishes every seed event (at most
   900 s). Then it waits until Dispatch's block-index backfill owes nothing
   (`document_block_versions` with a null version and `block_grammar_owed` both empty, at most
   900 s; a build older than migration 0121 has neither table and skips this wait). A seed that
   still owed the backfill would give every step about 100 s of it in its window: Dispatch indexes
   20 documents every 2 s. Then it deletes the idempotency keys of the reference writes
   (`request_keys`, a build older than migration 0137 has none), which protect retries during the
   seed only, and checks that none is left. Left in the template, Dispatch's sweep of keys older
   than a day would delete about 19,800 rows inside the window of every step on a seed older than
   that. Then it runs `vacuum analyze` and installs the commit-time trigger (`commit-trigger.sql`,
   which `loadgen trigger-sql` prints). `cluster.sh seed` runs the same command.
5. It stops Dispatch.
6. With `--min-events N`, it extends the event log to N rows (below), then runs `vacuum analyze`:
   the clones are written after `seed-finish`'s own analyze, so they need their own.
7. It writes `seed.meta.json` and renames the database to `dispatch_seed`, the template.

The seed content does not depend on the clock. Each issue's text comes from a generator seeded by
its project and number.

**The event-log extension.** A stale socket of the restart scenario resumes 12,600 events behind
the head, so the log has to hold at least that many. The issue and comment seed writes 10,004
events, and the reference seed one more per target version and source document. `--min-events N`
clones `comment.created` events, as test data, until the log holds N rows: the seed's comment
events in id order, from the first one again when more are needed, each clone a new row on its
source's issue with that issue's next sequence number (the issue's `last_seq` moves with it),
`published_at` set (so the outbox publishes none of them) and `created_at` the time of the
extension. The clones carry their source's payload, so `comment.created` events repeat comment
ids; nothing in a step reads them but the replay and the issue event list
(`GET /api/v1/issues/{key}/events`), which shows each issue about three more comment events.
`--min-events 13000` holds the restart scenario's floor on a seed that holds fewer rows, and adds
nothing to one that already holds more. On an existing seed with fewer rows,
`stack.sh seed --min-events N` extends `dispatch_seed` in place, vacuums its event table and
rewrites `seed.meta.json`.

`$LOADTEST_ROOT/seed.json` is what `loadgen run` reads: the project keys and, per issue, its key,
project, `artifact_id` (the spec), `spec_name`, `spec_bytes`, `quotes` (the requirement cells),
`anchored_comment_ids`, `plain_comment_ids` and `route`. `loadgen seed-refs` reads the same file
for the issue keys.

`$LOADTEST_ROOT/seed.meta.json` records `migration` (the highest Dispatch migration applied),
`migrations` (every Dispatch migration version applied, in order), `build_commit` and `build_dirty` (the Dispatch checkout), `dispatch_commit`,
`dispatch_binary_sha256` and `dispatch_build` (the whole of
`$LOADTEST_ROOT/bin/envoy-dispatch.json`: the Dispatch that made the seed, another commit than
`build_commit` when `setup` ran with `LOADTEST_DISPATCH_COMMIT`), `created_at`, `seed_seconds`,
`postgres_version`, `counts` and `event_extension`. `counts` holds projects, issues, comments,
artifacts, artifact versions, `ref_targets` (the artifacts named like `ref-target-%`),
`ref_target_versions` (their versions), `ref_sources` (the artifacts named `references.md`),
`artifact_refs` (the rows of `refs` that point at an artifact) and events. `event_extension` is
`{min_events, cloned_comment_events}`, or `null` without `--min-events`. The reference plan writes
1,000 targets, 19,471 target versions and 310 source documents. Before the references and without
`--min-events`, one seed counted 4 projects, 1,000 issues, 8,000 comments, 1,000 artifacts, 1,000
artifact versions and 10,004 events.

### Read the references back

Two commands read what the reference seed wrote. Each needs Dispatch running, so each follows a
reset:

```bash
packages/envoy/loadtest/stack.sh reset
packages/envoy/loadtest/stack.sh loadgen refs-shape
packages/envoy/loadtest/stack.sh loadgen refs-fetch -out $LOADTEST_ROOT/references.tsv
```

`refs-shape` reads every `LGA` issue's references answer, with no query, and prints the members,
version rows and response bytes per issue (p50, p90, max, mean), the share of author lists that
differ and the author bytes per row. It passes when the mean version rows are within 25% of
production's 3,187, the distinct author-list share is in [0.03, 0.12], and the author bytes per
row are within 25% of 231. It prints `PASS` or `FAIL` and exits 1 on a failure.

`refs-fetch` writes one TSV row per seeded issue, in key order: key, status, ETag, body sha256 and
bytes. Two builds' answers compare row by row.

## The spec loop's seed

The Verified Linux spec loop has a seed of its own ([INFRA-988](dispatch://INFRA-988)), because
its records are not the shape of the one above: the loop's work is 891 proposals, each a Dispatch
issue whose requirement ids are comment threads on the proposal's part documents, with review
pages and a review index for each proposal its driver is live on.

| What the seed holds | Count |
| --- | --- |
| Proposals, one Dispatch issue each | 891 |
| Requirement threads, one comment row each | 334,536 |
| Superseding lines, a reply in their own thread | 130,066 |
| Bytes of thread text | 564,113,205 |
| Review pages | 6,057 |
| Review indexes, one per proposal the driver is live on | 536 |

Those are the loop's own counts of 2026-10-26, from `proposals-64796913-byid.tsv`: one row per
proposal, by requirement id. The file's totals are the seed's identity. `loop-seed-plan` refuses a
source file that disagrees with one of them, naming that total, rather than plan a different seed
under this one's name.

Four commands run in this order. The first needs no stack and no network; the second writes
through Dispatch's API, with the endpoint flags of the deployment it writes to (The guard, below);
the last two read Postgres directly.

```bash
packages/envoy/loadtest/stack.sh loadgen loop-seed-plan -out $LOADTEST_ROOT/loopseed.plan.json [-seed 1] [-rehearsal <n>]
packages/envoy/loadtest/stack.sh loadgen loop-seed-write -plan $LOADTEST_ROOT/loopseed.plan.json \
  -out $LOADTEST_ROOT/loopseed.meta.json [-project LOOP] [-workers 8]
packages/envoy/loadtest/stack.sh loadgen loop-seed-check -plan $LOADTEST_ROOT/loopseed.plan.json \
  (-pg <postgres url> | -pg-file <path>)
packages/envoy/loadtest/stack.sh loadgen loop-seed-export -plan $LOADTEST_ROOT/loopseed.plan.json \
  (-pg <postgres url> | -pg-file <path>) -out $LOADTEST_ROOT/loopseed.seed.json
```

1. **`loop-seed-plan`** turns the source file into the plan of the records a deployment must hold
   to carry the loop. It reads nothing from the network and draws every size from `-seed` alone,
   so one seed gives one plan on any machine. It records each part's counts and byte totals, never
   one record per thread: 334,536 thread records would make a file nobody can read, and the writer
   expands a part into its threads again as a pure function of the plan and the indexes.
2. **`loop-seed-write`** sends the plan through Dispatch's API: the project, one issue per
   proposal, each proposal's part documents in order, the requirement threads that anchor on their
   own quote rows in those documents with their replies and their resolves, and each live
   proposal's review pages and review index. A worker takes one proposal at a time and expands one
   part at a time, so a run holds one part's markdown and one part's threads per worker, never the
   plan's 334,536 threads or its 564 MB of bodies.
3. **`loop-seed-check`** prints one line per check — the proposal issues, the comment rows, the
   thread text bytes, the review pages, the review-page bytes, the review indexes, the part
   documents, and the documents past a cap, which must be 0 — and exits non-zero when one fails. A
   count the plan fixes exactly is judged exactly; a byte or row total is judged within 1%, since
   a deployment's own rendering and a refusal the run recorded both move a total by a fraction of
   a percent. Every expected number comes from the plan file, never from a constant typed again.
4. **`loop-seed-export`** writes `loopseed.seed.json`, which `loadgen run -loop-seed` reads: for
   every proposal its issue key, the artifact ids of its part documents with the last marked, the
   spare quote rows an anchored write can take, its review pages and review index, a capped sample
   of its open and of its resolved thread ids (`-threads-per-proposal`), and the requirement-id
   count a read or a write is drawn by. The file also carries the project key, the plan identity
   and the two search-term lists a requirement query reads by. A proposal the id map does not hold
   — a write the deployment refused — is recorded with what it has, and the file's missing counts
   say how many of each kind the export could not fill, so a run never reads nothing in silence.

**`-rehearsal n`** plans the first n proposals alone, for a stack too small for the whole seed. It
is a cut of the whole plan, not a plan of its own, so it writes byte for byte what the whole seed
writes for those proposals, and no second planner can drift from the one the loop's seed comes
from. The plan records the cut; every count `loop-seed-check` judges comes from the plan, so a
rehearsal is checked against its own totals, and both commands say so in their last line:
`loop-seed-plan -rehearsal 10` on this checkout planned 10 issues, 16 parts, 5,030 comment rows
and 16 review pages, with their byte totals, and marked the line `(a rehearsal of 10 of 891
proposals)`; `loop-seed-check` ended `all 8 checks passed (a rehearsal of 10 proposals, not the
loop's whole seed)`. An `n` at or above the source's proposal count gives the whole plan back,
unmarked.

The plan stays under the caps these records meet in Dispatch, because a write past one is a
refusal and not a slow write:

| Cap | What it bounds |
| --- | --- |
| 1 MiB | One document's comment margin, over every record it ever held (`internal/dispatch/docs/growth.go`); a write past it answers 413 `CAP_EXCEEDED`. |
| 256 KiB | One margin record: a comment and its replies, written whole at every change. |
| 1 MiB | One document's markdown (`internal/dispatch/pmdoc/elements.go`). |
| 65,536 bytes | One markdown element. |
| 32,000 UTF-16 units | One comment body (`internal/contracts/generated.go`); a longer body answers 400 `CAP_EXCEEDED`. Every body this seed writes is ASCII, so a body's bytes are its UTF-16 units. |

Under them, an earlier part's threads fill at most 95% of the margin cap and the last part of a
proposal stops at 70%; a part's markdown fills at most 95% of its cap, of which its quote rows and
spares take at most half and at most 16,384 rows, so the proposal's own text always has the other
half; and a proposal has at most 999 parts.

The last part of each proposal carries **64 spare quote rows that no thread uses**. They are what
a step's `requirement` writes anchor on: a new requirement thread needs a line in the document to
quote, and the 70% that part's margin stops at is what leaves room for the threads a run writes.
A run that takes all 64, or that meets a 413 on that document, opens a part document of its own
with 64 fresh rows and counts it (`summary.json` `loop.new_parts`, `loop.cap_exceeded`).

**`loop-seed-write` resumes, one object at a time.** Every created object is recorded in
`public.loadtest_loop_ids` — the plan that minted it, its kind, its logical path and its local id
— the moment it exists, as `replay-seed` records a logged id in `public.loadtest_replay_ids`. A
second run of the same plan against the same database reads that map whole at the start and skips
every write whose path it already holds, so a run over a plan the map holds any part of writes
exactly the objects the map lacks: a proposal written half way through has the rest of it
written, down to one reply of one thread. Every write also carries an idempotency key minted
from the plan's identity and that same path, so a retry of a write whose answer was lost adds
no second object either. Only a failure of the id map itself stops a run, since without it a
resume would write everything again. A refusal is data, not a failure: a 413, a 400
`CAP_EXCEEDED` or any other non-2xx answer is counted by route and error code, and every object
it left unwritable that the map does not already hold is counted as skipped — so what a run
reports as skipped is what the plan still lacks, and the run goes on. A write that landed with no
answer to give (`409 KEY_COMMITTED`, or a replayed 2xx reading `ANSWER_NOT_KEPT`) is no refusal:
the run reads what it made back from its route's own list (the project's issues, the issue's
documents or comments) by its title, name or body, records it and counts it written. Only one
that read finds nothing is counted, as `LANDED_UNREAD`.

**The map is a table of `public`, and every statement of this package names the schema of every
Dispatch table it reads.** Postgres's default `search_path` is `"$user", public`, so a schema
named as the database's login is stands in front of `public` for every unqualified name. A
`create schema` of this tool's under a login called `loadtest` made such a schema on the
deployment; Dispatch's own `create table if not exists` then built a second, empty copy of its
whole schema there at the next restart and served it, while the seed sat in `public`
(dispatch://INFRA-988). This tool now creates no schema at all — `public.loadtest_loop_ids`,
`public.loadtest_event_commits`, `public.loadtest_replay_ids` and
`public.loadtest_replay_anchors` are its four tables — and names `public.` in every statement, so
a login called anything at all reads the same tables.

On the local stack of a 2-vCPU pod at this checkout, the rehearsal of 10 proposals wrote 6,214
objects in 19m51s with 0 refusals; the same command again wrote 0 and skipped 6,214 in 60 ms;
`loop-seed-check` passed all 8 of its lines; and `loop-seed-export` wrote the run's seed.

## The embedding gate and the stub embedder

A step that starts the moment the seed ends would measure a deployment still embedding its own
fixture, and a meaning search over it would rank a fraction of the seed. So `seed-finish` waits:

```bash
packages/envoy/loadtest/stack.sh loadgen seed-finish (-pg <postgres url> | -pg-file <path>) \
  -url <dispatch url> -token-file <path> [-embed-timeout 8h] [-embed-progress <path>]
```

Without `-url`, `seed-finish` does what it always did (The seed, above) and says that it is not
waiting for meaning search. With `-url`, it also polls Dispatch's coverage report until nothing
lacks a vector, writing one entry per poll to `-embed-progress` (default
`$LOADTEST_ROOT/seedfinish.embed.json`), and the run's record keeps that progress. The gate has a
bound of its own, `-embed-timeout` (default 8h), because it waits on hours of the embed queue's
work rather than on a count Postgres settles in minutes.

It refuses rather than waits wherever waiting cannot help:

- **A deployment that holds none of the seed.** The coverage report counts no issue at all, so
  the database `-url` reads is not the one `-pg` was seeded, or the seed did not land. Nothing
  lacks a vector in a database that holds nothing, so without this the gate reported "meaning
  search covers the seed: 0 items current" and the seed finished 0; it is the only check of
  `seed-finish` that reads the deployment rather than the database, so a seed written to another
  database shows up here or nowhere.
- **No embedder.** The coverage report answers identity, place and model as null, so nothing the
  deployment holds is ever embedded. The refusal names `DISPATCH_EMBEDDER` and the
  `DISPATCH_AZURE_*` settings, and `loadgen stub-embed` as what stands in for Azure.
- **Rows Dispatch gave up on.** The refusal names what failed.
- **Coverage unreadable for the whole timeout**, and **vectors still lacking at the timeout**,
  which names what lacks them. A read that fails for now is no refusal: it is read again until the
  timeout has passed.

`loadgen stub-embed` is the Azure AI Foundry endpoint, stood in for a deployment that has no Azure
resource:

```bash
packages/envoy/loadtest/stack.sh loadgen stub-embed -key-file <path> \
  [-listen 127.0.0.1:8443] [-cert-out $LOADTEST_ROOT/stub-embed.pem] [-host <name or address>] [-throttle-every 0]
```

Dispatch's own client is the contract (`internal/dispatch/embed/azure.go`): the stub serves the
route and api-version that client posts to, answers one vector of 1,536 floats per input text, and
refuses what Azure refuses — a batch past 96 texts or 320,000 bytes of input, a width other than
1,536, and a request whose api-key header is not the key it was given. Each vector is derived from
its text alone, so the same text has the same vector in every process and on every machine: a seed
embedded twice ranks the same both times. It serves **https** with a certificate it generates and
writes to `-cert-out` as PEM, because Dispatch refuses an endpoint that is not an absolute https
URL with a host and no query or fragment (`cmd/dispatch/embedder.go`); whoever starts Dispatch
points `SSL_CERT_FILE` at that file and Dispatch trusts the stub with no other change.

**The pace is Dispatch's own, never the stub's.**
`DISPATCH_AZURE_EMBED_TOKENS_PER_MINUTE` bounds what Dispatch spends — 1,000,000 for the
production deployment — and background work gets two thirds of it. The stub answers as fast as it
can hash, which is faster than that pace, so a seed waits on Dispatch's queue and not on this
server. `-throttle-every n` answers 429 to every nth batch, which is the one way to exercise the
queue's throttle path without a real quota.

`LOADTEST_DISPATCH_ENV` names a file of `NAME=value` lines that `stack.sh` appends to Dispatch's
environment when it starts it. It is a file rather than a variable so a key never reaches another
process's argv or environment listing. These five lines point the local stack's Dispatch at the
stub:

```text
DISPATCH_EMBEDDER=azure
DISPATCH_AZURE_EMBED_ENDPOINT=https://127.0.0.1:8443
DISPATCH_AZURE_EMBED_KEY=<the key in the stub's -key-file>
DISPATCH_AZURE_EMBED_TOKENS_PER_MINUTE=1000000
SSL_CERT_FILE=<the stub's -cert-out>
```

## The reset

Every step starts from the same state, so the before and after runs of a fix start equal.
`stack.sh reset` does these steps:

1. It stops Dispatch and the listener.
2. It drops database `dispatch` and creates it again from the template `dispatch_seed`.
3. It restarts NATS on a fresh JetStream store, then the listener.
4. It stops the listener's latency proxy, and under `LOADTEST_ENVOY_RTT` starts it again with
   that round trip.
5. It starts Dispatch on the step's build and waits up to 120 s until `/healthz` reports `ok` and
   `nats`. If not, it prints the end of the log and exits with status 1.

The generator's revision tokens start at `r0`, because the database is at the seed again.

## Before and after across commits

```bash
packages/envoy/loadtest/stack.sh setup         # build this checkout's Dispatch, listener and loadgen
packages/envoy/loadtest/stack.sh start
packages/envoy/loadtest/stack.sh seed --force  # seed with a build that has loadgen seed-refs
LOADTEST_SRC=<older checkout> packages/envoy/loadtest/run-step.sh step-1x-before \
  --events 4 --sessions 400 --requests 60
packages/envoy/loadtest/run-step.sh step-1x-after --events 4 --sessions 400 --requests 60
```

Seed with a checkout that has `loadgen seed-refs`. The references are part of the seed, and a
loadgen older than them cannot write them: `stack.sh seed` asks that loadgen for `seed-refs -h` and refuses
to drop the template, naming the cause. The references add no Dispatch migration, so a seed with
them sits at the migration level a seed without them sat at, and an older build's steps run on it.

`stack.sh seed` builds nothing. It uses the binaries of the last `setup`, so run `setup` with the
checkout that seeds first. `setup` builds `loadgen` from `LOADTEST_SRC` too, so that checkout must
hold this package. For an older Dispatch whose checkout lacks this package (or lacks a flag the
step uses), keep `LOADTEST_SRC` on this checkout and name the older one in
`LOADTEST_DISPATCH_SRC`: the same `loadgen` then runs against both builds.

```bash
LOADTEST_DISPATCH_SRC=<base checkout> packages/envoy/loadtest/run-step.sh restart-before <flags>
packages/envoy/loadtest/run-step.sh restart-after <flags>
```

`LOADTEST_DISPATCH_COMMIT=<rev>` is the other way to name that older Dispatch: `setup` then builds
`envoy-dispatch` alone from that commit of `LOADTEST_SRC`, in a `git archive` export of its
`packages/envoy` (The replay, below), and ignores `LOADTEST_DISPATCH_SRC`. Use it when the older
build is a commit of this checkout rather than a checkout of its own.

`run-step.sh` with another `LOADTEST_SRC` or `LOADTEST_DISPATCH_SRC` prepares the stack for that
checkout: it runs `setup`, which builds that checkout's Dispatch, listener and loadgen into
`$LOADTEST_ROOT/bin` over the ones the seed used, `start` and `seed`, which does nothing while the
template and `seed.meta.json` exist. Then it compares the Dispatch that `setup` built with
`seed.meta.json`: the `migrations` of `bin/envoy-dispatch.json`, the build record `setup` wrote,
and, without that record, the migration files in the Dispatch checkout
(`packages/envoy/internal/dispatch/store/migrations` of `LOADTEST_DISPATCH_SRC`), with the set
`seed.meta.json` records. It refuses a build that lacks a version the seed holds, naming it; a
build holding the seed's set runs. A migration merged below the seed's highest is caught too,
which comparing only the highest would read as equal. For a build that holds versions the seed
lacks, it prints a note naming how many: a backfill that those migrations start runs inside each
step of that build. A `seed.meta.json` or a build record written before it recorded `migrations`
is compared by its highest migration alone, with a note saying so. For example, a build at migration
0128 on a seed at 0120 indexes the blocks of all 1,000 specs in every step. A newer build migrates
the restored copy forward when Dispatch starts; an older build cannot start on a seed that a newer
build made. To measure one build alone, seed with it (`stack.sh seed --force`, with a checkout that
has `seed-refs`). `meta.json` records the build commit and whether the tree had uncommitted
changes.

Committed rate at 1x varies from run to run. Across the runs of 2026-10-27 it was 0.34 to 2.14
events/s. The lowest ran a build at migration 0128 on a seed at 0120, with the block-index backfill
inside the step. With a seed made by the same build, eight 1x runs committed 0.74, 1.16, 1.38,
1.63, 1.77, 1.81, 1.83 and 1.95 events/s (median 1.70), each with the commit-order lock held in
99.6-100% of samples and 41-46 waiters (p50), and `box_busy_before` at most 1%. That number sees
only this pod's CPU: other pods on the same node are not in `/proc/stat`. So a before and after
compares several runs of each side (five or more), and their medians, not one run of each.

## The load

### Sessions

Each of N sessions (`ses-lg-0000`, `ses-lg-0001`, ...) works on one issue and watches four more:
session i has issue i mod min(N, 1,000), and the issues 37, 74, 111 and 148 places after it, with
the same wrap. A step with fewer than 1,000 sessions touches only the first N issues in key order.

- Each session registers with the listener as the pi plugin does: `POST /v1/interests/subscribe`,
  `self_subscribed: true`, port 0. It sends a heartbeat every 90 s. The heartbeats of all sessions
  are spread evenly. It advertises no capability, or with `--mention-frac` the capability `steer`
  (Comment mentions, below).
- A session subscribes nothing over core NATS: it is delivered to by the relay of its own
  consumer alone, so a core subscription here would count copies no plugin receives. The sessions
  share 50 NATS connections. `run.log` records the subscriptions (one relay subject per session,
  N expected), the sessions registered and the registration errors.

#### Consumer delivery

Each session does what the pi plugin does, since a session receives only what its own consumer
holds:

- It subscribes its relay subject, `notifications.envoy.deliver.<session>`, before it registers.
- Its registration carries `delivery: {consumer: true, epoch}`, with one random epoch per NATS
  connection. The run reads each answer's `delivery.mode`. `summary.json`
  `sessions.delivery` counts the sessions whose last answer was `consumer`, those whose last
  answer named no consumer, and those that got no answer at all. The listener refuses a
  registration it can give no consumer, so such a refusal is counted among the registration
  errors, and a step with any session not on consumer delivery measured a path that delivers
  nothing to it.
- It answers each relay frame `received`, then `done`, on the frame's reply subject. The frame is
  the session's receipt: the first frame of each stream sequence counts, matched to its write by
  the event id in the payload. A frame of a sequence that the session has received already counts
  as a duplicate, not as a receipt.

A relay frame carries the stream's store time of the event (`Envoy-Stored-At`). The **delivery
latency from publish** is the receipt time minus that time, over the same receipts as the other
latencies (`events.delivery_ms_from_publish`). Each relay frame is a row of `relay-frames.csv` in
the step directory.

`loadgen` subscribes `$JS.API.CONSUMER.MSG.NEXT.ENVOY_NOTIFICATIONS.>` on a connection of its own
and counts the pull requests on the stream's consumers, those of session consumers
(`s-<session>`) apart. The 5 s sampler also reads NATS `/jsz`: the JetStream consumers and API
requests.

The run counts the stream's consumers twice over, and the two counts answer different questions.
`sessions.stream_consumers` is `ENVOY_NOTIFICATIONS`'s own `consumer_count`, from the stream's
info, at the step's start and at its end: the session consumers, the listener's durable and
Dispatch's, and nothing else. Its two counts are what the step's health rule judges, by their
difference (A step whose stream gains more consumers than its sessions fails, above).
`resources.js_consumers_max` and
`js_consumers_last` are the 5 s sampler's `/jsz` count of every consumer the server holds, the
key-value buckets' watchers among them, so that number is larger and says nothing about one
stream.

#### The spec loop's sessions

A step with `loadgen run -unit-starts <per s>` runs the spec loop's own sessions beside the flat
`-sessions` population above, which a step without the flag still runs alone. There are two
classes, and `summary.json` counts each apart (`events.by_class`):

- A **unit session** is what the loop's spec work is made of. It starts, registers on its listener
  with consumer delivery, follows exactly one proposal's issue topic, heartbeats every 90 s while
  it lives, lives `-unit-life` (default `5m`), publishes one exit message on a team topic of the
  run's own (`notifications.team.loadtest-<nonce>.unit-exit`, which the stream carries, so the
  listener stores it and the driver is delivered it), unsubscribes its topics and stops
  heartbeating. There is no deregistration route: the listener's registry drops a session 300 s
  after its last write, so a session stops by going quiet. One proposal holds at most **30 unit
  sessions at once**; a draw past that goes to the next proposal by share, and the spill is
  counted.
- One **driver session** follows `-driver-topics` issue topics (default 614) and the units' exit
  topic for the whole step, as the loop's own driver does. With `-loop-listeners <urls>` the unit
  sessions round-robin over all but the last endpoint and the driver takes the last.
- A loop session of either class subscribes nothing over core NATS, as a flat session does not:
  it takes every message from the relay of its own consumer, on
  `notifications.envoy.deliver.<session>` alone, and answers each frame `received`, then `done`.
  Its receipts carry its own session id, which is what counts them by class.

What each class was owed and what it got is counted under the rule the session's own subscribe and
unsubscribe acknowledgements give, which the run records for every session it starts:

| Count | What it is |
| --- | --- |
| `expected` | (write, session) pairs the session was owed a receipt of: the listener acknowledged its subscribe before the write committed, and acknowledged its unsubscribe more than `-receipt-deadline` (default `1s`) after it. |
| `received` | Those a receipt arrived for. It counts a receipt of a boundary write too, so it is no subtraction of `expected`. |
| `lost` | Those expected that no receipt arrived for. |
| `duplicate` | The second and later receipts of one event id by one session. Each gives no delivery latency, since the first already gave one. |
| `boundary` | Pairs whose write committed inside an edge of the session's life. |

**A lost pair is named, not only counted.** A step whose accounting finds any `lost` pair writes
`lost-pairs.json` beside its `summary.json`, one record per pair (The step directory, below): the
count alone cannot say where a notification stopped, and the writes it is read from
(`public.loadtest_event_commits`) are dropped by the next step's reset.

**A boundary write fails nothing.** An edge is the subscribe still in flight, where the registry
may have held the interest or not when the event fanned out, or the last `-receipt-deadline`
before the unsubscribe was acknowledged, where the session's topics went away while the event was
still on its way. Neither delivery nor loss means anything there, and unit sessions start and stop
every `-unit-life`, so without this column a correct deployment would read as losing
notifications on timing alone. A write whose commit time Postgres did not keep
(`track_commit_timestamp` off), and every write of a session whose subscribe the listener never
acknowledged, is placed nowhere: the rule is a comparison of times, and there is no time to
compare.

### Event kinds

The event generator sends five kinds of write, each on its real route. Each write carries a
marker, `lgm<nonce><counter>x`: the run's nonce, 9 random decimal digits drawn when `loadgen run`
starts, then the write's counter in the run (1, 2, ...). `summary.json` (`config.marker_nonce`),
`meta.json` (`marker_nonce`) and the first line of `run.log` record the nonce. The run counts only
the commit rows and live frames whose marker carries its own nonce, so a run on a database that
earlier runs wrote to without a reset (`stack.sh loadgen run` resets nothing) still counts only its
own writes.

| Kind | Request | Primary event type | Marker field in the event |
| --- | --- | --- | --- |
| `comment` | `POST /api/v1/issues/{key}/comments` with `body` | `comment.created` | `payload.body` |
| `anchored` | The same, with `anchor: {artifact: "spec", quote}` on a seeded requirement cell | `comment.created` | `payload.body` |
| `reply` | The same, with `reply_to` a seeded root comment: an anchored root with probability 0.77, else a plain root | `comment.created` | `payload.body` |
| `edit` | `POST /api/v1/artifacts/{id}/edits`: one `replace` of `Revision token rN` with `rN+1`, with a `summary` | `artifact.version` | `payload.version.summary` |
| `upload` | `GET /api/v1/artifacts/{id}/text`, then `POST /api/v1/issues/{key}/artifacts` with `name: "spec.md"`, the same text with the token line changed, and a `summary` | `artifact.version` | `payload.version.summary` |

- The primary event types and marker fields were measured from the saved `envelope-*.json` files
  of a live step. The envelope's `payload` field holds the whole Dispatch event as a JSON string.
  The marker field is a path in that event.
- The 0.77 is from production: 1,217 of 1,576 replies were in anchored threads
  (the 2026-10-26 production write counts, §2 of the replay report of those writes).
- A write can add other events with its marker, for example an anchored comment's document
  snapshot or a reply's `comment.reopened`. `summary.json` counts them (`events.other_events`,
  `events.other_receipts`). The harness does not time them.
- Each write goes to one of the five issues of a random session. With probability `--human`, a
  person makes it: the request carries `X-Dispatch-User: person-<n>`, and route copies go to the
  agent topics. Otherwise the session makes it, with the stack's bearer token and
  `actor: {kind: "session", id}`.
- Edits and uploads to one issue run one at a time. The generator tracks each spec's revision
  token. When it does not see the response of an edit or upload, it reads the token from the
  document again (`GET /api/v1/artifacts/{id}/text`).

#### The spec loop's write kinds

A step with `-loop-seed` sends three more kinds, which read the loop's own seed and no other
(The spec loop's seed, above). They follow the five in the mix's fixed order, so a mix of the five
picks exactly as it always has.

| Kind | Request | Primary event type | What it sends |
| --- | --- | --- | --- |
| `verdict` | `POST /api/v1/artifacts/{id}/edits` on one of the proposal's review pages | `artifact.version` | One `replace` of the page's paragraph with one of the same size, drawn afresh, as the loop's verdict rewrites the review text it reads. The page, and so the op's find and its with, average 9,954 bytes. Two verdicts never draw one page at once; a verdict whose op did not apply re-reads the page and is counted (`loop.page_resyncs`). |
| `requirement` | `POST /api/v1/issues/{key}/comments` with an `anchor` | `comment.created` | A new requirement thread on the proposal's last part document, anchored on one of its spare quote rows (The spec loop's seed, above). A body averages 1,205 bytes, the loop's measured per-line mean. |
| `status` | The same with `reply_to`, then the thread's resolve | `comment.created` | A status change: a reply in an open thread and then its resolve, two requests; or, for 1.2% of them, a reply alone in a resolved thread, which reopens it (`loop.reopens`). A note averages 124 bytes. |

A status change's reply in a resolved thread appends `comment.reopened` in the same transaction
before its `comment.created`; that event is counted, not timed, as the other secondary events are.

### Event mix

`--event-mix` is a preset name or `kind=weight,...`. The weights are relative. A kind with weight 0,
or no weight, is not sent. `loadgen run` refuses, before any connection, an unknown kind, a weight
that is not a number, a negative weight, a kind given twice and a mix whose weights are all 0. It
also refuses a mix with `reply` or `anchored` when `seed.json` has no root comment ids or no
quotes, and one with `verdict`, `requirement` or `status` when the seed it was given holds no
review page, no spare quote row or no resolved thread for it: the loop's three kinds need the
loop's own seed (`-loop-seed`), and the refusal names the kind and what the seed lacks.

| Preset | Weights | Source |
| --- | --- | --- |
| `production-2026-10-26` (default) | `comment=3,anchored=33,reply=35,edit=22,upload=7` | The 2026-10-26 production write counts for 22:55-23:34Z: 153 plain roots, 1,495 anchored roots, 1,576 replies, 1,329 document versions (§2 of the replay report of those writes). The 3 to 1 split of the versions into edits and uploads is INFERENCE from the production profile's write counts: `editArtifact` 6, `uploadArtifact` 2 (§3 of the production CPU profile of 2026-10-27). |
| `report-2026-10-27` | `comment=50,anchored=30,edit=20` | The root report's mix, so that its 1x row can be compared. |
| `spec-loop-2026-11-03` | `verdict=106,requirement=48,status=50` | The Verified Linux spec loop's own writes over a driver day, as the issue's plan counts them: 106 verdicts and 48 requirement lines for every 50 status changes. It is the mix of a step driven against the loop's own seed, which is the only seed these three kinds read. |

### Two populations in one step

A step measures whether Dispatch carries the Verified Linux spec loop **on top of production's
own traffic**, so one `loadgen run` drives two populations at once: production's own, drawn from
`seed.json`, and the loop's, drawn from the loop seed. Give it both seeds:

```bash
packages/envoy/loadtest/stack.sh loadgen run -name step-6x -out "$LOADTEST_ROOT/runs/step-6x" \
  -seed "$LOADTEST_ROOT/seed.json" -loop-seed "$LOADTEST_ROOT/loopseed.seed.json" \
  -events 25 -requests 291 -baseline-events 4 -baseline-requests 60 -sessions 400 \
  -event-mix production-2026-10-26 -loop-event-mix spec-loop-2026-11-03 \
  -route-mix packages/envoy/loadtest/routes-spec-loop-2026-11-03.txt
```

| Flag | What it is |
| --- | --- |
| `-events`, `-requests` | The step's **totals**, both populations together. |
| `-baseline-events`, `-baseline-requests` | The portion of each total production's own population sends, from `seed.json`. The loop sends the remainder. Both are required with `-seed` and `-loop-seed` together, and refused without them. |
| `-event-mix` | The baseline population's write mix (default `production-2026-10-26`). A step whose only population is the loop's names that population's mix with this flag, as a loop step always has. |
| `-loop-event-mix` | The loop population's write mix (default `spec-loop-2026-11-03`). It applies only with `-loop-seed`. |
| `-route-mix` | The loop population's read mix. The baseline population reads the production routes loadgen holds embedded (`routes-2026-10-26-1719Z.txt`), which no flag names. |

Each population is read and refused on its own, before the first connection: `-event-mix`
against `seed.json` and `-loop-event-mix` against the loop seed, each refusal naming the kind and
what that seed lacks, and each population's read mix against its own seed. A kind one seed cannot
serve is never drawn from the other. A baseline portion above its total is refused by name
(`-baseline-events 40 is more than -events 4`).

Both populations share the step's sessions, its window, its marker counter and its in-flight cap.
Each session follows the issues it watches in **each** population, so it takes the writes of
both. The baseline draws its writes and reads on PRNG streams 1 and 2 and the loop on 4 and 5
(the loop sessions' starts are stream 3), so a step given one seed draws on 1 and 2 whichever
seed it is: one `-rng-seed` gives it the very schedule it always has.

`summary.json` counts the two together in `events` and `requests`, which is what the pass rule
reads (`loadgen curves`), and each apart in `populations`: per population its `name` (`baseline`
or `loop`), its `seed`, its `event_mix` and `route_mix`, its own `events_per_s` and
`requests_per_s` targets, and its own `events` and `requests` objects. The two add up to the
step's own. `TABLES.md` renders them as *Each population of a two-population step*, one row per
population. A step given one seed carries no `populations` key and behaves exactly as it did
before.

### The documents a step writes versions to (`plan-docs`)

Two of the five kinds write a document version: `edit` and `upload`. Which documents they hit is
decided before the run, by the event generator alone, so `loadgen plan-docs` prints it without a
stack and without a network:

```bash
packages/envoy/loadtest/stack.sh loadgen plan-docs -seed "$LOADTEST_ROOT/seed.json" -events 40 -sessions 1000 \
  -warmup 30s -duration 10m -rng-seed 1 -top 20 [-event-mix <mix>] [-json]
```

With the same inputs, it walks the event arrivals `loadgen run` sends. It draws each arrival,
then uses `planEvent` to draw the session, the issue and the kind. It counts the in-window `edit`
and `upload` writes on each issue's spec document (`seed.json` `artifact_id`). It prints the `-top` K
documents, most versions first, ties by artifact id: one artifact id per line, or with `-json` an
array of `{"artifact", "edits", "uploads", "versions"}`, `versions` being `edits + uploads`.

The plan is a pure function of `seed.json`, `-sessions`, `-events`, `-warmup`, `-duration`,
`-schedule`, `-event-mix` and `-rng-seed`. With `-schedule`, pass the same schedule as the step.
The window is its total duration, so omit `-duration` or give that total. The plan does not depend
on `-requests`, `-route-mix`, `-human`, `-grace`, `-live` or the clock, which draw from other
streams or none. With a step's flags, `plan-docs` counts the writes that the step plans, even
if the run later loses a write to an error. `cluster.sh step --typing` chooses its typed
documents with it (Browser typing, below).

### Route mix

The request generator sends GET requests at `--requests` per second, picked from a route-mix file.
One route per line. Blank lines and lines that start with `#` are skipped.

```text
<weight> <caller> <identity: person|agent> GET <path template>
22 browser person GET /api/v1/issues/{key}
```

- The weights are relative and must be more than 0.
- `person` sends `X-Dispatch-User: person-<0..6>`. `agent` sends the stack's bearer token.
- A route's name in `summary.json` and `TABLES.md` is `<caller> GET <path template>`.
- Placeholders:
  - `{key}`: the key of a random issue among the issues in use.
  - `{project}`: a random seeded project key.
  - `{artifact_id}`: the spec artifact id of that issue. Under a loop seed it is one of the
    proposal's part documents instead, drawn exactly as `{part_artifact_id}` is, so a route that
    uses it lands only on a proposal that holds a part document.
  - `{key_ref}`: `dispatch://<key>`, URL-escaped for a query string.
  - Six more resolve against the proposal the request landed on, and only the loop's own seed
    fills them (The spec loop's route mix, below): `{part_artifact_id}` and `{part_slug}`, the
    artifact id and the slug of one of the proposal's part documents;
    `{review_page_artifact_id}` and `{review_index_artifact_id}`, one of its review pages and its
    review index; `{search_term}`, a proposal name, which is the target of a requirement query;
    and `{status_term}`, one of the six words a thread's status ends under (`live`, `met`,
    `rejected`, `parked`, `withdrawn`, `other`).

`loadgen run` refuses the file, with its line number, before any request when a line has:

- a field count other than 5,
- a weight that is not a positive number,
- an identity other than `person` or `agent`,
- a method other than `GET` (writes belong to the event generator),
- a path template that does not start with `/`, or has a `{` or `}` without its pair,
- an unknown placeholder,
- the same route as an earlier line.

It also refuses a file with no routes.

The default file, `routes-2026-10-26-1719Z.txt`, is built into the binary. It has 18 routes. Its
source is the request-source capture of 2026-10-26 17:19Z: 60 s of Dispatch's requests,
attributed to their callers. The capture gives the caller
groups: 39% one dashboard tab, 34% `dispatch read` calls, 17% Legion pods, 10% unattributed. The
split inside each group is INFERENCE from the capture's prose. These are the 18 routes of the root
report.

A request that the generator cannot start because 25,000 requests are in flight is dropped and
counted. 25,000 is more than 600 req/s × the 30 s client timeout.

#### The spec loop's route mix

`routes-spec-loop-2026-11-03.txt` is the Verified Linux spec loop's own mix, the reads its driver
makes over a driver day (decision D1 of [INFRA-988](dispatch://INFRA-988)'s plan). Every row's
caller is `loop`, as the default file names its callers `browser`, `cli`, `pod` and `other`, and
every row is an `agent`. Each row's weight is that read's share of the loop's reads; the seven add
up to 99, because the loop's remaining 1% is reads of no one shape.

| Weight | Route | What the driver is doing |
| --- | --- | --- |
| 13.7 | `GET /api/v1/issues/{key}/comments` | A requirement query by its owner |
| 13.7 | `GET /api/v1/search?q={search_term}&project={project}` | A requirement query by its target |
| 13.6 | `GET /api/v1/search?q={status_term}&project={project}` | A requirement query by its status |
| 24 | `GET /api/v1/artifacts/{review_page_artifact_id}/text` | A review page |
| 10 | `GET /api/v1/artifacts/{review_index_artifact_id}/text` | The index that lists a proposal's pages |
| 21 | `GET /api/v1/issues/{key}/comments?artifact={part_artifact_id}` | The requirement file of one part document |
| 3 | `GET /api/v1/issues/{key}/artifacts/{part_slug}/text` | The part document itself, by its file name |

Which proposal a request lands on is drawn in proportion to that proposal's requirement ids, as
each write's is. A route that uses one of the six placeholders is refused, naming the placeholder
and its route, when the step has no `-loop-seed`, and again when no proposal of the loop seed
holds the record that placeholder needs: a read of an empty id is no read. `{artifact_id}`, which
a plain `seed.json` run fills from its issue, is held to the same rule under a loop seed: it
needs a part document.

#### The sensitivity mix

`routes-spec-loop-sensitivity-2026-11-07.txt` is that same mix with its two meaning-search reads
served by the cheapest existing route that returns the same threads.
It measures one thing, for [INFRA-988](dispatch://INFRA-988)'s report, and is no part of the spec
loop's own load: what the loop costs when the requirement queries by target and by status are
served by a route that exists.
Those two queries have no route of their own in Dispatch, so the loop's own mix stands them in
with `GET /api/v1/search`, and one meaning search was measured on a 500,000-comment deployment at
about 230 ms of database CPU and 0.75 GB of shared-buffer touches, two HNSW walks over a 10 GB
index, which at 98.5 requests/s offers 6 to 7.5 of an 8-vCPU instance from those two rows alone.

The stand-in is the proposal's own comment listing, which the driver already reads.
The 13.7 of the by-target query and the 13.6 of the by-status query are added to that listing's
21, giving one row of 48.3: `routes.go` refuses two rows with one caller and one path, so the two
queries are folded into the row rather than carried beside it, and a reader of a step's route
table sees one 48.3 row where the mix means three reads.
Every other row and the total of 99 are the spec loop's.

Its limit, which any report of a run on it states: the listing answers a different question.
It returns the thread of a proposal the caller already names, where the loop's two queries ask
which threads match a target or a status.
No existing route answers those, which is what a run on this mix is for.

### Editors

`--editors N` adds browser editors: N Yjs peers that type into the seeded specs over Dispatch's
document websocket, as the dashboard's editor does
(`packages/proof-editor/src/transport.ts`, `createDocumentConnection`).

- Editor i edits spec i mod D of the first D seeded specs in key order (`--editor-docs`), as the
  person `person-<i>`: the request carries `X-Dispatch-User: person-<i>`, the stack's header
  identity, which the document websocket takes as a person (`docs.Service.requestActor`).
- It connects to `/ws/doc/{artifact_id}?schema_version=<pmdoc.SchemaVersion()>`, on Hocuspocus
  framing (each frame starts with the document's name). As `@hocuspocus/provider` does, it sends
  the token frame (the dashboard's token is its schema version), then sync step 1. It answers the
  room's sync step 1 and applies every update the room relays. It is synced once the room's sync
  step 2 has arrived.
- The editors connect when the step starts, at the start of the warm-up. An editor whose
  connection ends or fails connects again 1 s later, with a new copy of the document.
- Each editor sends updates at `--editor-rate` per second, open-loop Poisson from the RNG seed
  (stream 3 + i, which also picks each update's word), from the step's start to the window's end.
  Where an update lands in the document comes from another stream, so a skipped update does not
  move the schedule. An update scheduled while its editor is not connected and synced is not sent;
  `not_sent` counts it by reason.
- An update is one keystroke's transaction on the editor's copy: it inserts a space and a word of
  the seed's vocabulary, with no marks, into the text of a top-level paragraph, at a position
  inside the text (never at its start or end). It never edits the document's first paragraph,
  which in a seeded spec is the `Revision token rN` line that the event generator's edits replace,
  nor a paragraph with more than one text run. The edit stays in the Proof schema
  (`TestEditParagraphStaysInsideTheProofSchema`).
- Every 50th update of an editor inserts, in place of the word, a space and a marker
  `lge<n>x`, with n in 12 digits: 16 bytes, unique in the step, inserted as one string, so the
  update's bytes hold it whole.
- The room answers every sync step 2 and update an editor sends with one SyncStatus frame, in
  order: 1 when it applied the update, 0 when it did not (a read-only connection, or an update it
  refused). `acknowledged` and `refused` count these answers for the updates scheduled in the
  window.

The two latencies:

- **Relay**: from just before an editor writes an update to its socket, to when another editor of
  the same document reads the frame after which its copy holds the update (its state vector holds
  the sender's clock after the update). Each other editor of the document that was connected and
  synced when the update was sent counts one receipt. Both times are `loadgen`'s clock. The value
  includes `loadgen`'s own scheduling of its readers. A document with one editor has no relay
  latency; `TABLES.md` names those documents. That happens when N < 2D.
- **Durable**: from the same send time to when a probe finds the marker's row in `doc_updates`.
  The probe has its own direct Postgres connection (`application_name` `loadgen-durable-probe`),
  not through the proxy. Every 10 ms it sends, in one pipelined batch, for each marker not yet
  found, `select version from doc_updates where artifact_id = $1 and version > $2 and
  position($3 in update) > 0`, so it reads the documents with a marker pending only. `$2` is the
  highest version the probe had seen on the document before the marker was sent: its read of each
  document's head before the first editor connects, then the versions of the markers it found. The
  found time is when the batch's answer arrives, so the value is up to 10 ms plus the batch's
  time late (±10 ms). A marker not found 60 s after its send is given up: `markers` minus
  `markers_found`.

Both latencies count only the updates whose schedule is in the window, as the other workloads do.

### Open documents

`loadgen open-docs`, the open-documents drive, serves R2 of dispatch://INFRA-7432. It keeps a
whole-number multiple of production's peak of concurrently open documents open on the Dispatch at
`-url`. That peak is 35 documents, at 2026-11-30T23:13:45Z, with 49 sockets open to them. Each
document the drive holds has the size of its row of the reading and its row's count of sockets, so
multiple 10 is 350 documents and 490 sockets. Every socket types 1 update a minute, open-loop
Poisson. The drive chose that rate, and its report says so (`rate_chosen_by_drive`): production's
rate of edits is not read, since a browser's edit goes over its socket and writes no access line.
A room stays resident while one socket is in it, so the sockets alone keep each room resident; the
typing puts Dispatch's write path to work under that memory.

Four commands make up the drive and its measure:

- `loadgen open-docs` holds the documents open and writes `open-docs.json`.
- `loadgen open-docs-series` turns one run of the drive into `series.json`: each 15 s, each
  Dispatch process's working set and limit, and the documents open.
- `loadgen open-docs-day` turns a production day into the same form, with `peak.json` and, with
  `-dispatch-url`, the reading file.
- `loadgen open-docs-judge` judges one `series.json` and exits 1 naming each miss.

#### The reading file

`open-docs-2026-11-30.json` is production's peak and its mix, the reading of R1. `open-docs-day`
wrote it from the day 2026-11-30T04:00:00Z to 2026-12-01T04:00:00Z:

```bash
"$LOADTEST_ROOT/bin/loadgen" open-docs-day -project <project> -from 2026-11-30T04:00:00Z -to 2026-12-01T04:00:00Z \
  -dispatch-url <Dispatch's URL> -token-file <file> -mix-out open-docs-2026-11-30.json \
  -reading-link dispatch://INFRA-7432/artifact/open-documents-2026-11-30-md -out <dir>
```

Its source is Dispatch's access log in Cloud Logging: the project's `_Default` bucket, which keeps
a line 30 days, or, for a day older than that, the deployment's 90-day request-log view, which
`-view` names whole (`projects/<p>/locations/global/buckets/<b>/views/<v>`). Each document's size
comes from Dispatch's API.

| Field | What it holds |
| --- | --- |
| `day` | `from` and `to`, the day read. |
| `rule` | The rule a document is open by (below), as text. |
| `source` | `log`, the log read; `query`, the Cloud Logging filter, which reads closes up to `-close-margin` past the day's end; `view_after_30_days`, the `-view` a day older than 30 days needs; and `sizes`, where each document's size comes from: `GET /api/v1/artifacts/{id}`, the size of the newest version created at or before the peak (`model.VersionSize`). |
| `readings_s` | The interval of the readings, 15 s. |
| `peak` | `documents`, `at` and `sockets`: the highest reading of the day (the first on a tie), its instant, and the sockets open at it. |
| `rows` | One row for each document open at the peak, largest first: `bytes`, its size, and `sockets`, the sockets open to it. The rows hold no document id. |
| `bands` | The size bands (`by` `size`: under 4 KiB, 4 to 16 KiB, 16 to 64 KiB, 64 to 256 KiB, 256 KiB or more, each holding its `min` and not its `max`) and the socket bands (`by` `sockets`: 1, 2, 3, 4 to 6, 7 or more, each holding both ends), each with `label`, `min`, `max` (`null` for the open band), `documents`, `share` (a percentage rounded to 0.1 by the largest remainder, so the shares of one kind add to 100.0) and, for a size band, `sockets`. |
| `reading` | The link of the reading document. |

`open-docs` refuses a reading file with no rows, a row of negative bytes or of fewer than 1 socket,
and a `peak` whose documents or sockets are not the rows' count and their sockets' sum.

#### Open, as the commands count it

A document is open while at least one `/ws/doc/{room}` socket with status 101 to it is open, and it
counts once however many sockets and processes hold it. Dispatch writes a socket's access line
once, when the socket closes, so a socket is open from `time − elapsed_ms` to `time` of its line
(`time − elapsed_ms` ≤ t < `time`). A refused upgrade (401, 503) is no socket. The commands read the
count each 15 s: a day's from its `-from`, a run's from the drive's first dial. An entry that is a
copy of another is dropped: in Cloud Logging, one with the same timestamp, pod and text (the
`_Default` bucket held 83 such copies of the day's lines); in an extract file, the same line; in an
`-access-log` file, the same line of the same process.

#### `loadgen open-docs`

```text
"$LOADTEST_ROOT/bin/loadgen" open-docs -url <Dispatch's URL> -multiple <M> (-project <KEY> | -docs <file>) \
  -token-file <file> [-warmup 5m] [-duration 1h] [-updates-per-minute 1] -out <dir>
```

Copy c of row r of the reading is document c × R + r, where R is the reading's count of rows (35).
With `-docs seed`, the default, the drive creates each document as an issue of `-project`, 8 at a
time, as `loadgen seed` creates an issue as an agent: its spec is a `# ` heading and paragraphs of
the seed's vocabulary, of the row's size and with no table, so every byte is text a browser can
type into, and the 0-byte row's issue has no spec. It then reads each document's stored size and
refuses, naming each row whose document is outside max(64 bytes, 2%) of the row, before any socket
opens. `-docs <file>` takes the documents from a file of artifact ids, one a line, in place of the
seed. It reads the stored size of each id of the file once, and gives each document an id within
the same tolerance, each id used once. The rows' tolerances overlap, so it matches them as
intervals and sizes: the documents in order of their tolerance's upper end, lowest first, each
taking the smallest size not taken yet at or above its lower end, which gives every document an id
whenever the file holds enough. It refuses, naming each row that is short of documents, before
any socket opens.

Then it opens every socket, at most `-dial-concurrency` dials at a time. Socket k of document d is
an editor of `editors.go` (Editors, above) that logs in as `<person-prefix>-<d>-<k>` by the
`X-Dispatch-User` header alone, so the Dispatch at `-url` must take a person from that header, as
the local stack's and the cluster copy's do. A socket whose dial fails, or that the server closes,
dials again 1 s later; each connection is one record of the report. Each socket types from the
first dial to the end, on its own stream of `-rng-seed`: one word an update, after the first
character of any paragraph of its copy that holds one text run, the first paragraph included. A
copy with no such paragraph, as the 0-byte row's and a heading alone are, gets a new paragraph at
the end of the document that holds the word alone, as a browser's keystroke on an empty line
makes one. So every socket types, whatever its document holds. An update due while its socket is
not connected and synced is not sent, and counts by its reason.

The drive prints `open-docs: holding <n> documents, <k> sockets` on its standard output once every
socket is synced. If that has not happened by the warm-up's end, it prints there
`open-docs: holding <d> of <n> documents, <s> of <k> sockets at the warm-up's end`. It holds for
`-warmup`, `-duration` and one second more from the first dial, so the measured window's last
reading, at `started` + `-warmup` + `-duration`, falls while every socket is still open: Dispatch's
clock, which stamps the access lines the documents are counted from, runs some milliseconds apart
from the drive's. Then it closes each socket from its side with a close frame (normal closure),
waits at most 5 s for the room's close, and writes `open-docs.json`. A
SIGINT or SIGTERM ends the hold early the same way, and the report is written all the same. A
refusal of the seed or of the pick writes the report with the documents the drive has, and exits 1.

| Flag | Default | What it sets |
| --- | --- | --- |
| `-dial-concurrency` | `16` | Socket dials in flight at most, 1 or more. |
| `-docs` | `seed` | `seed` creates each document as an issue of `-project`; any other value is a file of artifact ids, one a line, from which the drive picks each document by its stored size. |
| `-duration` | `1h0m0s` | The measured time, after the warm-up. More than 0. |
| `-mix` | (none) | The reading file whose rows the drive holds open (`open-docs-day -mix-out`). Without it, the committed `open-docs-2026-11-30.json`, which the binary carries, so the drive runs from any directory; the report's `mix_file` then reads `open-docs-2026-11-30.json (embedded)`. |
| `-multiple` | (required) | Copies of each row of the reading to hold open, a whole number from 1 to 100. |
| `-out` | (required) | The directory `open-docs.json` is written in. |
| `-person-prefix` | `opendocs` | The start of each socket's login: socket k of document d logs in as `<prefix>-<d>-<k>` (`X-Dispatch-User`). |
| `-project` | (none) | The project the drive creates its issues in. Required with `-docs seed`. |
| `-rng-seed` | `1` | The seed of the specs' text and of every socket's typing schedule. |
| `-token-file` | (required) | A file holding Dispatch's agent bearer, for the issue creates and the size reads. It is never printed. |
| `-updates-per-minute` | `1` | Each socket's typing rate, open-loop Poisson; `0` types nothing. |
| `-url` | (required) | Dispatch's base URL, `http://host:port` or `https://...`; the sockets dial its `ws://` or `wss://` form. |
| `-warmup` | `5m0s` | The hold before the measured time, from the first dial. 0 or more. |

#### `loadgen open-docs-series`

```text
"$LOADTEST_ROOT/bin/loadgen" open-docs-series -cgroup <cgroup.jsonl> -drive <dir>/open-docs.json \
  (-project <p> -namespace <ns> -run <id> | -lines <file> | -access-log <process>=<file> ...) -out <dir>
```

It makes a reading each 15 s from the drive's `started` to its `ended`. At each reading t it gives
each Dispatch process whose life the reading's interval (t − 15 s, t] overlaps (The files, below),
one a pod of the role `-role` in `cgroup.jsonl` or in a container snapshot, the highest working set
(`memory_current` less `inactive_file`) of its good samples in that interval, with that sample's
`memory_max` as the limit, and the documents open at t: every document (`all`), and the drive's own
(`drive`), from the lines whose caller is the report's `person_prefix` or starts with
`person_prefix-`: with the prefix `person-1`, the caller `person-10` is not the drive's. The
measured window is the drive's `started` + `warmup_s` for `duration_s`, or `-from` to `-to`; the
readings run from `started` to `ended` either way.

It takes exactly one source of access lines: Cloud Logging (`-project`, `-namespace` and `-run`
together: the container `envoy-dispatch` of the pods labelled `dispatch-loadtest/run=<run>`, from
the drive's `seeding_started` to `-log-settle` after its `ended`, which it waits for), an extract
file (`-lines`), or Dispatch's own stderr text, one file a process (`-access-log`). It refuses
(exit 1) a source with a socket line that has no caller, naming the source and how many of its
lines have none: only the caller tells the drive's sockets from another load's. Its Google calls
use the default credentials of the machine it runs on.

The completeness gate: each socket record of `open-docs.json` needs its access line, a 101 line of
its room and caller whose close is within 30 s of the record's `closed`, each line serving one
record at most. A record that never closed has none. `series.json`'s `drive.lines_missing` counts
the records without a line, and the command prints `lines missing: <n> of the drive's <k> sockets`
when it is not 0.

A process's end (`ended`) comes first from the container snapshots, when `-snapshot-before` and
`-snapshot-after` name them (`cluster.sh`'s `containers-before.tsv` and `containers-after.tsv`): a
`restartCount` that rose is `oom_killed` when the second snapshot's `lastState.terminated.reason`
is `OOMKilled`, and `restart` otherwise, and a pod in the first snapshot and not in the second is
`gone`. Then a process whose good samples stop more than 30 s before the drive's `ended` is `gone`,
and any other is `running`.

| Flag | Default | What it sets |
| --- | --- | --- |
| `-access-log` | (none) | `<process>=<file>`: the access lines of `<process>` from Dispatch's own stderr text in `<file>`, as `kubectl logs` and `docker logs` print it, gzip or plain. Once for each process. |
| `-api` | (none) | A Google API base URL in place of Cloud Logging's, for a test server. It sends no token. |
| `-cgroup` | (required) | The run's `cgroup.jsonl`, the sampler's 5 s samples of each container. |
| `-drive` | (required) | The drive's report, `open-docs.json`. |
| `-from` | the drive's `started` + `warmup_s` | The measured window's start, RFC 3339, with `-to`. |
| `-lines` | (none) | The access lines from this extract file (`open-docs-day -lines-out`), gzip or plain. |
| `-log-settle` | `2m0s` | How long after the drive's `ended` Cloud Logging is read at the soonest, so that the lines of the drive's last sockets, which Dispatch writes as they close, have arrived. |
| `-namespace` | (none) | The copy's Kubernetes namespace, for Cloud Logging. |
| `-out` | (required) | The directory `series.json` is written in. |
| `-project` | (none) | The GCP project whose Cloud Logging holds the run's access lines, with `-namespace` and `-run`. |
| `-role` | `dispatch` | The role of `cgroup.jsonl` whose containers are Dispatch's processes, one a pod. |
| `-run` | (none) | The run id of the copy's pods (the label `dispatch-loadtest/run`), for Cloud Logging. |
| `-snapshot-after` | (none) | `cluster.sh`'s container snapshot at the run's end, with `-snapshot-before`. |
| `-snapshot-before` | (none) | `cluster.sh`'s container snapshot at the run's start, with `-snapshot-after`. |
| `-to` | the window's start + the drive's `duration_s` | The measured window's end, RFC 3339, with `-from`. |

#### `loadgen open-docs-day`

```text
"$LOADTEST_ROOT/bin/loadgen" open-docs-day -project <p> -from <t> -to <t> [-view <whole view name>] [-lines-out <file>] \
  [-memory-out <file>] [-dispatch-url <url> -token-file <file> -mix-out <file> -reading-link <link>] -out <dir>
```

It reads one production day: the document sockets' access lines from Cloud Logging (the container
`-container` in the namespace `-namespace`, from `-from` to `-close-margin` past `-to`, since a
socket open in the day writes its line when it closes) or from an extract (`-lines`), and each
pod's memory from Cloud Monitoring (`kubernetes.io/container/memory/used_bytes` with
`memory_type=non-evictable` as the working set, `kubernetes.io/container/memory/limit_bytes` as the
limit, and `kubernetes.io/container/restart_count`, from `-from` to `-to`) or from an extract
(`-memory`). It keeps the sockets whose close is in [`-from`, `-to` + `-close-margin`) and that
opened before `-to`, and writes `series.json` and `peak.json`. With `-dispatch-url` it reads the
size of each document open at the peak, as of the peak, and writes the reading file to `-mix-out`.
It prints one line,
`peak: <n> documents at <t> (<k> sockets; by_process <n> at <t>; instant_max <n> at <t>; quietest_hour <t> peak <n>)`,
then the files it wrote. Its Google calls use the default credentials of the machine it runs on.

| Flag | Default | What it sets |
| --- | --- | --- |
| `-api` | (none) | A Google API base URL in place of Cloud Logging's and Cloud Monitoring's, for a test server. It sends no token. |
| `-close-margin` | `36h0m0s` | How far past `-to` socket closes are read. 0 or more. |
| `-container` | `envoy-dispatch` | The Kubernetes container name, for Cloud Logging and Cloud Monitoring. |
| `-dispatch-url` | (none) | Dispatch's base URL, for the size of each document open at the peak. Requires `-mix-out`. |
| `-from` | (required) | The day's start, RFC 3339. |
| `-lines` | (none) | Read the socket lines from this extract file (gzip or plain) instead of Cloud Logging. |
| `-lines-out` | (none) | Write every socket-route line read to this extract file. |
| `-memory` | (none) | Read the pods' memory from this extract file instead of Cloud Monitoring. Only the points of the window count, as from Cloud Monitoring: a pod with no working-set point from one reading interval before `-from` to `-to` is no process of the window, and a rise of its restart count outside that span is no restart of it. |
| `-memory-out` | (none) | Write the memory extract read to this file. |
| `-mix-out` | (none) | The reading file's path. Requires `-dispatch-url`. |
| `-namespace` | `dispatch` | The Kubernetes namespace, for Cloud Logging and Cloud Monitoring. |
| `-out` | (required) | The directory `series.json` and `peak.json` are written in. |
| `-project` | (none) | The GCP project id. Required to read Cloud Logging without `-view`, and to read Cloud Monitoring (without `-memory`). |
| `-reading-link` | (none) | The reading document's link, which the reading file records as `reading`. |
| `-to` | (required) | The day's end, RFC 3339, after `-from` by a whole number of 15 s cadences: the day's readings run each 15 s from `-from` to one cadence before `-to`, and any other span is refused. |
| `-token-file` | (none) | A file holding Dispatch's bearer, for the size reads. It is never printed. |
| `-view` | (none) | A whole Cloud Logging view name, `projects/<p>/locations/global/buckets/<b>/views/<v>`, read in place of the project. |

#### `loadgen open-docs-judge`

```text
"$LOADTEST_ROOT/bin/loadgen" open-docs-judge -series <dir>/series.json [-target N] [-measured-from t -measured-to t] \
  [-count drive|all] [-out <dir>]
```

| Flag | Default | What it sets |
| --- | --- | --- |
| `-count` | `drive` when the series has a drive, else `all` | The documents count judged: `drive` (the drive's own) or `all` (every document). A day has no drive count, so `-count drive` refuses a day. |
| `-measured-from` | the series' `measured.from` | The measured window's start, RFC 3339, with `-measured-to`. |
| `-measured-to` | the series' `measured.to` | The measured window's end, RFC 3339, with `-measured-from`. |
| `-out` | (none) | The directory `judge.txt` and `open-docs-judge.json` are written in. Without it the judge writes no file. |
| `-series` | (required) | The `series.json` to judge, of `open-docs-series` (a run) or `open-docs-day` (a day). |
| `-target` | the series' `target` | The target of documents, 1 or more. |

#### The files

`open-docs.json` is the drive's report. Its times are RFC 3339 in UTC with microseconds; a time the
drive never reached is `null`.

| Field | What it holds |
| --- | --- |
| `url`, `multiple`, `mix_file`, `mix_sha256` | `-url`, `-multiple`, `-mix` (`open-docs-2026-11-30.json (embedded)` without it) and the reading file's sha256. |
| `rate_per_minute`, `rate_chosen_by_drive` | `-updates-per-minute`, and `true`: the drive chose the rate. |
| `warmup_s`, `duration_s` | `-warmup` and `-duration`, in seconds. |
| `person_prefix` | `-person-prefix`. |
| `seeding_started`, `seeded_at` | The start and the end of the seed, or of the pick of `-docs`' documents. |
| `started`, `holding_at`, `ended` | The first dial, the first time every socket was synced, and the time every socket had closed. |
| `documents` | Each document held: `id` (its artifact id), `row`, `target_bytes` (its row's size), `stored_bytes` (`null` when its size was never read) and `sockets`. |
| `sockets` | One record for each connection a socket made: `doc` (the artifact id, the room of its access line), `caller`, `process` (the Dispatch process the upgrade answer's `X-Dispatch-Process` header named, `""` for none), `opened` and `closed` (`""` for a connection that never closed). |
| `connects` | The connections opened. |
| `connect_failures` | The dials that failed, by reason: `http <status>` for an upgrade the server refused (`http 503` past the server's caps; The bounds, below), `dial` for any other. |
| `closes` | The connections the server ended, by close code (`1006` for one with no close frame), or `read error`. The drive's own closes at its end are not among them. |
| `updates` | `sent`; `acknowledged` and `refused`, the sent updates the room answered with SyncStatus 1 and 0; and `not_sent`, the updates due that were not sent, by reason (`disconnected`, `write failed`). Every socket types into its copy, so the editors' reason `no paragraph` never occurs here. |

`series.json`, schema 1, is the form the judge reads: `open-docs-series` writes it of kind `run`,
and `open-docs-day` of kind `day`.

| Field | What it holds |
| --- | --- |
| `schema` | `1`. |
| `kind` | `run` (one run of the drive) or `day` (a production day). |
| `source` | Where the access lines and the memory were read. |
| `cadence_s` | `memory` and `documents`, the interval of each kind of reading in seconds: 15 and 15 in a run, 60 and 15 in a day, whose memory is Cloud Monitoring's 60 s points. |
| `target` | The target of documents: in a run, the documents the drive held (`open-docs.json` `documents`); in a day, the peak. |
| `measured` | `from` and `to`, the measured window: in a run, the drive's `started` + `warmup_s` for `duration_s`, or `-from` and `-to`; in a day, the peak's instant, both. |
| `drive` | `null` in a day. In a run: `caller_prefix` (the report's `person_prefix`), `seeded_at`, `started`, `warmup_s`, `duration_s`, `sockets` (the report's socket records) and `lines_missing` (the completeness gate). |
| `documents` | Each reading of documents: `at`, `all` (every document open) and `drive` (the drive's own; `null` in a day). |
| `processes` | Each Dispatch process: `name` (its pod), `first` and `last` (its first and last good sample in a run, `""` for a pod of which `cgroup.jsonl` holds none; its first and last point in a day), `ended` and `readings`. |

A process's `ended` is `running` (it ran to the end), `rollout` (a day's pod whose points stop more
than 120 s before `-to` with no restart), `restart` (its restart count rose), `oom_killed` (a run's
container the kernel killed for its memory) or `gone` (a run's pod that left, or whose samples
stopped more than 30 s before the drive's end). Its life in a day is its first to its last point.
In a run with the container snapshots (`-snapshot-before` and `-snapshot-after`, which
`cluster.sh` gives), it starts at the first reading when the snapshot before the drive names its
pod (it was there when the drive started), else at its first good sample, and it ends at the last
reading when the snapshot after the drive names its pod (it was there when the drive ended), else
at its last good sample. A pod that a snapshot names and of which `cgroup.jsonl` holds no good
sample is a process too, with every reading missing and its `ended` from the snapshots alone; it
lives at the first reading alone when only the snapshot before names it, and at the last reading
alone when only the snapshot after does. In a run without them, as on a VM or through
`-access-log`, only the sampler says which processes ran: each pod that a sample of the run in
`cgroup.jsonl` names, good or the sampler's error line, is a process (a line naming no pod names
none), and it lives over the whole run, so a read the sampler missed is a missing reading. Such a
run also fails on a Dispatch pod replaced just before the drive started, whose last error line
can fall inside the run; on a cluster, give `-snapshot-before` and `-snapshot-after` as
`cluster.sh` does. A run's process whose good samples stop more than 30 s before the drive's end is
`gone`, a miss of `processes`; one the sampler never read well has every reading missing, a miss of
`readings`. Its `readings` are at each time t of the memory
cadence whose interval (t − the cadence, t] overlaps its life, each `at`, `working_set` and `limit`
in bytes, and `limit_text` when `memory.max`'s text is not a number (`max`, no limit). A missing
reading has `working_set` and `limit` `null`: its interval holds no good sample (a run) or no point
(a day). A missing limit is a reading with a `working_set` and a `null` limit: in a run, a sample
with no `memory_max`, or whose `memory_max` is `max`; in a day, no limit point within 60 s of the
working set's.

`peak.json`, of `open-docs-day`:

| Field | What it holds |
| --- | --- |
| `documents`, `at`, `sockets` | The peak: the highest reading (the first on a tie), its instant and the sockets open at it. |
| `by_process` | `count` and `at`: the highest reading when a document counts once for each process that holds a socket to it, without R1's once-across-processes rule (41 on 2026-11-30, against the peak of 35). |
| `instant_max` | `documents` and `at`: the highest count at any instant, between the readings too. |
| `quietest_hour` | `from` and `peak`: the hour from `-from` whose highest reading is the lowest, and that reading. |
| `open` | Each document open at the peak: `room` (its artifact id) and `sockets`, most sockets first. |

The line extract, which `-lines-out` writes and `-lines` reads, is one JSON object a line,
`{"timestamp", "time", "pod", "room", "status", "elapsed_ms", "caller"}`, without `caller` where the
source gave none: every socket-route line read, of any status and with its copies, in the order
read, gzip when the file's name ends in `.gz`. The memory extract, which `-memory-out` writes and
`-memory` reads, holds `source`, `window` (`[from, to]`), `metrics` (the metric of each series),
and `working_set`, `limit` and `restart_count`, each a list of `{pod, points}` with each point a
`[time, value]` pair.

`judge.txt` holds the judge's lines as it prints them (The judge, below). `open-docs-judge.json`
holds `verdict` (`pass` or `fail`) and `clauses`, the measures in the order of the clauses, each
`{id, value, unit, limit, comparison, state}`: a measure passes when `value <comparison> limit`,
`unit` is `count` or `ratio` (0.8 is 80%), and `state` is `pass`, `fail` or `not_judged`.
dispatch://INFRA-7176 adds these measures to dispatch://INFRA-7159's report.

| Measure | Its value | Held to |
| --- | --- | --- |
| `open_docs.cadence` | The cadences that are not 15 s. | `== 0` in a run. A day's limit is `null` and its comparison empty, and it passes. |
| `open_docs.processes.ended` | The processes whose end is a miss. | `== 0`. `null` when the series has no process. |
| `open_docs.limits.missing` | The readings with a working set and no limit. | `== 0`. |
| `open_docs.readings.missing` | The readings missing inside the processes' lives. | `== 0`. `null` when the series holds no memory reading at all. |
| `open_docs.memory.<process>` | The process's highest working set over its limit, among its readings that have both. | `< 0.8`. `null` and `not_judged` when it has no such reading. |
| `open_docs.drive.lines_missing` | The drive's sockets with no access line. | `== 0`. `null` and `not_judged` without a drive. |
| `open_docs.reached` | The highest count judged at or before the drive's `started` + `warmup_s`, over the target. | `>= 0.95`. `null` when no reading is that early or the target is below 1; `null` and `not_judged` without a drive. |
| `open_docs.documents.min_share` | The lowest count judged among the readings the measured window holds, over the target. | `>= 0.95`. `null` when the window holds no reading or the target is below 1. |
| `open_docs.documents.absent` | How many readings the documents cadence wants in the measured window are absent. | `== 0`. `null` when the window holds no reading or the target is below 1. |

#### The judge

The judge reads one series, applies `-target`, the measured window and `-count`, and judges it by
eight clauses, in this order. It prints one line for each, `<clause>: <reading> — ok` or
`<clause>: <reading> — FAIL`. A FAIL names the process and the reading's time where it has them,
and counts the process's other misses.

1. `cadence`: a run's two cadences are 15 s each (R3). A day keeps its own, and passes.
2. `processes`: the series has a Dispatch process, and none ended in a miss: in a run, any end but
   `running`; in a day, any end but `running` and `rollout`. A FAIL names each such process, its
   end and its last sample, or `with no good sample` for a process whose `last` is `""`.
3. `limits`: each reading with a working set has a limit. A FAIL names the process and its first
   such reading, with `memory.max is <text>` when the limit's text was not a number.
4. `readings`: none is missing inside a process's life. A reading whose working set is `null`, a
   reading absent where the memory cadence wants one between two of the process's readings, and a
   process with no reading each count, and a series with no memory reading at all fails.
5. `memory`: each reading with both a working set and a limit is below 80% of its limit. A FAIL
   names the process, the reading's time, its bytes of its limit and the share; a pass names the
   highest.
6. `drive lines`: with a drive, each of its sockets has its access line (`lines_missing` is 0).
   Without one, `not judged (no drive)`, and ok.
7. `reached`: with a drive, a reading at or before the drive's `started` + `warmup_s` is at or above
   95% of the target (R2's "within the warm-up"). Without one, `not judged (no drive)`, and ok.
8. `documents`: the measured window (from ≤ at ≤ to) holds each reading the documents cadence
   (`cadence_s` `documents`) wants in it, and each of its readings is at or above 95% of the target.
   A reading is absent before the window's first reading when that comes one cadence or more after
   from, between two readings more than one cadence apart, and after the window's last reading when
   to is one cadence or more after it, as in the series of a drive that a signal ends inside its
   window. A day's readings run from its `-from` to one cadence before its `-to` (`open-docs-day`,
   which refuses a span that is not a whole number of 15 s cadences), so a window that ends at the
   day's own end wants no reading there. A FAIL names the first absent time, `<count> documents at <t>: no reading`, and counts
   the other absent readings; then it names the first reading below 95% and counts the others
   below, so a window that has both names both, the absent reading first. A window with no reading
   fails as such.

The count judged is the drive's own (`-count drive`, a run's default) or every document's
(`-count all`, a day's default and only count). 95% is n × 20 ≥ target × 19 and 80% is working set
× 5 ≥ limit × 4, so a reading exactly at a limit is judged exactly, and a printed share is cut, not
rounded, to two decimals. A target below 1 fails `reached` and `documents`.

After the clauses come the peak lines:

- `peak documents: <n> at <t>`: the highest reading of the count judged over the whole series, the
  earliest of equal ones.
- For each process, `<process>: peak <bytes> of <limit> (<share>%) at <t>`: its highest working set,
  with that reading's limit; `of no limit (memory.max is max)` or `of no limit` where that reading
  has none, and `<process>: no working set read` for a process with no working set.
- For a day, `<process>: <bytes> at the peak reading <t> (its memory reading of <t>)`, for each pod
  whose memory reading's interval holds the peak.

Then `verdict: pass`, or `verdict: FAIL (<n> clauses)`. The judge exits 0 when every clause passes;
1 when a clause fails, when the series cannot be read, or when it refuses a flag's value (such as
`-target 0`); and 2 when the flag package refuses a flag (an unknown flag, or a value of the wrong
type). It refuses a series of another schema or kind, a time it cannot parse, a cadence of 0 s or
less, a negative working set, a limit of 0 bytes or less, and `-count drive` on a series with no
drive.

#### The bounds

The server refuses a document socket once one process holds 1,000 live rooms or 1,000 document
connections (`maxLiveRooms`, `maxRoomConnections`, `internal/dispatch/docs/service.go`). Multiple M
opens 35 × M rooms and 49 × M sockets, so on the cluster copy's one Dispatch process the highest
multiple that fits is 20 (700 rooms, 980 sockets). The drive does not refuse a higher multiple,
since another surface can run more processes: it takes any whole number from 1 to 100, and its
report counts each refused upgrade under `connect_failures` (`http 503`).

The drive's own memory grows with the multiple. Each socket keeps its own copy of its document
(`dialEditor` makes a new Yjs document for each connection), so at multiple 10 the drive holds 490
copies of documents of up to 278,519 bytes. Its Job on the cluster copy has 4 CPUs and 8Gi. At
multiple 10 for an hour on the copy (run `ten3` of 2026-12-03, `REPORT.md`, "The memory of the
drive"), the drive's container peaked at a working set of 270,561,280 bytes, 3.15% of its 8Gi. No
run measured a higher multiple.

#### On the cluster copy

```bash
packages/envoy/loadtest/cluster/cluster.sh open-docs --namespace <ns> NAME --multiple M \
  [--warmup 5m] [--duration 1h] [--updates-per-minute 1]
packages/envoy/loadtest/cluster/cluster.sh step --namespace <ns> NAME FACTOR [step flags] --open-docs M
packages/envoy/loadtest/cluster/cluster.sh replay --namespace <ns> NAME [replay flags] --open-docs M
```

The drive runs in a Job of its own, `drive` (`manifests/drive.yaml`): one pod of 4 CPUs and 8Gi,
request equal to limit, never the runner pod and never the worker's own pod, so its CPU and memory
are its own and no load's. Its container sleeps until the Job's deadline (`activeDeadlineSeconds`:
the drive's warm-up and measured time and 30 min more), and nothing retries it (`backoffLimit: 0`,
`restartPolicy: Never`). `cluster.sh` copies the run's `loadgen` and the reading file into it and
starts `loadgen open-docs` there detached, at Dispatch's Service
(`http://dispatch.<namespace>.svc:8766`). The copy's Dispatch agent token reaches the drive as it
reaches a runner job (Subcommands, below): on the standard input of that `kubectl exec`, into
`/work/secrets/drive.<random>/dispatch-token`, removed once the drive has ended. While the Job
runs, the drive's container is sampled every 5 s as the role `drive` into the step directory's
`drive-cgroup.jsonl`, never into the run's `cgroup.jsonl`, whose every role `cgroup-merge` judges.
The drive's report and log come back into the step directory whatever its end, and only then is
the Job deleted; a command that exits while its drive runs sends the drive SIGTERM first.

`open-docs` runs the drive alone, into `steps/NAME`: the reset, a container snapshot, the drive at
M × the reading's documents in `LGD` (the seed's smallest project), a second snapshot and the crash
check, then, on the worker's pod, `loadgen open-docs-series` over the drive's own window and
`loadgen open-docs-judge` against the target M × 35. A drive exit status other than 0 is a
`step-failed.json` reason, kind `open_docs`, and so is a drive that recorded no exit status within
its wait (`wait_s`, until 360 s before the Job's deadline) and needed the SIGTERM fallback. It needs
`cluster.sh seed` first, and it exits with the judge's status once every file is written: 0 on a
pass, 1 on a miss; a SIGTERM that ends the hold one cadence (15 s) or more before the window's end
fails the judge too, since the window then lacks a reading. Before it touches the
copy it refuses an M that is not a whole number from 1 to 100, a `--warmup` that is not 0 or a whole
number of s, m or h, a `--duration` that is not a whole number of them, an `--updates-per-minute`
not above 0, a step directory that exists, and a pod whose metadata server names no GCP project.

`--open-docs M` on `step` and `replay` runs the drive at multiple M beside the load, with 1 update a
minute on each socket: after the reset and before `loadgen run`, with a 5 min warm-up and a
`-duration` of the load's warm-up (30 s), window and grace (20 s) and 10 min more, seeded into `LGD`
for a step and into the project of the replay bundle's `state.json` for a replay. `loadgen run`
starts only once the drive's log holds one of its holding lines. A drive that ends before then, or
prints neither line within its warm-up and 15 min more, fails the step (`step-failed.json` kind
`open_docs`), which then sends no load. Once the load has ended the drive is sent SIGTERM, copied
back and deleted, before the stored-order check, and an exit status other than 0 is an `open_docs`
failure. After that check `open-docs-series` reads the drive over the load's window (`meta.json`
`window_start` and `window_end`, as `-from` and `-to`) and the judge judges it against M × 35; a
miss, or a series or a judge that gives no verdict, is an `open_docs` failure, never a silent
pass. `collect` leaves each step the drive ran in out of `curves/`.

`open-docs-series` reads the copy's access lines from Cloud Logging in the worker pod's GCP
project, which the metadata server names, by the copy's namespace and run id; Dispatch's samples
from the run's `cgroup.jsonl` (the role `dispatch`); and the step's two container snapshots. Beside
the step's own files, the step directory then holds:

| File | What it holds |
| --- | --- |
| `open-docs.json`, `open-docs.log` | The drive's report, and its output. |
| `drive-cgroup.jsonl` | The drive's container's samples, each a line of `cgroup.jsonl`'s form, of the role `drive`. |
| `series.json` | `open-docs-series`'s series. |
| `judge.txt`, `open-docs-judge.json` | The judge's lines and its measures. |
| `REPORT.md` | The judge's lines, the series against the target, each Dispatch process's peak against its limit, the drive's own peak working set against its limit (from `drive-cgroup.jsonl`), and each size and socket band of the reading beside the same × M and the documents and sockets the drive held in it. |

Dispatch's memory on the copy is `up --dispatch-memory` (default `32Gi`), and each process's limit
is its container's `memory.max` as the sampler reads it. The sampler reads one pod for each role,
the first one running, so a run of more Dispatch processes needs the sampler to read each of them;
the copy runs one. A Dispatch pod that the container snapshots name and the sampler did not read is
in the series with every reading missing, and the judge names it.

#### On the deployment's machines

`vm/vm.sh` (Running on the deployment, below) runs no drive of its own. `vm/sample.sh` reads each
container's `memory.max` into `cgroup.jsonl`'s `memory_max`, the limit in bytes or `max` (the
machine's own reading has none), so `open-docs-series -cgroup` reads Dispatch's limit there as it
does on the copy. Dispatch's access lines on a machine are its container's standard error, which
`docker logs dispatch >dispatch.log 2>&1` on Dispatch's machine writes to a file as it is, and
`open-docs-series -access-log <process>=dispatch.log` reads that file.

#### Who runs it

- dispatch://INFRA-7364, for its memory check at ten times, on a copy whose Dispatch has the limit
  production's pods had on 2026-11-30 (21 GiB):

  ```bash
  packages/envoy/loadtest/cluster/cluster.sh up --namespace <ns> --storage-class <sc> \
    --dispatch-commit <sha> --pg-major <n> --production-repo <owner/repo> --dispatch-memory 21Gi
  packages/envoy/loadtest/cluster/cluster.sh seed --namespace <ns>
  packages/envoy/loadtest/cluster/cluster.sh open-docs --namespace <ns> ten --multiple 10 --duration 1h
  ```

- dispatch://INFRA-7361, for its load runs: the drive beside a step,
  `cluster.sh step --namespace <ns> NAME FACTOR --open-docs M`, or alone,
  `cluster.sh open-docs --namespace <ns> NAME --multiple M`.
- dispatch://INFRA-7176, beside dispatch://INFRA-7159's replay at multiple 10, in INFRA-7159's Job:

  ```bash
  "$LOADTEST_ROOT/bin/loadgen" open-docs -url <the server INFRA-7159's replay drives> -multiple 10 \
    -docs <that copy's documents, one artifact id a line> -token-file <file> -out <dir>
  ```

  Once the drive has ended, Dispatch's own log of each process goes into a file:
  `docker logs <its container> ><file> 2>&1` on a VM, `kubectl logs` on a cluster. Then:

  ```bash
  "$LOADTEST_ROOT/bin/loadgen" open-docs-series -cgroup <cgroup.jsonl> -drive <dir>/open-docs.json \
    -access-log <process>=<file> ... -out <dir>
  "$LOADTEST_ROOT/bin/loadgen" open-docs-judge -series <dir>/series.json -out <dir>
  ```

  With no container snapshots, the sampler that writes `cgroup.jsonl` (the VM step's, or
  `loadgen vm-sample`) must run from at least 15 s before the drive's `started` until after its
  `ended`: a reading it did not cover is a missing reading, and the judge exits 1 on it.

  Where that surface's Dispatch logs to Cloud Logging as the copy's does (the container
  `envoy-dispatch`, its pods labelled `dispatch-loadtest/run`),
  `-project <p> -namespace <ns> -run <id>` takes the place of `-access-log`.

### The dashboard stream

`--live` streams follow Dispatch's event feed as a dashboard tab does. Which request that is
depends on the build under test, and a step measures both kinds:

| The build serves | The step opens | `summary.json` `config.dashboard` |
| --- | --- | --- |
| `GET /ws/live` (one live socket per tab, from the live-socket release on) | `--live` live sockets, each subscribed to the events view | `live` |
| `GET /api/v1/events` (the server-sent-event feed, builds before that release) | `--live` SSE streams | `sse` |

The step probes the build once, before the window and after the guard: it dials `/ws/live`, and,
when the dial is refused (an older build answers 404), it asks for `/api/v1/events` with
`Accept: text/event-stream`. A build that serves neither fails the step before it starts, naming
what each request answered. `run.log` records the choice (`dashboard: <n> <kind> stream(s) on
<url>`). Both readers time every event frame the same way and fill the same `live` fields of
`summary.json` (Delivery from sending, and live socket frames, below), so the frame counts and
latencies of a step on either build are read from one place. A replay step at a commit from
before the live-socket release (`--dispatch-commit`) therefore reports `dashboard: sse`.

## The replay (`-source replay`)

`loadgen run -source replay` replaces the request generator with a replay bundle's logged writes:
LINUX's real write log of 2026-10-26 22:55:00Z-23:34:00Z, re-sent at the log's offsets from
22:55:00 as the dispatch CLI 10.25.1 sends each write, with read actions before each
write at a stated assumption (no read was logged). It runs against a stack whose Dispatch database
holds the restored replay seed (`stack.sh replay-seed`'s dump), whose
`public.loadtest_replay_ids` maps every logged comment, artifact, ask and issue to its local id;
`loadgen run` reads that table once, over the stack's Postgres URL, before the window.

```bash
# One replay step (setup, start, replay-get, replay-prepare, reset --replay, loadgen run, tables).
# LOADTEST_REPLAY_ISSUE names the issue the bundle's and the seed's parts are file artifacts of:
LOADTEST_REPLAY_ISSUE=<issue> packages/envoy/loadtest/run-step.sh replay-f0.05 --replay --rate 0.05
# The same on Dispatch at production's commit of 2026-10-26, Dispatch on one core:
LOADTEST_REPLAY_ISSUE=<issue> packages/envoy/loadtest/run-step.sh replay-f0.05-35ef --replay --rate 0.05 --dispatch-commit 35efd326 --gomaxprocs 1
# What a run would send, without a stack (counts only; no issue, it downloads nothing):
packages/envoy/loadtest/stack.sh loadgen replay-plan -replay-inputs "$LOADTEST_ROOT/replay/bundle" -replay-rate 0.05
```

**The bundle** (`loadgen replay-fetch`, read-only from a Dispatch; `replay_bundle.go`) is LINUX's
state at 22:55:00Z and its writes up to 23:34:00Z:

| File | What it holds |
| --- | --- |
| `state.json` | Every issue number up to the largest created before 22:55 (a placeholder for a number with no issue then), with each issue's fields, claim, artifacts (each document's listed version sizes, `version_sizes`), open and resolved comments with their anchors (`block_id`, quote), the asks open or answered at 22:55, the resolved typed ask blocks still in their document's text (with the resolution), and the version each typed ask block's answer or resolve landed at; `block_maps`, the current blocks of every document an anchor in the state or the window names. |
| `docs/<id>.md` | Each document's markdown at 22:55 (the nearest readable lower version when that one is not). |
| `window.jsonl` | The window's events as served. |
| `created-docs/<id>.md` | Version 1 of each document the window creates, the created issues' specs among them (`created_specs` maps each created issue to its spec). |
| `roster.json` | The session ids the state and the window name. |
| `bundle.meta.json` | The project, the instant, the window's end, `fetched_at`, `counts` and every other file's sha256. |

The 2026-10-26 bundle (`replay-2026-10-26.json`'s `bundle.counts`) holds 1,047 issues, 1,760
documents (81 MB of markdown), 28 files, 18,899 open comments (10,350 of them anchored), 68 open or
answered asks, 8 resolved typed ask blocks, 5,379 window events, 65 created documents, 109 created
specs, 385 block maps and a roster of 452 sessions. No document version lacks a size.

**The seed** (`stack.sh replay-seed --bundle DIR`, `loadgen replay-seed`) recreates the bundle's
state through Dispatch's API with Dispatch at 35efd326, production's commit on 2026-10-26
(migration 0114). The dump is at a migration no newer than main's, so every later commit migrates
it forward in `replay-prepare`. Every issue is recreated at its number, and every logged id is
mapped to its local one in `public.loadtest_replay_ids` as it goes, so a killed seed resumes
(`--resume`). Each anchor's rule is recorded in `public.loadtest_replay_anchors`. What it writes:

- **History at real sizes** (`planHistory`). A document gets production's version count, and
  version n changes as many bytes as production's version n did. Each version before the restore
  version is a base (the text at 22:55 with a run of sections removed and the typed ask blocks
  still to be answered or resolved left open) plus a padding paragraph of synthetic words sized to
  production's size. The restore version removes the padding and puts the run back, and the typed
  ask blocks' answers and resolves land at their logged versions, so the last version is the text
  at 22:55. Where the base cannot be made small enough, a version changes by production's change
  with the sign flipped: 21 versions, all on documents with typed ask blocks (`sign_flipped`).
- **Request bodies under Dispatch's 1 MiB.** Dispatch refuses a JSON body over 1 MiB (413
  `REQUEST_TOO_LARGE`), and padding paragraphs run to hundreds of KB, so no edit carries one
  whole. The paragraph is a prefix of a stream of words that each occur once in the document
  (`padAt`): a version that grows by d appends the stream's next d bytes, one that shrinks by d
  drops the last d, and one whose size does not change swaps its last word for a same-length one
  (`padSwap`), each as a replace of the paragraph's tail from the last whole word before the
  change (`padEdit`). A padding edit's body is its change plus about 130 bytes, so the largest
  single version change bounds it. The restore deletes the paragraph by its block id and
  re-inserts the run whole in that one edit (splitting it would add versions), so the run is
  chosen among the runs whose JSON-encoded markdown fits 1 MiB less 1 KiB (`chooseRun`); a
  document whose needed run does not fit gets the longest run that does, and its versions out of
  reach flip sign or are raised as before. In the 2026-10-26 bundle the bound changes no
  document's run.
  `TestRequestBodiesBundle` (with `LOADTEST_REPLAY_BUNDLE=<bundle dir>`, like
  `TestPlanHistoryBundle`) plans every body the seed sends and every one `replay-plan` plans at
  rate 1, fails on a body or a planned document version over 1 MiB, and logs the largest body of
  each kind. Largest in the 2026-10-26 bundle: a padding edit of 623,266 bytes (a 623,138-byte
  version change), a restore of 637,584 bytes, a replay upload of 665,020 bytes.
- **Comments.** Every open thread in creation order, and every resolved thread a window event
  refers to (created, then resolved). The other resolved threads are not recreated. A comment
  its author deleted since is served by every event without its body, so it is written with a
  placeholder body (`deletedPostBody`) and keeps its place; one deleted before 22:55 stays live
  in the seed, since 35efd326 has no delete route (`comments_deleted` in `bundle.meta.json`).
- **Anchors** (`chooseAnchor`). Most logged blocks no longer exist in today's block maps, so an
  anchor lands by the first rule that applies. `bundle.meta.json`'s `anchor_rules` counts the
  state's and the window's anchors by rule:

| Rule | Anchors | Where the anchor lands |
| --- | --- | --- |
| `logged_quote` | 4,110 | On the logged quote, which is not orphaned and occurs once in the text at 22:55. |
| `in_logged_block` | 960 | On a sentence that is unique in the text and lies inside the logged block, whose text occurs once in the text; the sentence is drawn by `fallbackOrder` from the rng seed, the document id and the item id. |
| `nearest_surviving_block` | 7,002 | On such a sentence in the nearest block, in current order, whose text occurs once and holds one, measured from the logged block (else from the block holding the logged quote, else from the quote's relative position). |
| `no_text` | 4 | Not counted by a rule: the document has no text at 22:55. |

`stack.sh replay-seed` then runs `loadgen replay-check-seed`, which compares the seeded database
with the bundle, and dumps the database only when the check passed. Its file is kept beside the
dump as `seed-check.json`, and in `seed.meta.json` and the manifest's `seed.check` without the
`*_list` fields:

| Field | What it is |
| --- | --- |
| `documents` | Documents checked. |
| `differences` | Differences from the bundle: a document with no local one, another version, another number of open anchored items, another text (each ask block's server-owned attributes aside, as the text route serves it), or another answer of an answered or resolved typed ask block, read as its ask's node holds it. |
| `version_size_mismatches` | Versions whose stored size change is neither production's nor its negative. |
| `anchors_outside_logged_block` | Anchored items with no recorded rule or stored quote, or whose stored quote is not unique in the text or lies outside the span its rule chose. |
| `anchor_rules` | `logged_quote`, `in_logged_block`, `nearest_surviving_block`: anchors seeded by each rule. |
| `sign_flipped` | Versions whose size change is production's with the sign flipped. |
| `passed` | `differences`, `version_size_mismatches` and `anchors_outside_logged_block` are all 0. |
| `anchor_rules_all` | Every rule's count, `no_block_map` and `unanchorable` included. |
| `difference_list`, `version_size_mismatch_list`, `anchors_outside_list` | The lists, ids and numbers only. |

**The len16 patch.** The seed's Dispatch carries `replay-seed-len16.patch`, an allocation-free
`len16` (a string's length in UTF-16 units) that counts what 35efd326's
`len(utf16.Encode([]rune(s)))` counts, so the seed runs faster and persists the same state.
`stack.sh replay-seed-patch-check BUNDLE_DIR` runs the patch's tests (`TestLen16Seed`) with every
`*.md` under the bundle as the corpus. `--stock` seeds with the unpatched build
(`bin/dispatch-seed-stock`). Stock and patched seeds persist the same state when their logical
dumps are equal; `replay-logical-dump` masks every uuid and timestamp:

```bash
packages/envoy/loadtest/stack.sh replay-seed --bundle BUNDLE --keys-file KEYS --stock --out "$TMPDIR/seed-stock"
packages/envoy/loadtest/stack.sh loadgen replay-logical-dump -db dispatch_replay_build -out "$TMPDIR/stock.dump"
packages/envoy/loadtest/stack.sh replay-seed --bundle BUNDLE --keys-file KEYS --out "$TMPDIR/seed-patched"
packages/envoy/loadtest/stack.sh loadgen replay-logical-dump -db dispatch_replay_build -out "$TMPDIR/patched.dump"
cmp "$TMPDIR/stock.dump" "$TMPDIR/patched.dump"
```

**Running a replay step.** `LOADTEST_REPLAY_ISSUE=<issue> run-step.sh <name> --replay [--rate F]
[--reads RHO] [--read-mix M] [--uploads U] [--rng-seed N] [--from D --to D] [--roster N]
[--keys-file FILE] [--warmup D] [--gomaxprocs N] [--dispatch-commit REV] [--manifest FILE]
[--out DIR]` runs, in order (`LOADTEST_REPLAY_ISSUE` names the issue the manifest's parts are file
artifacts of; a `--replay` step without it is refused before anything starts):

1. `stack.sh setup` (incremental). `--dispatch-commit REV` builds `envoy-dispatch` alone from REV
   (`LOADTEST_DISPATCH_COMMIT`); a REV that names no commit is refused before anything starts.
2. `stack.sh start`. The synthetic seed (`dispatch_seed`) and its migration check are not used.
3. `stack.sh replay-get --manifest FILE` (default `replay-2026-10-26.json`), which downloads the
   parts from `LOADTEST_REPLAY_ISSUE`; once done, it only checks the sha256 of the parts and the
   bundle's files.
4. `stack.sh replay-prepare`: this build's template, made once per build.
5. `stack.sh reset --replay`, whose `last-reset.json` it copies into the step directory.
6. `loadgen run -source replay -events 0 -requests 0 -replay-inputs $LOADTEST_ROOT/replay/bundle`,
   with `--rate`, `--reads`, `--read-mix`, `--uploads`, `--from`, `--to`, `--roster` and
   `--keys-file` as `-replay-rate`, `-replay-reads`, `-replay-read-mix`, `-replay-uploads`,
   `-replay-from`, `-replay-to`, `-replay-roster` and `-replay-keys-file`, then `loadgen tables`.

`--events`, `--sessions`, `--requests`, `--duration`, `--grace`, `--event-mix`, `--route-mix`,
`--human` and `--live` are refused with `--replay`. A replay step opens 2 dashboard streams: the
live sockets of the build under test, or its SSE streams when it serves no `/ws/live` (The
dashboard stream, above). `summary.json` `config.dashboard` records which ran, and `config.live`
their count. The flags `run-step.sh` keeps for itself:

| Flag | Default | What it sets |
| --- | --- | --- |
| `--rng-seed N` | `1` | `loadgen run -rng-seed`: the issue sampling, the reads, the upload split and every substitute (Planning, below). |
| `--warmup D` | `30s` | The warm-up before the window: the roster registers, the dashboard streams open, no replay request. |
| `--gomaxprocs N` | the number of CPUs in `LOADTEST_SERVER_CPUS` when that is set, else nproc | `LOADTEST_GOMAXPROCS`, Dispatch's `GOMAXPROCS`. With the server list set, an N other than its CPU count is refused before anything starts (Environment, above). |
| `--dispatch-commit REV` | the checkout | `LOADTEST_DISPATCH_COMMIT`: `envoy-dispatch` alone is built from REV; `loadgen`, the listener and the manifest's seed stay the same. Every step's `meta.json` records that build as `dispatch_commit`, `dispatch_binary_sha256` and `dispatch_build`, beside the checkout's `build_commit`. |
| `--manifest FILE` | `replay-2026-10-26.json` | The manifest `replay-get` reads. |
| `--out DIR` | `$LOADTEST_ROOT/runs/<name>` | The step directory. |

Dispatch reaches Postgres directly (`LOADTEST_PG_DIRECT=1`) unless the environment sets
`LOADTEST_PG_DIRECT`; `meta.json`'s `pg_direct` records it.

**The manifest** (`replay-2026-10-26.json`, schema 1) names no URL, host or issue. It holds
`project`, `window` {`from`, `to`}, `bundle` {`tar_zst_sha256`, `bytes`, `fetched_at`,
`counts` (`bundle.meta.json`'s), `parts`} and `seed`, null or {`dump_sha256`, `bytes`,
`compression`, `migration`, `dispatch_commit`, `dispatch_tree`, `patch`, `patch_sha256`,
`go_version`, `postgres_version`, `seed_seconds`, `keys_file`, `counts`, `check` (the seed check
without its `*_list` fields), `parts`}. Each part is {`file`, `slug`, `version`, `bytes`,
`sha256`}; the slug is the file name lower-cased with every character outside `[a-z0-9]` a `-`,
and the issue those parts are file artifacts of is the operator's `LOADTEST_REPLAY_ISSUE`, not the
manifest's. A manifest whose `seed` is null gets the bundle alone: `replay-plan` runs on it;
`replay-prepare` refuses, as no seed was restored.

**Rebuilding the bundle and the seed.** Both are fixed inputs: rebuild them for another window, or
when the bundle's format changes, then commit the new manifest. `replay-fetch` reads
`DISPATCH_URL` and `DISPATCH_TOKEN_FILE` from its own environment, so it runs as the bare binary,
not through `stack.sh loadgen`:

```bash
# 1. The bundle, read-only (-concurrency 1 to 4; every response is cached under BUNDLE/raw/, so a rerun resumes):
"$LOADTEST_ROOT/bin/loadgen" replay-fetch -project LINUX -at 2026-10-26T22:55:00Z -until 2026-10-26T23:34:00Z -out BUNDLE
# 2. Its deterministic zstd tar parts of at most 24 MiB, with their sha256 in pack.json:
"$LOADTEST_ROOT/bin/loadgen" replay-pack -in BUNDLE -out PARTS/linux-replay-2026-10-26.tar.zst >pack.json
# 3. The seed, on a started stack: the len16 patch's tests on the bundle, then the seed and its check,
#    which writes the dump's parts, seed-check.json and seed.meta.json under SEED_OUT:
packages/envoy/loadtest/stack.sh replay-seed-patch-check BUNDLE
packages/envoy/loadtest/stack.sh replay-seed --bundle BUNDLE --out SEED_OUT
# 4. Each part (PARTS/*.part*, SEED_OUT/*.dump.part*) as a file artifact of the replay's issue.
#    --force writes the next version of a part name the issue already holds, which an upload
#    without it is refused for:
dispatch artifact --issue <issue> --name linux-replay-2026-10-26.tar.zst.part00 --path PARTS/linux-replay-2026-10-26.tar.zst.part00 --force
# 5. The manifest (without --seed-dir its seed is null; rerun with it once the seed is uploaded):
packages/envoy/loadtest/stack.sh replay-manifest --bundle-pack pack.json --bundle BUNDLE --seed-dir SEED_OUT \
  >packages/envoy/loadtest/replay-2026-10-26.json
```

`replay-manifest` writes `--part-version N` (default 1) as every part's `version`. A part uploaded
again under the same name is a new version of the same artifact: pass the version its upload made
(the 2026-10-26 bundle's parts are at version 2, so `--part-version 2`). The seed's wall time is
`seed_seconds` in `seed.meta.json` and in the manifest's `seed`.

**`stack.sh replay-get`** refuses before it reads or downloads anything unless
`LOADTEST_REPLAY_ISSUE` names the issue the parts are file artifacts of, naming the variable. It
keeps each part at `$LOADTEST_ROOT/replay/parts/<file>` when its sha256 matches; else it copies it
from `--from-dir DIR` or downloads `GET
$DISPATCH_URL/api/v1/issues/$LOADTEST_REPLAY_ISSUE/artifacts/<slug>/versions/<version>` with the
bearer token in `DISPATCH_TOKEN_FILE`, from the caller's environment (curl reads the header on its
standard input; the token is never printed). A part whose sha256 differs is deleted and refused,
naming the part and both hashes. Then the joined bundle parts must match `tar_zst_sha256`; they
are unpacked into `$LOADTEST_ROOT/replay/bundle` (not again while `replay/bundle.unpacked.json`
names the same parts and the bundle's `bundle.meta.json`), and `loadgen replay-verify-bundle`
checks every file. The joined seed parts must match `dump_sha256`; the dump is restored once
(`pg_restore --no-owner --no-privileges -j 2` into a fresh database) into the template
`dispatch_replay_seed`, recorded in `replay/seed-restored.json` {`seed_dump_sha256`, `migration`,
`restore_seconds`, `postgres_version`, `restored_at`, `check_passed`, `dispatch_commit`}. The same
dump is not restored again; another one drops `dispatch_replay_seed` and every prepared template
first. A null seed restores nothing. The pilot's 11 MB dump restored in 3 s.

**`stack.sh replay-prepare`** keys the template by the first 16 hex of `bin/envoy-dispatch.json`'s
`dispatch_binary_sha256`. It refuses, before anything starts, a build whose `newest_migration` is
older than the seed's migration (naming both) and a seed whose check did not pass. A template
recorded complete for the same seed dump is reused. Otherwise it creates `dispatch_replay_<key>`
from `dispatch_replay_seed`, restarts NATS on a fresh store and the listener, starts that build's
Dispatch on it directly (it migrates the copy forward; `/healthz` within 1,800 s), waits for the
block-index backfill (`document_block_versions` with a null version and `block_grammar_owed`
empty, when they exist; at most 3,600 s, logged every 30 s), then `wait_quiet` (no owed work, then
below 0.05 cores over 30 s), stops Dispatch and runs `vacuum analyze`. It installs no commit-time
trigger. `replay/prepared/<key>.json` records `key`, `dispatch_commit`, `dispatch_binary_sha256`,
`seed_dump_sha256`, `migration_before`, `migration_after`, `prepare_seconds`,
`backfill_wait_seconds`, `quiet_wait_seconds`, `created_at` and `last_used_at`. The three most
recently used templates are kept; older ones are dropped with their records. On the pilot seed
(20 seeded issues), the checkout's build (migration 114 to 129) took 152 s, 117 s of it the
backfill and 31 s the quiet wait; 35efd326 (114 to 114) took 34 s.

**`stack.sh reset --replay`** recreates database `dispatch` from this build's prepared template
(refused without one: run `replay-prepare`), then, before Dispatch starts, writes
`replay/last-reset.json` {`template`, `key`, `seed_dump_sha256`, `checksum` (`loadgen
replay-checksum -db dispatch`), `migration`, `prepared` (the template's record), `backfill_empty`
(the block index owes nothing, or its tables are absent), `reset_at`}. Two resets from one template
give one checksum.

The flags of `loadgen run -source replay`:

| Flag | Default | What it sets |
| --- | --- | --- |
| `-replay-inputs` | (required) | The bundle directory. |
| `-replay-rate` | `0.05` | The rate factor F, more than 0 and at most 1: the share of issues replayed, each issue kept or dropped whole (`keepIssue` of `-rng-seed` and the key; an issue created in the window is its own unit). Times are not scaled. F 0.1 and 0.15 were flagged saturated on the 2-core pod, so the default is 0.05. |
| `-replay-reads` | `1` | Read actions before each write, rho; a fraction is a Bernoulli draw per write. |
| `-replay-read-mix` | `read=0.55,docread=0.30,commentref=0.10,search=0.05` | The read actions' kinds and weights. |
| `-replay-uploads` | `0.25` | U: the share of named versions with a diff re-sent as a whole-document upload (the rest are edits), drawn per event from `-rng-seed`. |
| `-replay-from`, `-replay-to` | `0`, `39m` | The sub-window, from 22:55:00: events with from <= offset < to. |
| `-replay-roster` | `762` | Sessions registered with the listener: the bundle's roster ids it accepts as a session key, then `ses-replay-<n>`. |
| `-replay-keys-file` | (none) | Replay only the issues the file lists (as `replay-seed -keys-file`). |

With `-source replay`, `-events 0 -requests 0` are required, `-sessions` is refused (the roster is
the sessions), `-duration` is ignored and set to to - from, the warm-up stays, and `-live` defaults
to 2. Every bad input is refused by name before any connection; a `-replay-*` flag without
`-source replay` is refused too.

**Planning** is pure: one bundle, one set of flags, one `-rng-seed` and the document texts the
build under test serves (The client's text is the build's, below) give one plan, which
`loadgen replay-plan` prints as JSON counts (actions, requests per route, writes and reads per kind,
events not sent by reason, substitutes). Every random choice is a hash of the rng seed and the
choice's own key (an issue key, an event id, a document or item id), never a generator shared
between senders: the issue sample (`keepIssue`), the upload split, each write's read count and each
read's kind, document, comment and search words, substitute quotes (`fallbackOrder`), substitute
edits, synthetic specs and documents, file bytes and their multipart boundary. The plan is built
in log order before the window, and so is the client's copy of each document, so every edit,
upload and quote is fixed before anything is sent. At send time only the ids of the objects the
run creates, the events cursor (`last_seq`) and an ask's `edited_at` come from responses, and the
roster is the bundle's session ids then `ses-replay-<n>`. Two runs of one bundle, flags and rng seed
against one build send the same requests, action by action, whatever the timing
(`TestReplayDeterministic`); another rng
seed sends other content. They end with the same anchors and versions when Dispatch takes the
writes to each document in log order and none fails, so each document's writes are sent in plan
order (Sending, below): `TestReplayDeterministic` starts each document's writes in reverse, against
a fake Dispatch with random delays, and checks that both runs apply them in log order. A write that
fails (`writes.failed`) can still change what the later writes to its document store, or make them
fail. `replay.end_state` records what the run left (The record, below), so two runs can be compared.

A logged write is one transaction: the events of one actor id at one `created_at`. Each becomes
one action of one kind:

| Logged write | Kind | Requests (`->` in order, `\|\|` in parallel) |
| --- | --- | --- |
| anchored root comment | `anchored` | `GET /issues/{key}` -> `POST /issues/{key}/comments` with `anchor {artifact, quote}`: the logged quote when the client's current text holds it exactly once, else `substituteAnchor`'s (the seed's rules, The seed above, on the client's current text; counted in `substitutes.quote`) |
| reply | `reply` | `POST /issues/{key}/comments` with `reply_to` |
| plain root | `plain` | `POST /issues/{key}/comments` (with `ask_id` on an ask) |
| named version with a diff, by a session | `upload` (share U) or `edit` | `POST /issues/{key}/artifacts {name, content, summary}` with the client's whole text after the edit; or `GET /issues/{key}` -> `POST /artifacts/{id}/edits {ops, summary}` |
| unnamed version without a diff, by a session | `edit-unnamed` | `GET /issues/{key}` -> `POST /artifacts/{id}/edits {ops}` |
| named version without a diff, or by a person | not sent | server settlement, or a browser |
| status change by a session | `status` | `GET /issues/{key}` -> `PATCH /issues/{key}` |
| issue update by `legion-daemon:*` (an `issue.closed` with no `issue.updated` in its transaction included) | `daemon` | `GET /issues/{key}` -> `PATCH /issues/{key}` |
| other issue update | `fields` | `GET /issues/{key}` -> `PATCH` with the fields that changed from the previous snapshot (title, status, labels, priority, route, assignee, parent, blocked_by, repo, external_links); a write that changed none of them (a rank, claim or components change) sends the unchanged status and is counted `patch_unchanged` |
| message by the daemon | `daemon-message` | `GET /issues/{key}/events?order=desc&limit=200` -> `POST /issues/{key}/messages` |
| message by a session | `message` | `POST /issues/{key}/messages` |
| issue created | `issue-create` | `POST /issues {project, title, parent, spec, force}` -> `GET /projects/LINUX/architecture-sources` (404 at 35efd326, which does not fail the action) -> `GET /projects/LINUX/architecture-source`; the spec is its `created-docs/` version 1 (`bundle.meta.json`'s `created_specs`), else synthetic, of its first logged version's size, else of the window's created documents' median first version (counted in `spec_sizes`) |
| markdown artifact created | `doc-create` | `POST /issues/{key}/artifacts` with its `created-docs/` version 1 |
| file artifact created, file version | `file-create`, `file-version` | multipart `POST /issues/{key}/artifacts` with deterministic bytes of the logged size |
| comment resolved | `resolve` | `POST /comments/{id}/resolve` |
| comment deleted | `comment-delete` | `DELETE /comments/{id}` as its author |
| message deleted | `message-delete` | `DELETE /messages/{id}` as its author; a message no planned write creates (one written before the window: the seed writes none) is not sent (`unseeded_message`) |
| ask opened, answered, resolved; issue claimed | `ask-open`, `ask-answer`, `ask-resolve`, `claim` | `POST /issues/{key}/asks`; `GET /asks/{id}` -> `POST /asks/{id}/answer` as the answering person (`X-Dispatch-User`, with the ask's `edited_at`); `POST /asks/{id}/resolve`; `POST /issues/{key}/claim` |
| `child.status`, `comment.anchor_refreshed`, `comment.reopened`, `issue.closed` beside its `issue.updated`, `message.delivery`/`accepted`, `user_state.*` | not sent | derived by the server |

A file or an image whose recorded name gives a role document's slug (`plan.md`, `Verification.MD`)
is seeded, adopted and sent under that name with ` (replayed file)` added
(`replayFileName`), since Dispatch refuses a file there (`400 ARTIFACT_ROLE_NAME`, R15 of
dispatch://INFRA-4071/spec); its bytes, size and type stay as recorded.

A comment or a message its author deleted since is served by every event of it without its body
(`deleted_at` and `deleted_by` in its place), and Dispatch refuses a post with an empty body (`400
INVALID_COMMENT`, `400 INVALID_MESSAGE`), so its create is sent with a placeholder body
(`deletedPostBody`), counted by event type in `deleted_bodies`; the post keeps its place, and its
delete is sent where the window holds it.

All paths are under `/api/v1`. The client keeps each document's text (the build's own text, below;
its own edits; the created documents), so an upload sends the current text with no read. Every edit
holds to what `POST /artifacts/{id}/edits` accepts at Dispatch 35efd326 (`replay_edit.go` names
the code): a `find` or an insert's anchor is matched once against the document's rendered text,
inside one textblock, so it holds no list marker, escape, table pipe or line break (else `404
TARGET_NOT_FOUND`, `400 TARGET_SPANS_BLOCKS`, `409 TARGET_AMBIGUOUS`), and a `with` is inline (two
paragraphs, or the block's own marker, is `400 INVALID_OP`). So each op replaces a plain run of one
line (outside code spans, emphasis, links, autolinks and inline HTML, in no fence or directive) by
plain text that is never empty. An edit is the logged diff (`edits.diff`) when the diff is complete
(not cut at 4,094 characters), the client's text is the version it was taken from (each context and
removed line is where its hunk says), and every run of changed lines is either as many lines
changed as removed, each a `replace` of the changed words widened a word at a time until unique, or
a paragraph added between two blocks, an `insert` of it after the one-line paragraph or heading
before it, anchored on a unique plain run of that line; else `replace`s of unique sentences by
synthetic words that change the length by the logged size change, as many sentences as a shrink
takes (`edits.substitute`). A version with no usable sentence is not sent (`no_edit`). Dispatch then
holds the client's text byte for byte, but for an answered ask block's `answered_at`, which the
seed set when it answered.

**The client's text is the build's** (`readBaseTexts`, `replay.base_docs`). The bundle holds the
markdown the Dispatch it was fetched from served, and a build renders a stored document its own
way, so a newer build can serve another text for the same document, and can refuse the older one:
markdown it stores round-trips, markdown an older build rendered need not. At Dispatch 8a911ecc one
of the LINUX bundle's documents is such a text. Its stored table row holds a code span with an
unescaped `|`; 35efd326 served that row as it was and read it back with the cells past the table's
width dropped, while 8a911ecc renders the same row with the pipe escaped outside the code span and
refuses the older form (`400 INVALID_MARKDOWN`, "a table row holding 7 cells where its table has
5"). Planned against the bundle's text, every upload of that document is refused by that build and
by no other, which measures the two renderings instead of the build. So, after
`public.loadtest_replay_ids` is read and before the window opens, the run reads each document the
plan modelled (`GET /artifacts/{id}/text`, the agent bearer) and, for every text the build serves
otherwise than the bundle holds it, plans again from the build's text. Where the build serves the
bundle's text, every document included, nothing is replanned and the plan is byte for byte the one
`loadgen replay-plan` prints. Both the reads and the replan happen before the window starts
(`prepareReplay`), so they cost the measurement nothing, and a document the build will not serve
keeps the bundle's text and is counted `unread`; a plan no document of which can be read is
refused.

**Reads** (the stated assumption): before each write, rho read actions on its issue (on the parent
for a created issue), read j of n sent (n - j) s before the write, never before the sub-window:

| Read | Requests |
| --- | --- |
| `read` | `GET /issues/{key}` \|\| `GET /issues/{key}/references` -> `GET /issues/{key}/events?after=<last_seq-10>&limit=10` -> `GET /references?to=dispatch://KEY` \|\| `?from=...` (\|\| `GET /agents` when a session holds the issue's claim) |
| `docread` | `GET /issues/{key}` -> `GET /artifacts/{id}/text` \|\| `GET /issues/{key}/comments?artifact={id}` |
| `commentref` | `GET /comments/{id}` -> `GET /references?to=<comment ref>` \|\| `?from=...` |
| `search` | `GET /search?q=<two synthetic words>&project=LINUX&limit=20&offset=0` |

A `docread` or `commentref` on an issue with no document or comment is a `read`. The reads before
a write are planned before it: they see the claim before the write, and pick only the comments and
documents that exist at 22:55 or whose creating write is sent before them, so no read waits on a
later write.

**Sending**: each action starts at window start + (offset - from) on its own goroutine, on its
own connection (a fresh transport, as each CLI call is a new process), under one 60 s deadline from
that time over all its requests, with no retry; its first failed request ends it. A write on a
document (an anchored root; a reply or resolve in an anchored thread, whose projection writes the
root's document; an edit, upload or create; an anchored ask; a typed ask's answer or resolve) sends
its reads at their times, then, before its write, waits until the previous planned write on that
document has returned, succeeded or failed. The wait counts inside the 60 s deadline, and the
write's latency then counts from its scheduled time, so a slow Dispatch still shows as latency and
saturation (`doc_order_waits`, `doc_order_wait_s`). Each request is one record of
the Requests table, named `<method> <pattern> [<kind>]`. Replay writes carry no marker, so the
delivery columns stay empty. A logged id resolves to the response of the run's own action that
created it (waited for) or to `public.loadtest_replay_ids`; an action naming an object that
neither has (a reply to a comment whose creation failed, say) is not sent and is counted in
`skipped_missing_dep` by kind. The roster replaces the `ses-lg` sessions: the bundle's roster ids
the listener accepts as a session key (the NATS KV key alphabet; an actor id such as
`legion-daemon:LINUX` is no session id and is skipped, `roster_skipped`), then synthetic ids up to
`-replay-roster`. Each registers with a title, a directory and its home issue's topic (the issue
its claim held at 22:55, else one of the kept issues) plus further issues' topics until its
registration is about 458 bytes, and keeps the 90 s heartbeat; each subscribes the same topics on
NATS. A request the action expects to fail (the issue create's `GET
/projects/{project}/architecture-sources`, which 404s at 35efd326 as it does for the CLI) does not
end its action; summary.json counts it under the route's `tolerated`, not its `failures`. Every
route's non-2xx answers are counted by `<status> <code>` in `codes`, the code read from Dispatch's
error body.

**The record.** At the window start: one read of Dispatch's `/proc/<pid>/stat` (utime + stime),
then `heap-start.pprof` (`/debug/pprof/heap`, no GC), then the first write. At its end:
`heap-end.pprof`, then a `/proc` read, then the CPU profile's end, the goroutine dump and
`heap.pprof`. After the drain, while Dispatch still runs, the end state of every document the run
wrote is read into `end_state.json`: its version, size and anchors over the stack's Postgres URL,
and where each anchor's block stands in the document over the run's own Dispatch client (`GET
/api/v1/artifacts/{id}/blocks`, the agent bearer). In the step directory,
`go tool pprof -sample_index=alloc_space -diff_base=heap-start.pprof -top envoy-dispatch heap-end.pprof`
gives the bytes allocated in the window alone, by function, where `envoy-dispatch` is the step's
Dispatch binary (`$LOADTEST_ROOT/bin/envoy-dispatch` until the next `stack.sh setup` rebuilds it;
`meta.json`'s `dispatch_build` names it by sha256). `summary.json` `replay`:

| Field | What it is |
| --- | --- |
| `inputs` | `rate_factor`, `reads_per_write`, `read_mix`, `upload_share`, `rng_seed`, `from_s`, `to_s`, `bundle_sha256` (of `bundle.meta.json`), `seed_dump_sha256` (from `$LOADTEST_ROOT/replay/last-reset.json`, else `""`), `gomaxprocs` (Dispatch's, from its environment, else `LOADTEST_GOMAXPROCS` or nproc), `dispatch_commit` (from `$LOADTEST_ROOT/bin/envoy-dispatch.json`) |
| `window_s` | Between the two `/proc` reads. |
| `cpu_source` | `proc`, or `none` with no Dispatch pid (`-allow-foreign`); the CPU fields are null then. On a cluster copy, `loadgen cgroup-merge` fills them from the cgroup and sets `cgroup` (Running on a cluster copy, The replay on the copy). |
| `dispatch_cpu_s` | Dispatch's CPU-seconds over the window. |
| `cores_full_rate` | `dispatch_cpu_s / window_s / rate_factor`. |
| `idle_cores_before` | Dispatch's cores over the 30 s before the window (the warm-up: the roster's heartbeats and the dashboard streams, no replay request). |
| `cores_full_rate_idle_corrected` | `(dispatch_cpu_s - idle_cores_before × window_s) / window_s / rate_factor`. |
| `drain_cpu_s` | Dispatch's CPU from the window's end until every action returned (at most 300 s). |
| `writes` | By kind: `planned`, `sent`, `failed`. |
| `skipped_missing_dep` | Actions (reads too) not sent for a missing object, by kind. |
| `substitutes` | `quote`: anchored roots sent with a substitute quote; `edit`: versions (edits and uploads) whose content is a substitute. |
| `edits` | Edit requests by derivation: `diff`, `substitute`. |
| `inflight_at_end`, `timeouts` | Actions in flight at the window end; actions that hit the 60 s deadline. |
| `saturated`, `saturated_reasons` | Saturated when Dispatch's 5 s cores reach 0.9 × `saturation_cores` in at least 10% of the window's samples (`dispatch_cpu`), an action timed out (`timeouts`), or more than 20 actions were in flight at the end (`inflight_at_end`). |
| `saturation_cores`, `saturation_cores_from` | The cores the CPU criterion was measured against: the least of Dispatch's `GOMAXPROCS`, the box's nproc and the cgroup's CPU quota in cores, and which of the three set it (`gomaxprocs`, `nproc`, `cgroup_cpu_max` on a cgroup v2 box or `cgroup_cpu_quota` on a cgroup v1 one). `--gomaxprocs 3` on a 2-core pod is measured against 2 cores, not 3. |
| `roster` | Sessions registered. |
| `roster_skipped` | Bundle roster ids the listener refuses as a session key, replaced by synthetic ids. |
| `doc_order_waits` | Writes that found the previous write on their document still running and waited for it (Sending, above). |
| `doc_order_wait_s` | Those waits in seconds: `n`, `p50`, `p90`, `p99`, `max`. |
| `base_docs` | {`read`, `unread`, `differed`, `replanned`, `documents`}: the documents the plan modelled whose current markdown the build served and those it did not, how many it serves otherwise than the bundle holds them (their logged ids in `documents`, sorted), and whether the plan was built again from those texts (The client's text is the build's, above); null when the plan modelled no document. |
| `end_state` | {`documents`, `sha256`}: the documents the run wrote and the sha256 over one sorted line per document (its logged artifact id, its highest version number, that version's size, and, sorted, the sha256 of the quote and the block index of each unresolved anchored root comment on it). A block index is where the anchor's block stands in the document: `<i>` for the i-th top-level block, `<i>.<r>` for its r-th table row, `<i>.<r>.<c>` for that row's c-th cell, `-1` for a block id the document no longer holds. The digest covers the block index, not the block id, because Dispatch mints a fresh uuid for every block a write creates, so two runs that did the same work differ in their block ids. `end_state.json` in the step directory holds the lines' fields (ids, numbers and hashes, no quote text), keeps each anchor's `block_id` for debugging, and names the digested fields in its `digest` field. Null when a read failed (`-allow-foreign` with no Postgres or no API reachable). |

`meta.json` `replay` holds the same `inputs`, `cgroup_cpu_max`, `cgroup_cpu_quota`,
`heap_start_at`, `heap_end_at` and `last_reset` (`replay/last-reset.json`: the template,
`seed_dump_sha256`, `checksum`, ...); `nproc`, `build_commit` and `pg_direct` are `meta.json`'s
own. The cgroup's CPU quota is read from whichever hierarchy the box mounts:
`cgroup_cpu_max` is `/sys/fs/cgroup/cpu.max` (`<quota> <period>` in microseconds, `max` for no
quota) and is `""` on a cgroup v1 box, which has no such file; `cgroup_cpu_quota` is the quota
from either hierarchy, `{version, quota_us, period_us}` with `version` 2 for `cpu.max` and 1 for
`/sys/fs/cgroup/cpu/cpu.cfs_quota_us` and `cpu.cfs_period_us`, `quota_us` `-1` when no quota is
set, and null when neither hierarchy's files are there. The Dispatch that ran the step is
`meta.json`'s own top-level `dispatch_build` (the build JSON: `dispatch_commit`, `dispatch_tree`,
`dispatch_pprof_overlay`, `dispatch_binary_sha256`, `go_version`, `newest_migration`), with
`dispatch_commit` and `dispatch_binary_sha256` beside it, written once for every step, replay or
not (The step directory, below); `replay.inputs.dispatch_commit` names the same commit.

**Measuring a change.** This README states no merge rule: the work that asks for a measurement
states its own. It states how to run a comparison and what to compare.

A change to Dispatch's write path is measured with six runs of one bundle, one set of flags, one
`--gomaxprocs` and one `--rng-seed`: three with `--dispatch-commit` at the commit before the change
and three at its head. The plans are equal unless the two builds serve different markdown for a
document the window writes, which `replay.base_docs.documents` names on each side, so the runs
differ only in Dispatch.

Run the six on one box in one session, interleaved base, head, base, head, base, head, never three
of one build then three of the other. The absolute cores figure is a property of the machine and
the hour, not of Dispatch alone: the same binary, the same inputs and the same work at 35efd326
gave 9.60-9.98 cores at the full rate on 2026-10-28 23:50Z-01:53Z and 14.65-14.88 cores on the
2026-10-29 afternoon, on the same 2-core pod type. A comparison is valid only between runs
interleaved on one box in one session; runs from two sessions, or two boxes, are not comparable.

```bash
export LOADTEST_REPLAY_ISSUE=<issue>
for i in 1 2 3; do
  packages/envoy/loadtest/run-step.sh base-$i --replay --rate 0.05 --rng-seed 1 --gomaxprocs 2 --dispatch-commit B
  packages/envoy/loadtest/run-step.sh head-$i --replay --rate 0.05 --rng-seed 1 --gomaxprocs 2 --dispatch-commit H
done
```

B is the commit before the change and H is its head; the six steps are `base-1`, `head-1`,
`base-2`, `head-2`, `base-3`, `head-3`, in that order.

What to compare, from each step's `summary.json` and `samples.json`:

| Read | Where | What it says |
| --- | --- | --- |
| The CPU | `summary.json` `replay.dispatch_cpu_s` | Dispatch's CPU-seconds over the window: the figure the three base runs and the three head runs are compared on. The spread is the highest base run's value less the lowest. |
| The same work | `summary.json` `replay.end_state.sha256` | Equal hashes show the runs did the same work. Within one build they are always equal; across the two builds they are equal when neither replanned (`base_docs.replanned` false on both) and the builds' answers are the same, and can differ when the builds' renderings differ (The client's text is the build's, above). |
| Not saturated | `summary.json` `replay.saturated` | False in every one of the six runs that are compared. A saturated run measures the box's limit, not the change (A saturated run, below). |
| Memory | `samples.json` `rss_kib` key `dispatch`, over the samples with `in_window` true | Dispatch's resident size during the window. It is the memory figure of a replay: a replay is compared on Dispatch's CPU, so it is run without `-heap-samples` and reads no heap profile in the window (Resources, below). |

**A saturated run.** A run with `replay.saturated` true is discarded: it is not compared. Run it
again in the same place of the interleave, under a new name and with the same flags: a saturated
`base-2` is run again as `base-2b` before `head-2` starts (`run-step.sh` refuses a step name that
already holds a step). One upload past its 60 s deadline is enough to saturate a run, and at the
default F on a 2-core pod this happens in some full-window runs. If more than one run of one
comparison saturates, the reruns included, run the whole comparison again at a lower F, and name
that F.

The pull request quotes the six runs in their order, their `replay.dispatch_cpu_s`, the spread, the
command and the inputs (`replay.inputs`), and how many runs were saturated and run again.

**What the replay does not reproduce:**

- **GOMAXPROCS 16.** Production's Dispatch ran with 16 cores, and Go's garbage collector runs idle
  mark workers on idle processors, which count as CPU. On this box `GOMAXPROCS` is the server
  list's CPU count, nproc or `--gomaxprocs`, so there are fewer idle workers to count.
- **The machine's own speed.** The cores figure is a property of the box at the hour of the run,
  not of Dispatch alone: the same binary, inputs and work at 35efd326 gave 9.60-9.98 cores at the
  full rate on 2026-10-28 23:50Z-01:53Z and 14.65-14.88 on the 2026-10-29 afternoon, on the same
  2-core pod type. Only runs interleaved on one box in one session compare (Measuring a change,
  above).
- **Reads.** None were logged: the read actions are an assumption, rho per write at the read mix.
- **The edit and upload split.** U is an assumption: a named version with a diff is an upload with
  share U, else an edit.
- **Historical version contents.** The seed's history is synthetic padding at production's sizes.
  The text of a version whose diff was cut at 4,094 characters, or that has no diff, is a
  substitute of the logged size change; a created spec whose version 1 was unreadable is synthetic,
  of the logged size (`spec_sizes`).
- **The 22:47Z restart's warm-up.** Production's Dispatch restarted at 22:47Z, 8 minutes before the
  window. The replay starts on a quiet, prepared template after a 30 s warm-up.
- **Other projects' writes and events with no issue key.** The bundle holds LINUX's issues' event
  logs only: other projects' writes (2.6% of the window's) and events with no issue key are absent.
- **Browser tabs.** Beyond the 2 dashboard streams, no browser: no document websockets, no browser
  document edits or settlements (not sent), no dashboard refetches.
- **Embeddings.** Dispatch gets no AWS credentials locally, so it computes none.
- **Cloud SQL and its proxy.** Dispatch reaches the stack's local Postgres directly.
- **Resolved comments the window never refers to.** The seed does not recreate them.
- **The roster's exact size.** 762 sessions is an inference; the bundle names 452, and the rest are
  synthetic.
- **Sampling.** At F below 1, whole issues are kept or dropped, and `cores_full_rate` divides by F:
  the full rate is an extrapolation.
- **Production block ids.** The block maps are today's blocks, and most anchors' logged blocks no
  longer exist in them, so an anchor lands by the seed's rules (7,002 of 12,076 on the nearest
  surviving block).
- **CLI start-up.** The time a CLI process takes to start between its requests.

## The restart scenario

The restart work measures a Dispatch build before and after with these flags: a Dispatch restart
under load, dashboard live sockets that reconnect as a browser does (some of them an hour behind),
the refetch a browser makes, and comments that mention live sessions through a slow listener. The
same `loadgen` runs against both Dispatch builds (Before and after across commits, above):

```bash
packages/envoy/loadtest/stack.sh seed --min-events 13000
packages/envoy/loadtest/run-step.sh restart-1x --events 4 --sessions 400 --requests 60 \
  --live 50 --live-resume 1 --live-stale 10 --restart-at 90s \
  --mention-frac 0.2 --mentions 3 --envoy-rtt 200ms
```

### Resuming sockets (`--live-resume`)

Without `--live-resume`, each socket subscribes to the events view with no resume, and is dialed
again 1 s after the socket ends. With it, each socket reconnects as the dashboard does
(`packages/dispatch/web/src/api/live-socket.ts`, `api/event-feed.ts`):

- It keeps the highest event id it has received, and subscribes with
  `resume: {"since": "<that id>"}`, or with no resume when it has received none.
- It waits the dashboard's backoff before each attempt (`live-socket.ts` `reconnectDelayMs`): the
  first attempt after a dropped socket is spread uniformly over 2 s, and each later attempt waits
  half of `min(1 s × 2^attempt, 30 s)` plus a random share of the other half. An attempt whose
  dial is refused (Dispatch is down), or whose subscription Dispatch will not start, is a failed
  attempt, and the socket backs off again.
- Every end of a socket counts the same way: a Dispatch restart (close 1012), the close at a
  socket's 30-60 min age (4001), a transport error.
- Just before each attempt it reads the event log's head, `select max(id) from events`, over a
  direct Postgres connection. The frames of the new socket whose event id is at or below that
  head are the **replay**: they committed before the reconnect.
- Each reconnect is one entry of `reconnects.json`: the socket, the kind (`last_id`, `stale`,
  `no_id`), when its dial started and whether that was after the restart began, the `since`, the
  head, the failed attempts before it, the gap from the previous socket's end to the
  `events_start` frame, the time from the dial's start to that frame, the frame's
  `replay_complete`, the replayed frames, their bytes (each frame's whole message), the time from
  the dial's start to the last replayed frame, and the refetch.
- Replayed frames count in `live frames`, but the live latency columns do not time them: their
  delay is the socket's absence.

A subscription's `events_start` says `replay_complete` true only when Dispatch replayed every
event after the resume it was sent. `internal/dispatch/api/live_events.go` (`maxLiveReplay`,
`maxLiveReplayBytes`) replays at most 256 events and 1 MiB of frames; past either bound it
replays nothing and says false, as it does for a subscription that named no resume and for a
resume above the head of a log this one replaced.

`--live-resume` needs the live socket. A build that serves the SSE feed instead (The dashboard
stream, above) is refused before the window: its streams are read without resuming.

### Stale sockets (`--live-stale`)

The first K sockets (0 to K − 1) subscribe once with `since = max(id) − 12600`, the head read just
before the dial less 12,600: a tab that comes back after an hour at the outage night's 3.5
events per second. They do it at their first reconnect that starts after `stack.sh
restart-dispatch` has begun, and resume from their last id at every other reconnect.
Event ids have gaps, so that `since` can cover fewer than 12,600 rows. `loadgen run` refuses
`-live-stale` when the event log holds fewer than 12,600 rows; `stack.sh seed --min-events 13000`
gives it more (The seed, above).

### The refetch

On a reconnect whose `events_start` says `replay_complete: false`, the dashboard refreshes every
query it holds (`api/event-feed.ts` `refreshEverything`). The socket does the same with the route
mix: it issues every route whose caller is `browser`, once each, all at once, as the socket's
viewer (`X-Dispatch-User: viewer-<i>`), with `{key}` the socket's issue (issue i of the issues in
use) and `{project}` that issue's project. In the default route mix these are the six routes of
the dashboard tab:

- `browser GET /api/v1/issues/{key}` (issue read)
- `browser GET /api/v1/issues?project={project}` (issue list)
- `browser GET /api/v1/inbox` (inbox)
- `browser GET /api/v1/me/replies` (replies)
- `browser GET /api/v1/me/state` (state)
- `browser GET /api/v1/issues/{key}/events?after=0&limit=200` (issue events)

The refetch counts in the Live reconnects table, not in the request columns. `run.log` lists the
routes; `summary.json` keeps them in `live_reconnects.refetch_routes`. A route mix with no
`browser` route makes no refetch.

### The restart (`--restart-at`)

At `--restart-at` into the window, `loadgen run`:

1. takes a sampler sample at once, and the next samples 5 s apart from there;
2. marks Dispatch as restarting, so its absence is not a stack exit;
3. reads the old Dispatch pid's CPU ticks every 20 ms until it has exited, so its shutdown work
   counts;
4. runs `bash $LOADTEST_STACK_SH restart-dispatch`, under the run's lock token, and logs its
   output in `run.log` (`restart:` lines);
5. reads `stack.json` for the new pid.

The sampler keeps each process's CPU ticks across its pids: the old pid's last reading plus the
new pid's own. So `Dispatch cores` in the Resources table covers the window across the restart.
The Restart table gives Dispatch's and Postgres's CPU-seconds from the restart's start to 60 s
after it, and per 5 s, from the samples' ticks interpolated linearly at each end. The CPU profile
(`cpu.pprof`) covers the window from the restarted Dispatch's `/healthz` to its end, since one
profile cannot span two processes. Writes and requests sent while Dispatch is down fail, and count
as such.

### Comment mentions (`--mention-frac`, `--mentions`)

- A comment write (`comment`, `anchored` or `reply`) mentions K sessions with probability F. The
  draw comes from a generator seeded by the write's marker, so the event schedule is the same with
  and without mentions. The K sessions are distinct and other than the writing session.
- The comment's body carries `mentions: [{"target": "session:ses-lg-NNNN"}, ...]` and no
  `delivery`, so Dispatch uses its default delivery, `steer`
  (`internal/dispatch/api/comment_create.go` `validateCommentMentions`).
- Dispatch resolves each mention with the listener (`GET /v1/registry/<session>`), and refuses a
  session that does not advertise the delivery as a capability
  (`internal/dispatch/api/envoy_resolve.go` `resolveDeliveryTarget`). So with `--mention-frac`
  every session registers with `capabilities: ["steer"]`; the sessions are live (registered, with
  their heartbeats). Dispatch then sends each mention through the listener
  (`POST /v1/messages/send`), which publishes it to the session's own NATS subscription. A comment
  with mentions also makes Dispatch resolve the issue's route.
- `--envoy-rtt D` puts a latency proxy with round trip D between Dispatch and the listener, so
  each of those listener calls costs about D more. `loadgen`'s own registrations and heartbeats
  reach the listener directly.

## Delivery latency

A **receipt** is one envelope that one session gets on a topic it subscribes to. Its time is when
`loadgen`'s NATS handler runs. A receipt is matched to its write by the event `id` in the
envelope's payload.

A write's **primary event** is the event with the lowest id among the events that carry its marker
and have its kind's primary type. Only primary events on issue topics are timed.

- **From sent**: the receipt time minus the write's send time. The send time is when the client
  started the write's request. For an upload, it is the start of the `POST`, not of the `GET`
  before it. So the value also includes the client's own wait for a connection and the time to
  write the request.
- **From arrival**: the receipt time minus the write's arrival time. The arrival time is when the
  whole request is in Dispatch's socket (`httptrace.ClientTrace.WroteRequest`). When the trace does
  not see that, it is when the client started the request. So the value includes the time in
  Dispatch's accept queue, the header read, the pool wait, the lock and the commit, as the outage
  work's spec asks: "time spent queued before the commit counts" (its acceptance line 4). The
  client's own wait for a connection is in `summary.json` as `conn_wait_ms`, so a generator that
  queues its own requests shows it.
- **From commit**: the receipt time minus the commit time of the primary event's transaction.
  - The seed installs `public.loadtest_event_commits` and an `AFTER INSERT` trigger on
    `public.events`. For each new event that carries a marker, the trigger copies the event id,
    the type and the first marker in its payload. Events without a marker insert nothing.
  - After the grace period, `loadgen` reads `pg_xact_commit_timestamp(xmin)` of the rows whose
    marker is one of the run's in-window writes, its nonce included. This needs
    `track_commit_timestamp = on`.
  - The trigger runs inside the transaction and inside the commit-order lock that it measures. Its
    cost is one small insert, with no round trip.
  - The value compares a time from `loadgen`'s clock with a time from Postgres's clock. On the local
    stack both are the box's clock. Elsewhere the column needs the generator and Postgres on one
    clock.

The counts:

- **Offered**: the writes whose scheduled arrival is in the window.
- **Committed**: the offered writes whose primary event is in `public.loadtest_event_commits` with the
  write's marker, whatever their HTTP status. A write that hit the 30 s client timeout but committed
  counts, and gets delivery latencies. Another run's rows never count: their nonce differs.
- **Expected issue-topic receipts**: the committed primary events × the sessions that subscribe to
  the topic of the event's issue. **Got** is the issue-topic receipts of primary events.
  `missing` = expected − got.
- **Agent-topic receipts**: route copies on session agent topics. Counted (`agent_topic_receipts`),
  not timed.
- **`clock_anomalies`**: the receipts whose event committed before its write arrived. It must be 0
  on the local stack. A value above 0 means that the two clocks disagree.
- **`commit_times_missing`**: the primary events with no commit time. They get no latency from
  commit.

When `loadgen` cannot read the run's rows of `public.loadtest_event_commits`, `events.commits_error` holds
why. Then every count and latency that comes from the commit rows is 0 because nothing was read, not measured:
committed (also per kind), the issue-topic and agent-topic receipts, the expected receipts,
`missing`, `other_events`, `other_receipts`, `commit_times_missing`, `clock_anomalies` and every
delivery latency. So is `live.live_frame_ms_from_write_response`, and
`resources.dispatch_cpu_s_per_op` is null. The tables show those cells as `-` with the mark
`(commit rows not read)`, and the step fails (Run one step, above). A step with no write in the
window reads no rows: nothing depends on them.

Every percentile in the harness is the lower nearest rank: the value at index
⌊p/100 × (n − 1)⌋ of the sorted values.

## The step directory

| File | What it holds |
| --- | --- |
| `summary.json` | The step's results. Every table cell comes from it (The tables, below). `config.marker_nonce` is the run's marker nonce (Event kinds, above). `config.schedule` is the `--schedule`, absent without one. `config.dashboard` is the dashboard stream the build under test served, `live` or `sse` (The dashboard stream, above), and `config.live` their count. `config.server_cpus` and `config.generator_cpus` are `LOADTEST_SERVER_CPUS` and `LOADTEST_GENERATOR_CPUS`, the CPU lists the stack and `loadgen` were pinned to, the generator's as `check_cpu_lists` settled it, `""` when not pinned (Environment, above). `sessions.stream_consumers` is `ENVOY_NOTIFICATIONS`'s own `consumer_count` at the step's `start` and `end`, beside `sessions.registered`; a count `null`, with `start_error` or `end_error`, is a read that failed. `metrics` is the Pools and admission table's source; `box_busy_before` and `box_busy_gate` are `meta.json`'s two readings of the box, side by side (`null` when not read, the gate's for a step run without it); `resources.cpu_throttled_periods` and `resources.cpu_throttled_ms` are how often and how long CFS throttled the pod `loadgen run` runs in over the window, the server's too on the local stack and the runner pod alone on a cluster copy (`null` when `cpu.stat` was not read: Throttling, Environment, above). `pacing` is what the generators sent against their schedule, `set_aside` is there only when that sets the step aside, and `accept` is the API listener's accept backlog and the box's TCP opens (The set-aside rule, above). `recovery` is present only when the schedule has a drop: a segment whose factor is lower than the preceding segment's factor (Load schedule and recovery, above). `stack_exits` is there only when a stack process exited during the step: each entry's `name`, `pid` and `first_seen_gone`. Such a step failed. `events.commits_error` is there only when the run's commit rows could not be read (Delivery latency, above). Such a step failed too, and so did a step whose `sessions.stream_consumers.end` is above twice `sessions.registered` (Run one step, above). `live_reconnects`, `restart` and `comment_mentions` are `null` without `--live-resume`, `--restart-at` and `--mention-frac`. |
| `TABLES.md` | The tables of this step. `loadgen tables` writes it. |
| `meta.json` | Mode 600 (owner only). The step name and arguments (`args`: the normalized flag list, each flag given to `loadgen run` once as `-name=value` in name order, the URL of each of `-url`, `-listener`, `-nats-mon`, `-pprof` and `-metrics` read whole by Go's `net/url` and written without its userinfo and its `password` parameter, and `-nats` split at commas as nats.go splits it, each server without its own userinfo; the user name goes too, since nats.go takes a user name with no password as the NATS token. `-pg` is written from pgx's own parse of it (`pgconn.ParseConfig`, the parser `pgx.Connect` uses), never from the text given: `postgres://`, each host and port pgx would try, comma-separated (a port the URL leaves out as pgx fills it in, such as 5432), then `/` and the database, such as `postgres://127.0.0.1:15432/dispatch`; never its user, password, `sslpassword` or any other parameter, and `<redacted>` when pgx does not read it as a URL. The two tokens come only from their files (`-token-file`, `-listener-token-file`), and a Postgres URL with a password only from `-pg-file` (The guard, above); each of those flags is recorded as the path it names, which is no credential. No file of the step, and no line that `loadgen run` prints, holds a token, a URL password or a NATS token), `start`, `window_start`, `window_end`, `end`, `nproc`, CPU model, kernel, `box_busy_before` and `box_busy_before_window_s` (5), `box_busy_gate`, `box_busy_gate_readings` and `box_busy_gate_max` (the quiet-box gate's reading the step started on, every reading it took and its bar: A quiet box before each step, Environment, above; `null` for a step run without the gate), `gomaxprocs`, the `GOMAXPROCS` Dispatch runs with, read back from the running process's `/proc/<pid>/environ` (`unset` when its environment holds none; `""` when it could not be read, and then `gomaxprocs_error` says why: no Dispatch pid under `-allow-foreign`, or the read failed), beside `server_cpus` (`LOADTEST_SERVER_CPUS`, `""` unpinned) and `server_cpu_count` (its CPU count, `null` unpinned): with the list set, a step whose `gomaxprocs` is not that count is refused before its window (CPU pinning, Environment, above), `generator_cpus` (the list the generator ran on, as `check_cpu_lists` settled it; `""` unpinned), `cpu_quota` (the CPU quota of the pod `loadgen run` runs in, the server's too on the local stack and the runner's alone on a cluster copy: cgroup v2's `cpu.max` text, `max 100000` for none, else cgroup v1's `cpu.cfs_quota_us` and `cpu.cfs_period_us` as `<quota> <period>`, `-1 100000` for none; `null` when neither can be read) and `quota_cpus` (that quota in whole CPUs, rounded down; `null` without a quota: The pod's CPU quota, Environment, above), the Postgres version (`postgres_version`: empty when it could not be read, and then `postgres_version_error` says why), `build_commit` and `build_dirty` (the Dispatch checkout `stack.sh` built from), `dispatch_commit`, `dispatch_binary_sha256` and `dispatch_build` (the whole of `$LOADTEST_ROOT/bin/envoy-dispatch.json`: the Dispatch binary this step ran, which `--dispatch-commit`/`LOADTEST_DISPATCH_COMMIT` makes another commit than `build_commit`; empty, and `run.log` says so, when that file is absent), the seed meta, the `stack.json` path, `pg_direct` (always `false` under `-allow-foreign`, which takes nothing about the target from `stack.json`), `envoy_rtt` (`--envoy-rtt`; `""` without it, and always under `-allow-foreign`), `allow_foreign`, the pids at the start and `marker_nonce`. `box_busy_before` is the share of the box's CPU time, all CPUs, that was not idle or I/O wait over 5 s just before the step, from two `/proc/stat` reads: `run-step.sh` reads it with `loadgen box-busy` before its reset, after the quiet-box gate's own readings (`-box-busy-gate`, `-box-busy-gate-max`), and passes it as `-box-busy-before`; a `loadgen run` without that flag reads it itself (Requirements, above). `null` when `/proc/stat` gave no ticks. |
| `run.log` | `loadgen run`'s log: the configuration with the schedule and the marker nonce, the guard, the dashboard choice (the stream count, `live` or `sse`, and the URL), the `meta: quiet-box gate:` line of the gate's readings and bar, a warning when `box_busy_before` is above 10%, the `meta:` line of Dispatch's `GOMAXPROCS` and the server CPU list (and the refusal of a step whose `GOMAXPROCS` is not that list's count), the sampler's metrics endpoint and pids, the NATS subscriptions, the registrations, the stream's consumer count at the step's start and at its end (or why that read failed), the window, the refetch routes under `--live-resume`, the restart's `restart:` lines, failed writes, the first three failed reads of each Postgres probe and of the 5 s sampler's Postgres, pprof, metrics and NATS reads (and each one's total, past three), the first three failed readings of the accept backlog (and their total, past three) or why it is not read at all, a failed read of the commit rows, of the transaction ids or of the Postgres version, the result line, the `pacing:` and `accept:` lines, the `SET ASIDE` line of a set-aside step, and the failure line when a stack process exited, the commit rows were not read or the stream gained more consumers over the step than its sessions allow. An endpoint that a line names is written without its URL password. |
| `samples.json` | The 5 s samples: CPU ticks (each process's ticks across its pids) and RSS per process, `/proc/stat` ticks, Postgres connections by state, goroutines, pool waiters, the heap (every 15 s, under `-heap-samples` alone), Dispatch's `/metrics` (`metrics`: every `dispatch_*` series, keyed `name{label="value",...}` with the labels sorted by name), NATS `/varz`. With `--restart-at`, one more sample at the restart's start. The heap is `heap_live_bytes` and `heap_live_objects`: the sums of `inuse_space` and `inuse_objects` in Dispatch's binary heap profile (`/debug/pprof/heap`), which the runtime scales from its sampled records to estimates of the live heap as of its last GC. It is not runtime.MemStats `HeapInuse`, and the sampler never reads `?debug=1`: that text formats every heap record, grew past 500 MB, and its reads took 29% of Dispatch's CPU in the r16 replay. Without `-heap-samples`, which is the default, no sample holds a heap read at all and the harness asks Dispatch for no heap profile inside the window (Resources, below). An older run's `samples.json` holds `heap_inuse` (with `heap_alloc` and `heap_sys`, read in each sample, with no `heap_at`), runtime.MemStats from `?debug=1`; `loadgen curves` still reads it, under its own name. `failed_reads` names a sample's reads that failed (`postgres`, `goroutines`, `heap`, `metrics`, `nats`); their values in that sample are 0 (`metrics` absent, `nats` empty) and enter no statistic. A read that failed once the run had ended is neither named nor counted. Dispatch's pprof reads fail while `--restart-at` restarts it. The heap read runs on its own, one at a time with up to 2 minutes each, so a slow read of a large heap delays no sample: each read lands in the first sample after it ends, with its end in `heap_at`, and enters the window (`heap_in_window`, `resources.heap_live_mib`, `pprof_read_errors`) by that time. |
| `arrivals.json` | The generators' arrivals per second (The set-aside rule, above): `warmup` and `window`, one entry per second of each counted from its own start (`second`), with `requests_scheduled`, `requests_sent`, `events_scheduled` and `events_sent`, every population and the replay's actions summed; then `requests_sent_after_window` and `events_sent_after_window`; then each kind's largest lateness, sent minus scheduled in ms, of the window's arrivals (`requests_max_lateness_ms`, `events_max_lateness_ms`) and of the warm-up's (`requests_warmup_max_lateness_ms`, `events_warmup_max_lateness_ms`), `null` for a span that held none. Scheduled is the second the schedule put an arrival in; sent is that second too unless the generator let it go more than 100 ms later, and then the second it let it go. |
| `accept-backlog.json` | The API listener's accept backlog and the box's TCP opens, one reading a second from the step's start to the window's end (The set-aside rule, above): `port`, `limit` (`/proc/sys/net/core/somaxconn`, `limit_source`), `backlog_error` when the queue was not read at all, and `readings`, each with `at`, `in_window`, `rx_queue`, `tx_queue`, `active_opens`, `passive_opens`, `active_opens_per_s`, `passive_opens_per_s` and an `error` when part of it was not read. A value not read is `null`, never 0. |
| `reconnects.json` | Under `--live-resume`: every reconnect of every live socket, in and out of the window (The restart scenario, above). |
| `cpu.pprof` | Dispatch's CPU profile over the whole window; with `--restart-at`, from the restarted Dispatch's `/healthz` to the window's end. |
| `heap.pprof` | Dispatch's heap profile at the end of the window. |
| `heap-start.pprof`, `heap-end.pprof` | Under `-source replay`: Dispatch's heap profile at the window's start and end (The replay, above). |
| `end_state.json` | Under `-source replay`: the end state of every document the run wrote, read after the drain, and its sha256 (`replay.end_state`, The replay, above). |
| `last-reset.json` | A `--replay` step's copy of `$LOADTEST_ROOT/replay/last-reset.json` (The replay, above). |
| `heap.txt` | The same heap profile as text (`/debug/pprof/heap?debug=1`), with the runtime's memory statistics (`# runtime.MemStats`, which `loadgen codepaths` reads). `loadgen run` fetches it once, after the window, the CPU profile, the goroutine dump and `heap.pprof`, so its 500 MB render falls outside the window and outside the CPU profile; on the VM deployment nothing else reads Dispatch's profiling port either (The profiling tunnel, below). Its fetch has 10 minutes, since with a heap of tens of GiB the text is over 500 MB; a fetch cut short leaves no `# runtime.MemStats` block, and `loadgen codepaths` then shows `-` in each row from runtime.MemStats, with a note saying why. |
| `goroutines.txt` | Dispatch's goroutine dump (`debug=2`) at the end of the window, after the CPU profile. |
| `goroutines.summary.txt` | The goroutines that wait for a pool connection, the goroutines in `events.(*Broker).Append`, other request and document goroutines, and the top states. |
| `cpu.top.txt`, `cpu.cum.txt` | `go tool pprof -top` of `cpu.pprof`: by own time (40 nodes) and by cumulative time (80 nodes). |
| `heap.top.txt` | `go tool pprof -top` of `heap.pprof`, by in-use bytes (40 nodes). |
| `envelope-<type>.json` | One envelope that a session got on an issue topic, per event type, with a marker when one arrived. |
| `envelope-agent.<type>.json` | The same for an agent topic. `envelope-agent.send.json` is a listener send there, which carries no event type: a mention under `--mention-frac`. |
| `relay-frames.csv` | Under consumer delivery, one row per relay frame: the session, the stored subject, the stream sequence, `Envoy-Delivered`, the store time and the receipt time (Unix ns), the event id, whether it was a duplicate, the frame's dedupe identity (the envelope's `event_id`, else its `dedupe_key`) and whether the session answered it `done`. |
| `lost-pairs.json` | Only in a step whose accounting found a `lost` (write, session) pair (`events.by_class.<class>.lost`, Sessions, above): one record per pair, by commit time, earliest first. `lost` counts every lost pair of the step, `written` those below, `limit` the bound of 1,000, and `truncated` says the bound was reached and the later `lost - written` pairs were left out. Each pair carries `event_id`, `kind` and `marker` (the write's counter in the run; with `config.marker_nonce` it is the marker the write carried), the `issue` whose topic it was owed on, `commit_ns`, the `session` and its `class`, the session's own `sub_sent_ns`, `sub_ack_ns`, `unsub_sent_ns` and `unsub_ack_ns` (so a reader sees for itself that the commit fell inside the session's life and on neither edge of it), the write's `write_status` and `write_error`, `event_receipts` and `event_relay_frames` (the receipts of that event any session took, and those of them that came as a relay frame: both 0 says the event reached no session at all, above 0 says this session alone missed it), and `session_received` with `session_last_recv_ns` (what this session did take, and when it last took anything). A step that lost no pair writes no such file. |
| `pg-statements.json` | Postgres's slowest statements over the step's window and the lock waits beside them, which R6 of dispatch://INFRA-988 asks for; `loadgen pg-statements` writes it (The step's Postgres readings, below). `statements` is the slowest by total time first, each with `query` (normalized by `pg_stat_statements`), `queryid`, `calls`, `total_ms`, `mean_ms`, `rows`, `shared_blks_read` and `shared_blks_hit`, a column the installed extension does not offer being null. `lock_waits` is one entry per (lock, waiter, blocker) its samples of `pg_locks` saw, each with `lock_type`, `target`, `mode`, `waiter_query`, `blocker_query`, `observations`, `first_seen`, `last_seen`, `seen_for_s` and, where the server has `pg_locks.waitstart`, `wait_ms_max` and `wait_ms_mean`, longest wait first. `reset` records the reset at the window's start — its `call`, `result_type`, `ok`, `at`, `returned` and `error` — so a step whose reset failed is not read as a step with few statements, and `lock_samples`, `lock_sample_failures`, `lock_interval_s` and `lock_wait_source` say how the waits were sampled. `loadgen step-check` reads it: the file must be there with at least one statement, and `lock_waits` must be there and may be empty, which is a step where nothing waited. |
| `pg-size.json` | The database's size in bytes at the step's start and at its end (`start_bytes`, `end_bytes`, with `start_at` and `end_at`), which R6 asks for; the two phases of `loadgen pg-size` write it. `end_bytes` is null until the end phase has run. `loadgen step-check` takes both above 0 and the end at or above the start: a step adds rows and drops no table. |
| `dispatch.log` | Dispatch's log for the step. |
| `listener.log`, `nats.log` | The listener's and NATS's logs since their restart in the reset. |
| `envoy-proxy.log` | Under `--envoy-rtt`: the log of the latency proxy in front of the listener. |
| `restart.json`, `backlog.json`, `warm.json`, `restart-report.json` | Of a `restart-step.sh` step only: the restart's times and start attempts, the backlog runs' summaries, and the report (The listener restart, above). |

A file that a step could not take is absent, and `run.log` names the reason. The Postgres log stays
in `$LOADTEST_ROOT/pg/log`, the proxy log in `$LOADTEST_ROOT/logs/proxy.out`.

A step that never opened its window leaves its not-run record beside its directory, `<step dir>.not-run.json` (Run one step, above).

`loadgen tables <step dir>...` renders the tables of one or more steps again. With one directory it
writes `TABLES.md` in it. With more, it writes `TABLES.md` in the current directory, or the file
that `-out` names. Under `stack.sh loadgen`, the current directory is `$LOADTEST_ROOT`. It also
writes `cpu.top.txt`, `cpu.cum.txt`, `heap.top.txt` and `goroutines.summary.txt` in each step
directory. `-tops=false` does not write these files. `run-series.sh` uses `-tops=false` for the
series `TABLES.md`, because `run-step.sh` already wrote them for each step.

`loadgen step-check <step dir>` judges one step against acceptance A3 of dispatch://INFRA-988,
from the step's own files alone, so a step's conformance is read rather than asserted:

```bash
# One step of a run, judged where the run keeps it:
"$LOADTEST_ROOT/bin/loadgen" step-check /legion/scratch/tmp/lt/runs/<run>/steps/2x
```

It prints the step's name, factor and window, then one line per clause, `<clause>: <reading> —
ok|FAIL|n/a`, and a verdict line; it exits 1 when a clause fails, so a role puts the output
straight into the check's result. The clauses are:

- **the rates of R5.** First that the step's own targets are R5's rates for the step it stands
  for — production's own 4 writes and 60 requests a second in the `baseline` population at every
  factor, and the `loop` population's writes, reads and unit starts each at the step's
  `config.loop_factor` times R5's 3.5, 38.5 and 1.75 — then that what the step offered met those
  targets, within 5% both ways: the writes offered, the reads sent, each population's own share
  of them, the unit starts (the unit sessions of `events.by_class` over the warm-up and the
  window, which is the span the start schedule runs over), and the unit sessions live at one
  time (the median of the once-a-second samples against the start rate times a session's life).
  Both halves are needed: a step run at half its read rate meets the target it was given, and
  only the first half sees that the target was not the step's.
- **the bound of R5**: no proposal held more than 30 unit sessions at once
  (`loop_sessions.most_on_one_proposal`).
- **every measurement of R6**, each its own clause with its reading: the write latency of each
  kind and the read latency of each route, the delivery latency from arrival and from commit,
  the delivery of each session class, the notifications expected, received, lost and duplicate,
  the session start, subscribe and unsubscribe latencies, the offered and committed rates, the
  unit sessions at one time and the most on one proposal, the writes a document cap refused, the
  CPU and memory of Dispatch, the Auth Proxy, each listener, NATS, the load generator
  (`config.generator_role`'s machine) and Postgres, the requests waiting for a database
  connection, Postgres's slowest statements and lock waits, Dispatch's CPU profile, and the
  database's size at the start and the end. A measurement the step's own load leaves nothing to
  make — a baseline step has no unit session — is `n/a` and no failure; one the step should hold
  and does not is `FAIL` and is named, with the file it is read from.
- **a pass or a fail for each criterion of R8**, judged by the spec loop's series rule
  (`loadgen curves -series loop`, The pass rule and the knee rule, below) read here one step at a
  time, and its void rule. A criterion with no verdict for want of a file the step should hold —
  no `cgroup.json` for (d), no `cloudsql-cpu.json` for (h) — fails this check even though the
  curves draw the step without it: A3 asks that the step's own file say pass or fail.
- **the set-aside rule** (The set-aside rule, above): `ok` with the furthest second of the
  requests and of the event writes; `set aside`, with why, for a step whose generator sent more
  than a tenth over a second's schedule or recorded nothing scheduled of a kind the step was to
  send, which no clause counts as failed and which opens the verdict line with `SET ASIDE, neither
  a pass nor a failure` and still exits 1, since the step's own file then says neither pass nor
  fail; `FAIL` for a `summary.json` with no `pacing`, since then nothing says the generator kept
  its schedule.

### The step's Postgres readings

Three readings R6 asks for are the server's own and come from no sampler: the window's slowest
statements, its lock waits, and the database's size before and after the load. `loadgen
pg-statements` and `loadgen pg-size` take them, beside the instance's CPU and memory that
`loadgen cloudsql-cpu` reads from Cloud Monitoring. Both take the database's URL as a file
(`-pg-file`), as every credential of this package is taken, so no password reaches a command
line; `vm/vm.sh` writes that file at mode 600 for the step and removes it afterwards.

```bash
# At the step's start, after the reset and before the load:
"$LOADTEST_ROOT/bin/loadgen" pg-size -step <step dir> -pg-file <url file> -phase start
"$LOADTEST_ROOT/bin/loadgen" pg-statements -step <step dir> -pg-file <url file> &
# At its end, after the load: SIGTERM the watcher, wait for it, then the second size.
kill -TERM "$!"
"$LOADTEST_ROOT/bin/loadgen" pg-size -step <step dir> -pg-file <url file> -phase end
```

`pg-statements` runs for the length of the step. At its start it reads the catalogue — the
installed `pg_stat_statements`, the columns its version of the view offers, the
`pg_stat_statements_reset` the server has and what that call returns, and whether `pg_locks`
carries the `waitstart` Postgres 14 added — and resets the statistics, so the statements it
reads at the end are this step's own. A database with no `pg_stat_statements`, or a view it
cannot read a total time from, is refused there and then, with no file written.
`pg_stat_statements.track` and `.max` are flags of the instance, and they carry no view: the
extension belongs to the database it was created in, and every reset makes the step's database
again from the template, so `vm/vm.sh` runs `create extension if not exists
pg_stat_statements` in the step's database after the reset and before these collectors
(`pg_collect_start`). A reset the server refused does not stop the step; it is recorded in
the file's `reset`, so a window whose statistics still hold older steps is not read as a step
with few statements.

Over the window it reads `pg_locks` every `-interval` (2 s), naming each waiter's blocker from
the same scan as the run's own sampler does and never calling `pg_blocking_pids`. A lock wait
that is over leaves no row, so the waits are sampled rather than read once, and each entry says
how many samples saw it and how long it was in view beside the length `pg_locks.waitstart`
gives. On SIGTERM or SIGINT it reads the window's `-top` (50) slowest statements, writes
`pg-statements.json` and exits 0; a run killed before that leaves no file, which is how
`loadgen step-check` tells a collector that never ran from one that ran and found nothing.

`pg-size -phase start` writes the size before the load and `-phase end` adds the size after it
to that same file. An end phase with no start file is refused rather than writing a start size
of 0, which would read as a step that began with an empty database.

## The tables

`TABLES.md` has nineteen tables, and a twentieth, Replay, when a step replayed. Each has one row
per step, but Live reconnects (one row per step and resume kind), Requests by route (one row per
route) and Recovery windows (one row per window). The
window is the measured window (`--duration`). "Cores" means CPU-seconds per second. A cell is `-`
when it has no value, and also when the read that it comes from failed; a failed read also marks
the step name with `(commit rows not read)`, `(1 failed read)` or `(<n> failed reads)` (below), so
no cell shows a failed read as a measured 0. A JSON path below is a field of the step's
`summary.json`. When a step is set aside (The set-aside rule, above), `TABLES.md` opens with
`**SET ASIDE: no pass and no failure.**`, each set-aside step and why, before its first table,
and the step's name carries the mark `(set aside)` in every table.

### Events, delivery and requests

| Column | Unit | What it shows | Source |
| --- | --- | --- | --- |
| `step` | name | The step name, with the mark `(set aside)` when the step is set aside (The set-aside rule, above), `(<process> exited)` when a stack process exited during the step, and `(commit rows not read)` when the run's commit rows could not be read (below). | `config.step`, `set_aside`, `stack_exits`, `events.commits_error` |
| `start (UTC)` | date and time | The start of the window. | `meta.json` `window_start` |
| `sessions` | count | The simulated sessions. | `config.sessions` |
| `events/s target / offered / committed` | writes per second | The target rate, then the offered writes and the committed writes, each divided by the window. `0` when the target is 0. The target is `--events` times the schedule's time-weighted mean factor (1 without `--schedule`). Committed is `-` when the commit rows were not read. | `config.events_per_s`, `config.schedule`, `events.offered_per_s`, `events.committed_per_s` |
| `write errors non-2xx / transport` | count | The offered writes that got a status outside 2xx, then the offered writes that ended with no complete response: a connection error, the 30 s client timeout, or a failed read of the spec before an upload. A 429 or 503 answer to that read is the upload's status outside 2xx, not a transport error (Connection failures, below). | `events.write_errors.non_2xx`, `events.write_errors.transport` |
| `write refusals OVERLOADED / DATABASE_BUSY / REQUEST_TIMEOUT / EDIT_QUEUE_FULL` | count | The offered writes whose answer outside 2xx carried each refusal code in its JSON `code`: `429 OVERLOADED` (admission), `503 DATABASE_BUSY` (a pool's acquire bound), `503 REQUEST_TIMEOUT` (a read's deadline), `429 EDIT_QUEUE_FULL` (a document's writer gate). The other answers outside 2xx are `events.refusals.other_non_2xx`. | `events.refusals.codes` |
| `write connect timeout / refused / reset / response timeout` | count | The offered writes with no complete response, by connection failure (Connection failures, below). | `events.refusals.connection_failures` |
| `write refusal ms p50 / p99` | ms | The write latency of the writes answered 429 or 503: from arrival to the end of the answer. | `events.refusals.refusal_ms` |
| `delivery ms from arrival p50 / p99` | ms | Delivery latency from arrival, over every issue-topic receipt of a primary event. `-` when the commit rows were not read. | `events.delivery_ms_from_arrival` |
| `delivery ms from commit p50 / p99` | ms | Delivery latency from commit, over the same receipts. `-` when the commit rows were not read. | `events.delivery_ms_from_commit` |
| `issue-topic receipts got / expected` | count | The issue-topic receipts of primary events, then the expected number. `-` when the commit rows were not read. | `events.issue_topic_receipts`, `events.expected_issue_topic_receipts` |
| `req/s target / sent` | requests per second | The target rate, then the requests sent in the window divided by the window. `0` when the target is 0. The target is `--requests` times the schedule's time-weighted mean factor (1 without `--schedule`). The mark `(below 95%)` follows when the sent rate is below 95% of the target. | `config.requests_per_s`, `config.schedule`, `requests.target_per_s`, `requests.sent_per_s`, `requests.below_target` |
| `req 2xx` | percent | The share of sent requests that got a 2xx status. | `requests.ok_2xx` ÷ `requests.sent` |
| `req ms p50 / p99` | ms | Request latency, from arrival (as for a write) to the end of the response body, over every sent request, failures included. A failed request counts with the time it took to fail: about 30,000 for the client timeout, and about 5,000 for the 5 s connect timeout. A request that never connected has no arrival, so its time starts when the client began the request. | `requests.latency_ms` |
| `req refusals OVERLOADED / DATABASE_BUSY / REQUEST_TIMEOUT / EDIT_QUEUE_FULL` | count | The same as for writes, over the sent requests. | `requests.refusals.codes` |
| `req connect timeout / refused / reset / response timeout` | count | The same as for writes, over the sent requests. | `requests.refusals.connection_failures` |
| `req refusal ms p50 / p99` | ms | The request latency of the requests answered 429 or 503. | `requests.refusals.refusal_ms` |
| `requests dropped at the in-flight cap` | count | The requests scheduled in the window that the generator did not send, because 25,000 were in flight. | `requests.dropped_inflight_cap` |

A refusal column reads `-` for a `summary.json` from before refusals were counted.

**Connection failures.** The request trace records whether the request got a connection
(`httptrace` `GotConn`). A request that did not:

- `connect refused`: the dial was refused (`ECONNREFUSED`).
- `connect timeout`: the dial timed out (the error that `ConnectDone` reports, after the client's
  5 s dial timeout), or the client's 30 s timeout ran out while it waited for a connection.
- `reset`: any other failure.

A request that got a connection: `response timeout` when the client's 30 s timeout ran out while it
waited for or read the response, `reset` otherwise (a reset or an EOF on the connection). A failed
read of the spec before an upload with no connection failure, such as an answer without the
revision token, counts in `write errors … transport` but in none of these columns. A 429 or 503
answer to that read is Dispatch refusing the upload: it counts as a refusal of the write, with the
read's code and latency (`write errors non-2xx`, the write refusal columns and `write refusal ms`),
not as a transport error.

Each write also records the connection it rode, from the same trace (`GotConnInfo`): whether the
transport dialled it or took it from its idle pool, and how long it had been idle. `run.log` names
it on every failed write, after the error: `a new connection`, `a reused connection idle for
412ms`, or `no connection`. An `EOF` with no answer is a connection the server closed without
telling the client. #2402's server change counts those closes in
`dispatch_http_conns_closed_unanswered_total`. This tree's Dispatch does not serve that series.
The trace still says whether a failed write took a pooled connection and how long that connection
had sat there. The round-22 run threw the trace's connection away, so its four `EOF`s named no
connection at all.

**The below-target mark.** `(below 95%)` in `req/s target / sent` means that the step sent fewer
than 95% of its target requests per second. Its request columns then describe a lighter load than
its name says. `TABLES.md` repeats this under the table when a row has the mark.

**The stack-exit mark.** `(dispatch exited)` after the step name, in every table, means that the
named stack process (`dispatch`, `listener`, `nats`, `proxy` or `postgres`) exited during the step
(`stack_exits` in `summary.json`). The step failed, and its row does not measure the load: its
numbers show a stack without that process. `TABLES.md` repeats this under the first table when a
row has the mark.

**The commit-rows mark.** `(commit rows not read)` after the step name, in this table, the
write-latency-by-kind table, the resources table, the delivery-from-sending table and the two
recovery tables, means that `loadgen` could not read the run's rows of
`public.loadtest_event_commits`: the database has no `commit-trigger.sql`, or Postgres did not
answer. `events.commits_error` says why. Every cell that depends on those rows shows `-`, not a
measured 0: here the committed rate, both delivery latencies and the receipts; per kind the
committed count; in the resources table the Dispatch CPU-s per operation; the delivery from sent
and the live frame latency from write response; and in the recovery tables the recovery seconds,
each window's committed events and whether it recovered. The step failed (Run one step, above).
`TABLES.md` repeats this under each table where a row has the mark.

**Connect timeouts above 1x.** At 10x on the 2-vCPU pod (series run of 2026-10-27, step
`step-10x`), most requests and writes ended with `dial tcp …: i/o timeout` after 5 s, and
`req ms p50` was about 5,000. During a second 10x run, a second client (`curl` to `/healthz` from
another process) did not connect either, while about 3,200 connections to Dispatch's port waited
in `SYN_SENT` (`/proc/net/tcp`). It connected again when the generators stopped. Thus new
connections to Dispatch's port were not accepted on the box, and the cause is not the
generator's own client. `run.log` lists each failed write with its error, and the
`connect timeout` columns count these failures. INFRA-592 found the generator itself stalled in
those steps and then sending its overdue arrivals at once; the Generator pacing and accept backlog
table (below) now shows both, and sets such a step aside.

### Generator pacing and accept backlog

What the generators sent against their schedule, how late their latest arrival was, and the API
listener's accept backlog and the box's TCP opens over the window (The set-aside rule, above). A
`summary.json` from before these readings shows `-` in their cells. Under the table, `Not measured`
names each step whose backlog, limit or opens were not read, with why (`accept.backlog_error`,
`limit_error`, `opens_error`).

| Column | Unit | What it shows | Source |
| --- | --- | --- | --- |
| `step` | name | The step name, with its marks. | `config.step` |
| `requests sent / scheduled` | count | The requests the generators let go in the window, then those the schedule put in it; an arrival counts in its scheduled second unless sent more than 100 ms late. | `pacing.requests.sent`, `pacing.requests.scheduled` |
| `requests most over schedule` | ratio, then second | The window's second furthest over its schedule, `sent / max(scheduled, 10)`, and that second, counted from the window's start: `1.04x (s 17)`. `-` with nothing scheduled or sent. | `pacing.requests.max_over`, `pacing.requests.max_over_second` |
| `requests max lateness ms` | ms | The most any request the window's schedule held was sent after its scheduled time. `-` with none. | `pacing.requests.max_lateness_ms` |
| `events sent / scheduled` | count | The same for the event writes. | `pacing.events.sent`, `pacing.events.scheduled` |
| `events most over schedule` | ratio, then second | The same for the event writes. | `pacing.events.max_over`, `pacing.events.max_over_second` |
| `events max lateness ms` | ms | The same for the event writes. | `pacing.events.max_lateness_ms` |
| `set aside` | yes or no | `yes:` when the step is set aside, with `<n> seconds`, the seconds of the window that broke the rule, and `no <kind> recorded` for each kind the step was to send that recorded nothing scheduled; `no` otherwise. | `set_aside.seconds`, `set_aside.unrecorded` |
| `accept backlog max / limit` | connections | The window's highest `rx_queue` of the API listener's LISTEN socket, then the queue's limit (`somaxconn`). | `accept.backlog_max`, `accept.backlog_limit` |
| `seconds above half the limit` | count | The window's readings, one a second, whose `rx_queue` was above half the limit. | `accept.seconds_above_half` |
| `opens max/s active / passive` | per second | The most `Tcp: ActiveOpens`, then `PassiveOpens`, that `/proc/net/snmp` gained in one second of the window. | `accept.active_opens_max_per_s`, `accept.passive_opens_max_per_s` |

### Write latency by kind

There is one column per kind, in this order: `comment`, `anchored`, `reply`, `edit`, `upload`.

| Column | Unit | What it shows | Source |
| --- | --- | --- | --- |
| `step` | name | The step name, with the mark `(commit rows not read)` when the run's commit rows could not be read (Events, delivery and requests, above). | `config.step`, `events.commits_error` |
| `comment ms p50 / p99 (committed / offered)` | ms, then count | Write latency of the kind's writes that got a 2xx status: from arrival to the end of the response body. Then the committed and offered writes of the kind. `-` alone when the step offered no write of the kind. `-` before the counts when no write of the kind got a 2xx status. `-` for committed when the commit rows were not read. | `events.by_kind.comment.write_ms`, `.committed`, `.offered` |
| `anchored ms p50 / p99 (committed / offered)` | ms, then count | The same for `anchored`. | `events.by_kind.anchored` |
| `reply ms p50 / p99 (committed / offered)` | ms, then count | The same for `reply`. | `events.by_kind.reply` |
| `edit ms p50 / p99 (committed / offered)` | ms, then count | The same for `edit`. | `events.by_kind.edit` |
| `upload ms p50 / p99 (committed / offered)` | ms, then count | The same for `upload`. The write latency covers the `POST` only, not the `GET` before it. | `events.by_kind.upload` |

`events.by_kind.<kind>` also holds `primary_type` and the kind's delivery latencies.

### Resources

The sampler reads every 5 s. It uses the samples from the window start to 5 s after the window end.
A process's cores are its CPU ticks at the last of those samples minus the ticks at the first,
divided by 100 ticks per second and by the seconds between the two samples.

| Column | Unit | What it shows | Source |
| --- | --- | --- | --- |
| `step` | name | The step name, with the mark `(commit rows not read)` when the run's commit rows could not be read (Events, delivery and requests, above), then `(1 failed read)` or `(<n> failed reads)` when n of the sampler's Postgres and pprof reads in the window failed (below). | `config.step`, `events.commits_error`, `resources.pg_read_errors`, `resources.pprof_read_errors` |
| `Dispatch cores mean / peak 5 s` | cores | Dispatch's mean cores in the window, then its highest cores in one 5 s sample interval. | `resources.cpu_cores_mean.dispatch`, `resources.cpu_cores_peak_5s.dispatch` |
| `Postgres cores` | cores | Mean cores of the stack's Postgres: the postmaster, its live children and the postmaster's time for children that exited. | `resources.cpu_cores_mean.postgres` |
| `listener cores` | cores | Mean cores of the listener. | `resources.cpu_cores_mean.listener` |
| `NATS cores` | cores | Mean cores of `nats-server`. | `resources.cpu_cores_mean.nats` |
| `loadgen cores` | cores | Mean cores of the `loadgen run` process: the generators, the sessions and the samplers. | `resources.cpu_cores_mean.loadgen` |
| `proxy cores` | cores | Mean cores of the latency proxy. | `resources.cpu_cores_mean.proxy` |
| `box busy` | percent | The share of the box's total CPU time (all CPUs) that was not idle or I/O wait, from `/proc/stat`. | `resources.sys_busy_frac` |
| `box busy before / gate` | percent | The same share over 5 s just before the step, read by `run-step.sh` before its reset, while Dispatch is stopped: the other work on the machine, other roles' processes in the pod included. Above 10%, the step shared the box (`run.log` warns); after the slash, the reading of the quiet-box gate the step started on, at or under `LOADTEST_MAX_BUSY_BEFORE` (A quiet box before each step, Environment, above), and `-` for a step run without the gate. | `meta.json` `box_busy_before` / `box_busy_gate` |
| `Dispatch RSS max MiB` | MiB | Dispatch's highest resident memory (`VmRSS`) in a sample. | `resources.rss_mib_max.dispatch` |
| `heap live MiB p50 / max` | MiB | Dispatch's live heap, read every 15 s under `-heap-samples`: the in-use bytes of its heap profile (`/debug/pprof/heap`, the sum of `inuse_space`), a sampled estimate, not runtime.MemStats `HeapInuse`. `-` for a step run without that flag, which is the default: it read no heap (Why the harness reads no heap profile in the window, below). A step of an older run, whose `summary.json` holds `resources.heap_inuse_mib` (runtime.MemStats `HeapInuse` from `?debug=1`) in its place, shows that with the mark `(MemStats HeapInuse, older run)`, and a note under the table says it is a different metric. | `resources.heap_live_mib`, or an older run's `resources.heap_inuse_mib` |
| `goroutines p50 / max` | count | Dispatch's goroutines, from `/debug/pprof/goroutine?debug=1`. | `resources.goroutines` |
| `goroutines waiting for a pool connection p50 / max` | count | Dispatch's goroutines with a pgx pool `Acquire` frame (puddle) in their stack. | `resources.pool_acquire_goroutines` |
| `Postgres connections max` | count | The highest number of `pg_stat_activity` rows for database `dispatch`. It includes up to 5 connections of `loadgen`: the sampler, the lock probe, the ungranted-lock sampler, the transaction-id hold sampler and the transaction-id probe; a step with editors adds 2 (the room sampler and the durable probe), and the window's two readings of `artifact_versions` hold 1 for a moment each. | `resources.pg_conns_total.max` |
| `connections waiting on a lock p50` | count | The p50 of `dispatch` connections with state `active` and wait event type `Lock`, over the samples that saw at least one. `0` when no sample saw one. An advisory lock wait has this type. | `resources.pg_conns_by_state["active\|Lock"]` |
| `Dispatch CPU-s per operation` | CPU-seconds | Dispatch's mean cores divided by the operation rate. An operation is a committed write or a sent request in the window. `-` when the commit rows were not read. | `resources.dispatch_cpu_s_per_op` |
| `pod CPU throttled periods / ms` | count / ms | How often and how long CFS stopped the processes of the pod `loadgen run` runs in over the window for passing that pod's CPU quota, from its `cpu.stat` at the window's start and end (Throttling, Environment, above): on the local stack that pod is the server's too, so a cell other than `0 / 0` means the pinned server was stopped with the rest of the pod for part of the window; on a cluster copy it is the runner pod alone, and Dispatch's throttling is `cgroup.json`'s `throttled_s`; `-` means `cpu.stat` was not read (`null`, never 0). | `resources.cpu_throttled_periods`, `resources.cpu_throttled_ms` |

`resources` also holds every process's RSS, Postgres connections by state, and NATS messages in and
out per second and slow consumers. The NATS rates are over the first and last in-window `/varz`
reads that worked, `null` when fewer than two worked; slow consumers are the last such read's,
`null` when none worked. Under `-allow-foreign`, `loadgen` has no stack pids, so only the `loadgen`
cores have a value, and no stack process is checked for an exit.

A sample's read of `pg_stat_activity` fails when the query fails or the sampler cannot connect;
its read of Dispatch's goroutine or heap profile fails when the GET fails, answers other than 200,
or holds no goroutine total (for the heap: does not parse as a profile, or has no `inuse_space` or
`inuse_objects`); its read of NATS `/varz` fails when the GET fails, answers other than 200 or
holds no JSON. `resources.pg_read_errors` counts the
in-window samples whose Postgres read failed, `resources.pprof_read_errors` the in-window goroutine
and heap reads that failed, and `resources.nats_read_errors` the in-window NATS reads that failed.
The row carries the mark `(1 failed read)` or `(<n> failed reads)` with the sum of the first two;
no column shows the NATS reads. `run.log` shows the first three of each kind and their total; its
totals count every sample from the warm-up to the end of the grace period, while
`pg_read_errors`, `pprof_read_errors` and `nats_read_errors` count in-window samples only, so the
two totals can differ. A failed read enters no statistic, so the Postgres, goroutine, pool-waiter
and heap columns are over the reads that worked, and a column with no read that worked shows `-`,
not 0. `TABLES.md` repeats this under the table when a row has the mark.

**Why the harness reads no heap profile in the window.** By default the sampler takes no heap
profile from Dispatch while the window runs: it sends no request to `/debug/pprof/heap` at all,
`heap live MiB p50 / max` shows `-`, and Dispatch's resident memory (`Dispatch RSS max MiB`, read
from `/proc`) is the memory the tables show. Dispatch writes any heap profile itself, inside its
own process, so every profile read inside the window is charged to the CPU this harness measures
for Dispatch, and the binary profile `-heap-samples` reads (below) has had no measurement of its
own share in a replay. The text form this sampler read before shows what such a read can cost:
over six GC-pass runs, `runtime/pprof.writeHeap`'s cumulative time was 46% to 51% of the
profile's total (`go tool pprof -top -cum -nodecount=100000 <dispatch binary> cpu.pprof`, the
`runtime/pprof.writeHeap` line's cum). On an older Dispatch build that text render buffered
gigabytes in `text/tabwriter`; a client that timed out (30 s) left the render running, and the
renders piled up until one run grew Dispatch's RSS to 9.4 GB and the pod was OOM-killed. No
sampler reads the text form now. The goroutine profile is far cheaper to render and stays. The
binary profiles at the window's edges stay too (`heap-start.pprof`, `heap-end.pprof`, and
`heap.pprof` and `heap.txt` after the CPU profile): they are taken before the window's measured
work, or once it has ended.

**Reading the heap in the window: `-heap-samples`.** A run given `-heap-samples`
(`run-step.sh --heap-samples`, and every `cluster.sh step`, whose curves show the heap series)
reads Dispatch's live heap every 15 s inside the window, as the `heap live MiB p50 / max` column
and `samples.json` `heap_live_bytes` above describe. That read takes the binary profile
(`/debug/pprof/heap`, no `?debug=1`), which is far cheaper than the text: the text's reads took
29% of Dispatch's CPU in the r16 replay. It is not free, though: Dispatch writes the binary
profile itself, inside the process, so those writes are charged to the CPU this harness measures
for Dispatch. Use the flag where the heap is the question (a capacity curve, a leak hunt), and
leave it off where Dispatch's CPU is (a replay that compares one build against another).

### Pools and admission

The 5 s sampler tries to scrape #2402's Prometheus endpoint (`GET <metrics>/metrics`, the port
that `DISPATCH_METRICS_ADDR` names). It keeps every `dispatch_*` series it reads in `samples.json`
`metrics`. The table uses the in-window samples (as Resources, above). A maximum is over the
samples whose scrape worked; a delta is the last such sample minus the first, and needs
two. A series that the first sample lacks counts from 0 there: a pool that opens on first use has
no series until it opens. A scrape that fails (the GET fails or answers other than 200, the text
does not parse, or it holds no `dispatch_*` series) counts as a failed read and a skipped metrics
sample. This tree's Dispatch does not serve the endpoint, so the table shows zero scraped samples
and `-` in the columns for the metrics themselves. A skipped scrape is not one of the failed
reads of the Resources mark. `run.log` shows the first three failed scrapes and their total.
Under `-allow-foreign` without `-metrics`, every sample is skipped.

| Column | Unit | What it shows | Source |
| --- | --- | --- | --- |
| `step` | name | The step name. | `config.step` |
| `metrics samples scraped / skipped` | count | The in-window samples whose scrape worked, then those whose scrape failed. | `metrics.scraped`, `metrics.skipped` |
| `pool waiting max` | count | Per pool (`requests` first, then by name), the highest `dispatch_db_pool_waiting`: acquires waiting for a connection. | `metrics.pools.<pool>.waiting_max` |
| `pool in use max` | count | Per pool, the highest `dispatch_db_pool_in_use_conns`. | `metrics.pools.<pool>.in_use_max` |
| `pool acquire p99 ms` | ms | Per pool, the 99th percentile of the acquires in the window, from the deltas of the `dispatch_db_pool_acquire_seconds` buckets: the upper bound of the bucket that holds it (the lower nearest rank, as every percentile here). `>30,000` when it is in the `+Inf` bucket, past the last bound. `-` with no acquire. | `metrics.pools.<pool>.acquire_p99_ms`, `.acquire_p99_above_ms` |
| `checkouts per request` | ratio | The `requests` pool's checkouts (the delta of `dispatch_db_pool_acquire_seconds_count`) divided by the in-window requests and offered writes that got an HTTP status, whatever it was. | `metrics.checkouts_per_request`, `metrics.pools.requests.checkouts`, `requests.answered`, `events.answered` |
| `HTTP queued max read / write` | count | The highest `dispatch_http_queued` of each class: requests waiting for admission. | `metrics.http_queued_max` |
| `HTTP in flight max read / write` | count | The highest `dispatch_http_in_flight` of each class: admission units that admitted requests hold. | `metrics.http_in_flight_max` |
| `HTTP refused queue_full / wait_exceeded` | count | The delta of `dispatch_http_refused_total` by reason, both classes summed: the requests that Dispatch refused `429 OVERLOADED`. | `metrics.http_refused` |
| `doc writer queued max` | count | The highest `dispatch_doc_writer_queued`: writers waiting for a document's writer gate. | `metrics.doc_writer_queued_max` |
| `settlements running / waiting max` | count | The highest `dispatch_settlements_running`, then the highest `dispatch_settlements_waiting`. | `metrics.settlements_running_max`, `metrics.settlements_waiting_max` |
| `log records dropped` | count | The delta of `dispatch_log_dropped_total`, every level summed: log records that Dispatch dropped because its log writer fell behind. | `metrics.log_dropped` |

`metrics.pools.<pool>.checkouts` holds every pool's checkouts.

### Session delivery, listener and NATS

| Column | Unit | What it shows | Source |
| --- | --- | --- | --- |
| `step` | name | The step name, with the mark `(commit rows not read)` as in the first table. | `config.step`, `events.commits_error` |
| `sessions on consumer / without one` | count | The sessions whose last registration answered `consumer`, then those whose answer named no consumer or that got none. `-` when the step wrote no delivery summary. | `sessions.delivery` |
| `delivery ms from publish p50 / p99` | ms | Delivery latency from publish, over the issue-topic receipts of primary events that carry the store time. `-` when the commit rows were not read. | `events.delivery_ms_from_publish` |
| `delivery ms from arrival p50 / p99` | ms | As in the first table. | `events.delivery_ms_from_arrival` |
| `issue-topic receipts lost` | count | Expected minus got. | `events.missing` |
| `relay frames / duplicates / redelivered` | count | The relay frames, those of a sequence already received, and those with `Envoy-Delivered` above 1. | `sessions.delivery` |
| `listener cores first / last third` | cores | The listener's cores over the first and the last third of the window's samples. | `resources.trends.listener` |
| `listener RSS MiB first / last third (max)` | MiB | Its mean RSS in each third, then its highest. `resources.trends.listener.rss_slope_mib_per_min` holds the least-squares slope. | `resources.trends.listener`, `resources.rss_mib_max.listener` |
| `NATS cores first / last third`, `NATS RSS MiB first / last third (max)` | cores, MiB | The same for `nats-server`. | `resources.trends.nats` |
| `ENVOY_NOTIFICATIONS consumers start / end (sessions registered)` | count | That stream's own `consumer_count` before the sessions register and after the load, then the sessions the step registered. `?` is a count the read did not get. A step whose end count stands more than twice those sessions above its start count fails (Run one step, above). | `sessions.stream_consumers`, `sessions.registered` |
| `JetStream consumers max (server-wide)` | count | The most JetStream consumers in a sample (`/jsz`): every consumer the server holds, the key-value buckets' watchers included. | `resources.js_consumers_max` |
| `pull requests/s all / session` | per second | The pull requests on the stream's consumers, then those on session consumers. | `resources.pull_requests_per_s`, `resources.session_pull_requests_per_s` |
| `JetStream API requests/s` | per second | The JetStream API requests (`/jsz` `api.total`). | `resources.js_api_per_s` |

### Commit-order lock

The lock probe reads once a second from 20 s after the window start to the window end. When the
window is shorter than 20 s, it starts at the window start. The lock is Dispatch's database-wide
advisory lock `0x4449535041544348` (`internal/dispatch/events/broker.go`), which orders event
commits.
It read every 20 ms before INFRA-988 measured what that cost on the instance it was measuring:
68,062 calls in one 1x hour for 2,938 s of database time, 7.3% of every statement the window ran
and about 0.82 of one of the instance's 8 cores.

| Column | Unit | What it shows | Source |
| --- | --- | --- | --- |
| `step` | name | The step name, with the mark `(1 failed read)` or `(<n> failed reads)` when the probe had failed reads. | `config.step`, `commit_order_lock.errors` |
| `time held` | percent | The share of samples in which a backend held the lock. | `commit_order_lock.held_fraction` |
| `waiters p50 / max` | count | The backends that wait for the lock, per sample. | `commit_order_lock.waiters` |
| `hold ms p50 / p90 / p99` | ms | Hold durations. One hold is a run of samples with the same holder pid and transaction start. It lasts from its first sample to the sample that ends it. A hold that is open at the last sample is not counted. The resolution is the sample interval. | `commit_order_lock.hold_ms` |
| `holds seen` | count | The holds counted for `hold ms`. | `commit_order_lock.holds_observed` |
| `what the holder was doing (share of held samples)` | text, percent | Up to four holder states, most frequent first, each with its share of held samples. A state is `<state> (<wait event type>:<wait event>)`, or `active: <query>` with the query cut to 70 characters. `idle in transaction (Client:ClientRead)` means that Postgres waits for Dispatch to send the next statement. | `commit_order_lock.holder_doing` (up to 12 entries) |

**The failed-reads mark.** `(<n> failed reads)`, or `(1 failed read)`, after the step name, in this
table, the ungranted-locks table and the transaction-id holds table, means that n of that probe's
reads (of `pg_locks`; of `pg_stat_activity` for the transaction-id hold sampler) failed: a failed
query, or a failed connect, which counts as one and leaves the probe with no sample.
`commit_order_lock.errors`, `ungranted_locks.errors` and `xid_holds.errors` count them, and
`run.log` shows the first three of each probe and their total. The probe's samples miss those
reads, so its shares are over the reads that worked, and a row with no sample reads `-`, not 0: a
probe that failed is never shown as a lock nobody held. `TABLES.md` repeats this under the table
when a row has the mark. The transaction-ids table uses the mark `(1 failed read)` for its probe
(Transaction ids, below). None of these probes feeds the committed, receipt or delivery columns, so
a failed read marks its own table and does not fail the step.

When the event-lock change removes the commit-order lock, this table reads 0 by construction. No
backend can hold or wait for a lock that Dispatch does not take. The ungranted-locks table
(Ungranted locks, below) is then the measure of lock waits.

### Delivery from sending, and live socket frames

Each dashboard stream (`--live`) follows the event feed on the stream the build under test serves,
probed before the step started (The dashboard stream, above): the dashboard live socket, or the
SSE endpoint of a Dispatch that serves no such socket. The frames, the bytes and every column here
are the same on either one.

On the live socket, each stream opens `GET /ws/live` as `viewer-<i>` and sends the frame a
dashboard tab sends for the event feed, `{"type":"subscribe","sub":"events","view":{"kind":"events"}}`,
with no resume, so it follows the feed from its head. Dispatch answers `events_start`, then one
`event` frame per event: `{"type":"event","sub":"events","id":"<n>","event":<the event's JSON>}`. Only
`event` frames count as frames; `events_start`, `heartbeat` and every other frame type are read and
not counted. The frame time is when its message arrives. Only the frames that arrive in the window
count. A frame's event id is its `id`. An `ended` frame (the subscription fell behind) is answered
with the same subscribe frame on the same socket, as a tab does. When the socket ends (Dispatch
closes each at a random 30-60 min age with 4001, and at shutdown with 1012), or its subscription is
refused or ends before its `events_start`, the socket is dialed again a second later. Each socket
offers permessage-deflate, as a browser does. `live_bytes` is the bytes of every message the
sockets read, after decompression.

Against a build that serves no `/ws/live` (The dashboard stream, above), each stream is instead
`GET /api/v1/events` as `viewer-<i>`, with `Accept: text/event-stream`, asked again a second after
the stream ends. Dispatch writes each event there as `id: <n>`, `event: <type>` and `data: <the
event's JSON>`, closed by a blank line; a frame counts on that blank line, and `: open` and
`: heartbeat` comments do not. The frame time is when the blank line arrives, and a frame's event
id is its data's `id`, else its `id:` field. `live_bytes` is then the bytes of every stream read.
The columns below are the same for either stream; `config.dashboard` names which one ran.

| Column | Unit | What it shows | Source |
| --- | --- | --- | --- |
| `step` | name | The step name, with the mark `(commit rows not read)` when the run's commit rows could not be read (Events, delivery and requests, above). | `config.step`, `events.commits_error` |
| `NATS delivery ms from sent p50 / p99` | ms | Delivery latency from sent (Delivery latency, above), over every issue-topic receipt of a primary event. `-` when the commit rows were not read. | `events.delivery_ms_from_sent` |
| `live frame ms from created_at p50 / p99` | ms | The frame time minus the `created_at` of the frame's event, over every frame with a `created_at` that a reconnect did not replay (The restart scenario, above). | `live.live_frame_ms_from_created_at` |
| `live frame ms from write response p50 / p99` | ms | The frame time minus the time when the client read the write's response. Only the frame of a primary event counts, and not a replayed one. Its write must be in the window, have a 2xx status and be committed. A write with no complete response has no response time, so its frames do not count. `-` when the commit rows were not read. | `live.live_frame_ms_from_write_response` |
| `live frames` | count | The event frames of all dashboard streams that arrived in the window, replayed ones included. | `live.live_frames` |
| `live order violations` | count | The frames whose event id is not more than the event id of the previous frame on the same connection. The check starts again on each new connection. A value above 0 means that a stream sent events out of id order. | `live.live_order_violations` |
| `transport` | name | The dashboard stream the step's streams ran on: `live` (`GET /ws/live`) or `sse` (`GET /api/v1/events`). The column is there only when a step used something other than `live`. A step whose `summary.json` has no `config.dashboard` is read from the older `live.transport` (`sse` there is `sse` here, `ws` and `none` are `live`), and one with neither field, from a run before either, reads `live`. | `config.dashboard`, else `live.transport` |

### Ungranted locks

The ungranted-lock sampler reads `pg_locks` once a second, from the same start to the same end as the
lock probe (Commit-order lock, above). It reads over a direct Postgres connection, not through the
proxy. Each sample lists every heavyweight lock that a backend waits for (`granted` is false). The
sampler groups these waits by lock type, target and mode.

The target names the lock:

- `commit_order_lock`: Dispatch's commit-order advisory lock (Commit-order lock, above).
- `notify_commit_lock`: the commit lock of Postgres's `NOTIFY`. It is the `object` lock on database
  0 that `PreCommit_Notify` takes.
- A relation name, for a `relation` or `tuple` lock. For a relation in another database, `loadgen`
  reads the name after the step, with one short connection to that database. When that read
  fails, the target is `<database>:<oid>`.
- `row_wait`, for a `transactionid` lock: a wait for a row that another transaction locked.
- `<classid>:<objid>`, for another advisory lock.
- The ids of the lock, joined by `:`, for any other lock.

For each wait, the sampler records the waiter's statement and the statement of its first blocker.
The first blocker is the backend with the lowest pid that holds the same lock, granted, in the same
`pg_locks` read. For a relation lock, that holder can hold a mode that does not conflict with the
wait. Each statement is the `query` of `pg_stat_activity`, cut to 80 characters.

The sampler reads once a second, as the lock probe now does, because each read costs Postgres CPU
on the box it measures. Read every 20 ms with about 45 waiters at 1x, one read took 75 to 180 ms
of a Postgres backend, and 1x committed 0.29 to 0.82 events/s, against 1.63 to 1.81 without the
sampler, on the same build and seed (2026-10-27). The lock probe kept its own 20 ms until
INFRA-988 measured the same effect on it (Commit-order lock, above). It never calls
`pg_blocking_pids`, which takes exclusive access to Postgres's lock manager.

| Column | Unit | What it shows | Source |
| --- | --- | --- | --- |
| `step` | name | The step name, with the mark `(1 failed read)` or `(<n> failed reads)` when the sampler had failed reads (Commit-order lock, above). | `config.step`, `ungranted_locks.errors` |
| `samples with an ungranted lock` | percent | The share of samples that saw at least one ungranted lock. | `ungranted_locks.share_of_samples_with_any_ungranted` |
| `locks waited for: type target mode, samples with a waiter, waiters p50 / max` | text, percent, count | Up to four groups. The group with a waiter in the most samples comes first. Each group shows its lock type, target and mode. Then it shows the share of samples with at least one waiter in the group. Then it shows the waiters per sample, p50 / max. A sample with no waiter in the group counts as 0. | `ungranted_locks.groups[]`: `locktype`, `target`, `mode`, `share_of_samples_with_waiter`, `waiters_p50`, `waiters_max` |
| `top waiter query → first blocker query (count), per lock` | text, count | One entry for each group of the column before, in the same order. The entry is the most frequent pair of waiter statement and first-blocker statement, then the number of waits with that pair. `(none)` is an empty statement: the sampler found no blocker, or the backend had no statement text. | `ungranted_locks.groups[].top_pairs[0]`: `waiter_query`, `blocker_query`, `count` |

`ungranted_locks.samples` is the number of samples and `ungranted_locks.errors` the failed reads.
`groups` holds every group, and `top_pairs` holds up to 3 pairs per group, most frequent first. A
step whose sampler took no sample has `-` in every cell.

### Transaction ids

| Column | Unit | What it shows | Source |
| --- | --- | --- | --- |
| `step` | name | The step name, with the mark `(1 failed read)` when the transaction-id probe's connect or one of its two reads failed (Commit-order lock, above). | `config.step`, `resources.xid_read_error` |
| `transaction ids per s` | transaction ids per second | The transaction ids that Postgres assigned per second in the window, in all databases of the server. The transaction-id probe reads the next transaction id (`pg_snapshot_xmax(pg_current_snapshot())`) at the window start and at the window end. It divides the difference by the seconds between the two reads. The probe assigns no transaction id itself. `-` with the mark when a read failed (`resources.xid_read_error` holds the error, and `run.log` shows it); `-` alone when `resources` is null. | `resources.xids_per_s` |

### Transaction-id holds

The transaction-id hold sampler reads `pg_stat_activity` every `--xact-interval` (10 ms by default)
from the window start to the window end, over a direct Postgres connection, not through the proxy.
Each read lists the client backends of database `dispatch` that are in a transaction (`xact_start`
set), the sampler's own backend excluded: the pid, `xact_start`, whether `backend_xid` is set, the
state and the first 80 characters of the statement. It reads no `pg_locks`. `--xact-interval 0`
turns the sampler off, for a control step against a step with it on; the row then reads `off`.

One transaction is one pid and `xact_start`. It ends at the first read that does not show it. A
transaction counts when a read showed it with a transaction id (`backend_xid` set) and it ended in
the window: one still open at the last read has no known end and is not counted. A transaction
gets its id at its first write and keeps it to its end, so the hold leaves out the reads before the
first write, which `transaction ms` and the idle time without an id include.

A read sees a transaction only while it is open. A hold shorter than the interval is seen with a
chance of about its length over the interval, so the sampler misses many short holds:
`xid holders / committed events` falls as holds shorten, and the percentiles are over the holds
that a read saw.

| Column | Unit | What it shows | Source |
| --- | --- | --- | --- |
| `step` | name | The step name, with the mark `(<n> failed reads)` when the sampler had failed reads (Commit-order lock, above). | `config.step`, `xid_holds.errors` |
| `interval ms (samples/s)` | ms, reads per second | The interval, then the reads per second that the sampler made: the reads minus one, divided by the seconds from the first read to the last. Below 1,000 / interval, slow reads made it skip slots (`pgpoll.go`). `off` when `--xact-interval 0` turned the sampler off. | `xid_holds.interval_ms`, `xid_holds.samples_per_s` |
| `xid holders / committed events` | count | The transactions counted (above), then the committed writes of the window. | `xid_holds.xid_holders`, `xid_holds.committed_events` (`events.committed`) |
| `xid hold ms` | ms, p50 / p99 / max | From the transaction's first read with a transaction id to its last, plus one interval. A hold that one read saw is one interval. | `xid_holds.xid_hold_ms` |
| `transaction ms` | ms, p50 / p99 / max | From `xact_start` to the transaction's last read. | `xid_holds.xact_ms` |
| `idle in transaction with xid ms` | ms, p50 / p99 / max | The transaction's reads in state `idle in transaction` with a transaction id, times the interval: Postgres waited for Dispatch's next statement while the transaction held its id. | `xid_holds.idle_in_xact_with_xid_ms` |
| `idle in transaction without xid ms` | ms, p50 / p99 / max | The same, without a transaction id: before the transaction's first write. | `xid_holds.idle_in_xact_without_xid_ms` |
| `longest xid holders: hold ms, last statement` | ms, text | The five longest holds, longest first, each with the transaction's statement at its last read, whitespace collapsed. `(none)` is an empty statement. | `xid_holds.longest_xid_holders[]`: `xid_hold_ms`, `xact_ms`, `last_query` |

Each value of the four ms columns is one transaction counted. `xid_holds.samples` is the number of
reads and `xid_holds.errors` the failed reads; each statistic also has its p90. A step whose
sampler made no read has `-` in every cell. A `summary.json` written by a `loadgen` without the
sampler has `xid_holds` null, and its row is all `-`.

### Live reconnects

The reconnects of the resuming live sockets (`--live-resume`, The restart scenario, above) whose
dial started in the window. There is one row per step for `all` reconnects, then one per kind that
occurred: `last_id` (`since` the last event id received), `stale` (`since = max(id) − 12600`, at the
restart) and `no_id` (no resume). A step without `--live-resume` has one row of `-`. "Per
reconnect" columns hold one value for each reconnect, a reconnect that replayed nothing as 0.

| Column | Unit | What it shows | Source |
| --- | --- | --- | --- |
| `step` | name | The step name. | `config.step` |
| `kind` | name | `all`, or the kind of reconnect. | the keys of `live_reconnects.groups` |
| `reconnects (complete)` | count | The reconnects, then those whose `events_start` said `replay_complete: true`. | `.reconnects`, `.complete` |
| `after restart` | count | The reconnects whose dial started after `stack.sh restart-dispatch` began. | `.after_restart` |
| `failed attempts` | count | The attempts before these reconnects whose dial was refused, or whose subscription Dispatch would not start (Dispatch down or starting). | `.failed_attempts` |
| `gap s p50 / max` | s | From the end of the previous socket to the reconnect's `events_start` frame: how long the socket had no feed. | `.gap_ms` |
| `events_start ms p50 / max` | ms | From the reconnect's dial start to its `events_start` frame. | `.start_ms` |
| `replayed frames per reconnect p50 / max` | count | The frames whose event id is at or below the event log's `max(id)` read just before the dial. | `.replay_frames` |
| `replayed KiB per reconnect p50 / max` | KiB | The bytes of those frames' messages. | `.replay_bytes` |
| `replayed KiB total` | KiB | The bytes of every replayed frame. | `.replay_bytes_total` |
| `replay ms p50 / max` | ms | From the dial start to the last replayed frame, over the reconnects that replayed a frame. | `.replay_ms` |
| `refetches` | count | The reconnects whose subscription did not replay in full and that made the refetch. | `.refetches` |
| `refetch requests (failures)` | count | The refetch's GETs, each dashboard route once per refetch, then those with a status outside 2xx or a transport error. | `.refetch_requests`, `.refetch_failures` |
| `refetch KiB` | KiB | The response bodies of the refetch's GETs. | `.refetch_bytes` |
| `refetch ms p50 / p99` | ms | Each refetch GET from arrival to the end of its response body. | `.refetch_ms` |

`live_reconnects` also holds `stale_sockets` and `refetch_routes`, and each group holds
`replay_frames_total`. Every value of each reconnect is in `reconnects.json`.

### Restart

The restart of `--restart-at` (The restart scenario, above). A step without it has one row of `-`.

| Column | Unit | What it shows | Source |
| --- | --- | --- | --- |
| `step` | name | The step name. | `config.step` |
| `restart at s` | s | `--restart-at`: when into the window the restart was due. | `restart.at_s` |
| `restart s (stop to /healthz)` | s | From the start of `stack.sh restart-dispatch` (it stops Dispatch at once) to its end, when the new Dispatch reported `/healthz` `ok` and `nats` or the restart failed. | `restart.duration_s` (`restart.at`, `restart.done`) |
| `pid old → new` | pid | Dispatch's pid before and after. | `restart.old_pid`, `restart.new_pid` |
| `Dispatch CPU-s in 60 s` | CPU-seconds | Dispatch's CPU from the restart's start to 60 s after it: the old process's shutdown, the new one's start and its load, the old pid's ticks up to its exit plus the new pid's. The sampler's cumulative ticks are interpolated linearly at each end. `-` when the samples do not reach 60 s after the restart. | `restart.dispatch_cpu_s_60s` |
| `Dispatch CPU-s per 5 s` | CPU-seconds | The same per 5 s from the restart's start, up to the last 5 s the samples cover. | `restart.dispatch_cpu_s_per_5s` |
| `Postgres CPU-s in 60 s` | CPU-seconds | The stack's Postgres CPU (Resources, above) over the same 60 s. | `restart.postgres_cpu_s_60s` |
| `Postgres CPU-s per 5 s` | CPU-seconds | The same per 5 s. | `restart.postgres_cpu_s_per_5s` |
| `error` | text | Why the restart failed, when it did. | `restart.error` |

### Comment mentions

The comment writes (`comment`, `anchored`, `reply`) of `--mention-frac` (The restart scenario,
above), split by whether they mention sessions. A step without it has one row of `-`. Each cell is
the write latency p50 / p99 of the 2xx writes (from arrival to the end of the response body, as in
Write latency by kind), then (2xx / offered). `-` when there was no such write.

| Column | Unit | What it shows | Source |
| --- | --- | --- | --- |
| `step` | name | The step name. | `config.step` |
| `mention share / sessions per comment` | percent, count | `--mention-frac` and `--mentions`. | `comment_mentions.mention_frac`, `.mentions_per_comment` |
| `window with mentions` | ms, then count | The comment writes scheduled in the window that mention sessions. | `comment_mentions.window.with_mentions`: `write_ms`, `ok_2xx`, `offered` |
| `window without mentions` | ms, then count | Those that mention none. | `comment_mentions.window.without_mentions` |
| `after restart with mentions` | ms, then count | The comment writes sent from the restart's start to 60 s after it that mention sessions. `-` without `--restart-at`. | `comment_mentions.after_restart_60s.with_mentions` |
| `after restart without mentions` | ms, then count | Those that mention none. | `comment_mentions.after_restart_60s.without_mentions` |

### Editors

The browser editors (Editors, above). A step without editors, and a `summary.json` from before
them, has no `editors` (null), and its cells are `-`. Updates, latencies and markers count the
updates scheduled in the window; connects, connect failures and closes count the whole step,
warm-up and grace included.

| Column | Unit | What it shows | Source |
| --- | --- | --- | --- |
| `step` | name | The step name. | `config.step` |
| `editors on documents (with one editor)` | count | The editors, the documents they edit, then how many of those documents have one editor. A note under the table names those documents per step. | `editors.editors`, `editors.docs`, `editors.single_editor_docs` |
| `updates/s target / sent` | updates per second | Editors × `--editor-rate`, then the updates sent in the window divided by the window. | `editors.target_per_s`, `editors.sent_per_s` |
| `updates sent / acknowledged / refused` | count | The updates sent, then those the room answered with SyncStatus 1, then with 0. The rest had no answer by the end of the grace. | `editors.sent`, `editors.acknowledged`, `editors.refused` |
| `updates not sent` | count | The updates scheduled in the window that were not sent, then the count per reason: `disconnected` (the editor was not connected and synced), `no paragraph` (its copy held no paragraph it may edit) or `write failed` (the socket refused the frame). | `editors.not_sent` |
| `relay ms p50 / p99` | ms | Relay latency over every receipt (Editors, above). | `editors.relay_ms` |
| `durable ms p50 / p99 (found / markers)` | ms, then count | Durable latency, ±10 ms, then the markers found and the markers sent. `-` when the probe could not connect or read the heads; a note names why. | `editors.durable_ms`, `editors.markers_found`, `editors.markers`, `editors.durable_note` |
| `connects / connect failures` | count | The connections opened, then the connection attempts that failed, with the count per reason: `http <status>` for a refused upgrade, `dial` for any other failure. | `editors.connects`, `editors.connect_failures` |
| `closes by code` | count | The connections the room ended, per WebSocket close code (`1006`: no close frame), most first; `read error` and `unreadable frame` for the other ends. `0` when the room ended none. | `editors.closes` |

`editors` also holds `readonly_connections` (the room admitted the editor read-only, so it
refused its updates) and `auth_denied` (the room refused the token frame).

### Document rooms

Dispatch's document rooms' database work. Every step after this table was added has `rooms`; a
`summary.json` from before it has none, and its cells are `-`. A note under the table says why a
step has no value for a column.

**Round trips.** The latency proxy reads the Postgres wire protocol of each client connection
(`pgwire.go`), and `loadgen run` reads its counts (`GET /stats` on `ports.proxy_stats`) at the
window's start and at its end; the columns are the differences.

- The parser follows the startup (an SSLRequest or GSSENCRequest first, which the server refuses
  with one byte: the harness DSN is `sslmode=disable`), then the typed frames. It maps every
  prepared statement's name, the unnamed one included, to its SQL from the `Parse` frames.
- A **round trip** is each `Sync`, each simple `Query` and each function call: each is what a
  client waits on, and Postgres answers each with one `ReadyForQuery`. A `Flush` is one too when a
  frame since the last round trip awaits an answer. pgx v5.11 sends no `Flush`: only
  `pgconn.Pipeline.SendFlushRequest` does, and neither pgx nor Dispatch calls it; `flush` in
  `rooms.round_trips` counts them. The startup's `ReadyForQuery` is no round trip.
- A round trip is **room work** when one of its statements (the SQL of a `Parse`, the statement a
  `Bind` names, or a `Query`'s text), matched case-insensitively, names `doc_updates`,
  `doc_checkpoints`, `doc_pending_authors` or `doc_settlements_pending`, or takes, tries or frees
  the document's advisory lock as Dispatch writes it: `pg_advisory_(xact_)lock(hashtext($n))`,
  `pg_try_advisory_lock(hashtext($n))`, `pg_advisory_unlock(hashtext($n))`. A lock on
  `hashtext` of a literal (`'issue-rank:' || $1`) or on two keys is not a room's. The match is on
  the SQL text, so it counts the same on any build.
- The proxy counts every connection through it: Dispatch's, and no other, since `loadgen`'s
  samplers reach Postgres directly. A connection whose stream the parser cannot follow (a frame it
  cannot read, an encrypted stream, or a parser 4,096 chunks behind the relay) is not counted from
  then on; `unparsed_connections` counts them, and a note names the step.
- The two readings are some milliseconds after the window's start and end, `interval_s` apart.
- `-` with a note when Dispatch reaches Postgres directly (`LOADTEST_PG_DIRECT=1`), when
  `stack.json` names no `proxy_stats`, when the proxy serves no `/stats` (one started from an
  older `loadgen`), or under `-allow-foreign`. `proxy_stats` is no endpoint flag: a foreign run
  takes nothing from `stack.json`, so it reads no proxy's counts, and the rule that a foreign run
  gives every endpoint flag does not cover it.

**Connections held by rooms.** In a step with editors only, a sampler reads every 100 ms, from the
window's start to its end, over its own direct connection (`loadgen-room-sampler`), the backends
of database `dispatch` that hold or wait for a single-key advisory lock (`pg_locks`,
`locktype = 'advisory'`, `objsubid = 1`) other than the events commit-order lock
`0x4449535041544348` (`internal/dispatch/events/broker.go`), together with the backends that are
not idle and whose statement names `doc_updates`. `loadgen`'s own backends are left out. A step
without editors runs no such sampler, so its load is the one the other tables measured before the
sampler existed: each read of `pg_locks` costs Postgres CPU (Ungranted locks, above). Its failed
reads, a failed connect counting as one, mark the row `(<n> failed reads)` as the other probes'
failed reads do (Commit-order lock, above); `rooms.connections.errors` counts them, and `run.log`
shows the first three and their total.

**Batches.** `loadgen run` reads Dispatch's `dispatch_rooms` from the profiler's `/debug/vars` at
the window's start and end. A build that serves no `dispatch_rooms` reads `not served by this
build`, with the profiler's answer when it answered an error; the cell shows it on one line, its
white space collapsed and `|` escaped.

**Whole markdown per version.** At the window's start and end, over a direct
connection, `loadgen run` reads `pg_total_relation_size('artifact_versions')` (heap, TOAST and
indexes) and the table's rows. The proxy times each round trip that runs a statement matching
`insert into artifact_versions`: from its `Sync` or `Query` reaching Postgres (after the proxy's
delay) to Postgres's `ReadyForQuery` reaching the proxy, so it is Postgres's time for the insert
and its triggers, plus a loopback hop, without the added round trip. A round trip that only
prepares the insert is not timed.

| Column | Unit | What it shows | Source |
| --- | --- | --- | --- |
| `step` | name | The step name, with the mark `(<n> failed reads)` when the room sampler had failed reads. | `config.step`, `rooms.connections.errors` |
| `round trips room / all` | count | The room-work round trips, then all round trips, in the window. | `rooms.round_trips.room`, `.all` |
| `room round trips per update` | round trips | Room-work round trips divided by the editor updates sent in the window. The numerator includes room work that is not the editors' (a REST edit's write to a room, a settlement, a room's load). `-` without editors. | `rooms.round_trips.room_per_update` |
| `connections held by rooms p50 / p99 / max` | count | The backends counted per sample. | `rooms.connections.held` |
| `shared-pool share` | percent | Over every sample, the counted backends whose pool is not `dispatch-room-appends`, `dispatch-rooms` or `dispatch-compaction`, divided by all counted backends. This tree's Dispatch sets `application_name` to the bare pool name for these pools. The sampler uses the part after the last `/` to also accept the `DATABASE_URL` name prefix from #2402's server change (for example, `<name>/dispatch-rooms`). A build whose room appends use the shared pool reads 100%. | `rooms.connections.shared_pool_share` |
| `append batches / updates / round trips` | count | `dispatch_rooms`' `append_batches`, `appended_updates` and `append_round_trips` in the window. | `rooms.batches` |
| `batch sizes (updates: batches)` | count | `dispatch_rooms`' `batch_sizes` in the window: for each bucket of updates per batch that holds a batch, its batches. | `rooms.batches.batch_sizes` |
| `artifact_versions KiB/s` | KiB per second | The growth of `artifact_versions` divided by the seconds between the two reads. Postgres grows a relation by 8 KiB pages, so the growth is exact to a few pages per relation. | `rooms.versions.bytes_per_s` |
| `versions written` | count | The rows `artifact_versions` gained. | `rooms.versions.written` |
| `version insert ms p50 / p99 (count, total ms)` | ms, then count and ms | The timed version inserts: p50 / p99 over those the proxy's ring of the latest 16,384 still held (`insert_samples_missing` counts the rest), then their count and their time in all, which are exact. | `rooms.versions.insert_ms`, `.insert_count`, `.insert_total_ms` |

### Requests by route

There is one row per route and one column per step.

| Column | Unit | What it shows | Source |
| --- | --- | --- | --- |
| `route` | name | The route name, `<caller> GET <path template>`; under `-source replay`, `<method> <pattern> [<kind>]`. | the keys of `requests.routes` |
| `<step name>` | ms, then count | Request latency p50 / p99 of the route in that step, then (failures / count). A failure is a status outside 2xx or a transport error, an answer the action expected (`tolerated`) apart. The count is the sent requests of the route. When some failures carried a refusal code, the codes and their counts follow, as `(10/100; OVERLOADED 8, REQUEST_TIMEOUT 2)`. `-` when the step sent no request on the route. | `requests.routes.<route>.latency_ms`, `.failures`, `.count`, `.refusals` |

### Recovery

The recovery after the `--schedule`'s last drop (Load schedule and recovery, above).

| Column | Unit | What it shows | Source |
| --- | --- | --- | --- |
| `step` | name | The step name, with the mark `(commit rows not read)` when the step has a recovery and the run's commit rows could not be read (Events, delivery and requests, above). | `config.step`, `events.commits_error` |
| `schedule` | text | The schedule, each duration in seconds. `-` without one. | `recovery.schedule`, `config.schedule` |
| `drop s into the window (factor before -> after)` | s, then factors | The start of the last segment with a lower factor than the preceding segment, in seconds after the window start. Then the factors on either side of the drop. `-` without a drop. | `recovery.drop_s`, `.factor_before`, `.factor_after` |
| `reference p99 ms (source)` | ms, then text | The reference request p99 from `-recovery-ref-p99` or from the last three recovery windows (`last 3 windows`). `-` before the source when those windows hold no request. | `recovery.ref_p99_ms`, `.ref_source` |
| `recovery s` | s | The time from the drop to the start of the first window from which every window is recovered. `not recovered` when the last window is not. `-` when there were no whole recovery windows or the commit rows were not read. | `recovery.recovery_seconds` |

### Recovery windows

There is one row per whole 10 s window from the drop to the end of that segment. A step without
any recovery windows has one row of `-` after the step name.

| Column | Unit | What it shows | Source |
| --- | --- | --- | --- |
| `step` | name | The step name, with the mark `(commit rows not read)` when the step has a recovery and the run's commit rows could not be read. | `config.step`, `events.commits_error` |
| `s after the drop` | s | The start and end of the window, in seconds after the drop. The window ends at or before the end of the segment that starts at the drop. | `recovery.windows[].start_s`, `recovery.window_s` |
| `req success` | percent | The share of the requests that started in the window that got a 2xx status. `-` with no request. | `.requests_2xx` ÷ `.requests` |
| `events committed / offered` | count | The writes scheduled in the window that committed, then those offered. Committed is `-` when the commit rows were not read. | `.committed`, `.offered` |
| `req p99 ms` | ms | The p99 latency of the requests that started in the window, failures included. `-` with no request. | `.req_ms.p99` |
| `recovered` | yes or no | Whether the window met every criterion. `-` when the commit rows were not read. | `.recovered` |

### Replay

One row per step that replayed (`-source replay`); the table is absent otherwise.

| Column | Unit | What it shows | Source |
| --- | --- | --- | --- |
| `F`, `rho`, `U` | factor, count, share | The rate factor, the read actions per write, the upload share. | `replay.inputs.rate_factor`, `.reads_per_write`, `.upload_share` |
| `window s` | s | The window between the two `/proc` reads. | `replay.window_s` |
| `Dispatch CPU s` | CPU-seconds | Dispatch's CPU over the window. | `replay.dispatch_cpu_s` |
| `cores at full rate` | cores | CPU-seconds / window / F. | `replay.cores_full_rate` |
| `idle-corrected` | cores | The same with the idle cores before the window taken off. | `replay.cores_full_rate_idle_corrected` |
| `saturated` | yes (reasons) or no | The saturation rule (The replay, above). | `replay.saturated`, `.saturated_reasons` |
| `writes sent / planned`, `failures` | count | Over every write kind. | `replay.writes` |
| `substitutes quote / edit` | count | Substituted anchor quotes and version contents. | `replay.substitutes` |

## The guard

`loadgen run`, `loadgen seed` and the reference commands (`seed-refs`, `refs-shape`, `refs-fetch`)
read every endpoint and token from `stack.json`. Never point them at the pod's live listener
(`127.0.0.1:9020`) or at production. A step writes comments and document versions at the rate it
is given. The guard stops a mistaken target before the first write:

1. An endpoint flag (`-url`, `-listener`, `-nats`, `-nats-mon`, `-pprof`, `-metrics`, `-pg`,
   `-token-file`, `-listener-token-file`) that differs from `stack.json` is refused before any
   connection, unless `-allow-foreign` is given; a token file differs when the token it holds
   does. The refusal names the flag and `-allow-foreign`. Under `-allow-foreign`, every one of
   these flags but `-metrics` is required, and the first one left empty is refused by name before
   any connection; so is a URL flag whose value is not a URL with a scheme and a host as Go's
   `net/url` reads it (for `-nats`, a comma-separated list of servers, each naming a host), and a
   `-pg` that does not start with `postgres://` or `postgresql://` (case-sensitive, as pgx checks
   it) or that pgx's own parser (`pgconn.ParseConfig`) refuses. Each is refused by its name and
   the reason alone, never the value or pgx's error, since an error that printed the value would
   print its credentials. `-metrics` is the base URL the sampler uses to request #2402's `/metrics`.
   Under `-allow-foreign` without it, the sampler scrapes no metrics, never the local stack's.
2. No credential is taken on the command line, where every user of the machine reads every
   argument of every process (`/proc/<pid>/cmdline`, `ps -eo args`) for as long as it runs, here
   and on any machine an `ssh` carries the command to. Each comes from a file of mode 600 that the
   caller writes: the guard's `-token-file`, `-listener-token-file` and `-pg-file`,
   `loop-seed-check`'s, `loop-seed-export`'s, `pg-statements`' and `pg-size`'s `-pg-file`,
   `seed-finish`'s `-pg-file` and `-token-file`, and `stub-embed`'s `-key-file`. `-token`,
   `-listener-token` and `stub-embed`'s `-key` are removed: given a value, empty or not, each is
   refused right after the flags are parsed, before the command checks, reads or opens anything
   else, naming its file form, and the refusal holds nothing of the value.
   So is one given after a positional argument or `--`, where the flag package stops reading flags.
   A `-h`, or a parse error beside one (an unknown flag, a bad number, one of these flags given no value at all),
   is handled as each command handles its own flag errors,
   and prints nothing of the value either: these flags never fail their own parse, and the usage shows none of their values.
   `-pg` still takes a URL that sets no password, as the local
   stack's own does. Every `-pg` the command line gives is judged, not the last alone, and after
   a positional argument or `--` too, and as text, before anything reads a file it names: one
   that sets a password where pgx reads one (a `postgres://` URL's userinfo, which pgx ends at the
   first `@` before any `/`, or a `password` or `sslpassword` key of a keyword list or of a URL's
   query, percent-encoded or not) is refused the same way, naming `-pg-file`. The other URL flags
   are not judged: no caller puts a user or a password in one, so a check of them guards against
   nothing anyone has seen. One reader serves every credential (`readCredentials`), so
   each reads the same way: the file's content, with its trailing white space trimmed, is the
   value, so a file written with a final newline carries the credential itself. The file form
   satisfies `-allow-foreign`.
   A `-pg` given with `-pg-file` too is refused, naming the two flags; a file that cannot be read,
   or that holds nothing, is refused by the flag and the path, before any connection. `vm.sh`
   writes every credential file on the machine its command runs on (Running on the deployment,
   below) and `cluster.sh` writes them in the runner for the one job that reads them (Running on
   a cluster copy, below); the local stack's commands read the tokens from `stack.json` and give
   `-pg` a URL with no password.
3. Before its first write, `loadgen` checks:
   - NATS `/varz` `server_name` is the stack name.
   - Dispatch answers `GET /api/v1/projects` with the stack's random agent token.
   - The listener answers `/v1/sessions` with the stack's random API token, and refuses a random
     other token.

   A failed check exits before any write, and names the check.

The pod's live listener and production Dispatch hold other tokens, so a mistaken target fails the
check.

`-allow-foreign` is for a stack that is not local, such as the cluster load test's copy.
With it, every endpoint and token comes from its flag or its file, and none from `stack.json`. A flag that fell
back to the local stack would have a run write to the remote Dispatch while it counted commits in
the local database or profiled the local Dispatch, with no error.
Give `-nats-server-name` to keep the NATS check. The sampler gets no pids. `meta.json` records
`allow_foreign`, and `pg_direct` false.

## Differences from production

- **Two vCPUs, shared.** Postgres, the proxy, NATS, the listener, Dispatch and `loadgen` share the
  2 CPUs. Production Dispatch has 16 CPUs and a 16-vCPU database instance (root report). So the
  load at which Dispatch fails here is lower than in production. The mechanism is what carries
  over.
- **gVisor.** Every syscall costs more in the sandbox. In the root report, `Syscall6` was 16-61% of
  Dispatch's CPU samples. INFERENCE: Dispatch's CPU per operation here is higher than in
  production, if the production node is not gVisor.
- **The database.** Local Postgres 16.2 with pgvector, from the `pgserver` wheel, with the settings
  above. Dispatch reaches it through the latency proxy at `-rtt 1ms`, which adds about 4 ms per
  round trip, not 1 ms. `LOADTEST_PG_DIRECT=1` removes the proxy.
- **Postgres 16, not 18.** The harness runs PostgreSQL 16.2 (the `pgserver` wheel), while
  production Dispatch runs PostgreSQL 18 since 2026-10-28 (`gcp:Dispatch`'s default database
  version is `POSTGRES_18`). So the harness compares a fix's before and after on one version, and
  absolute numbers on 18 come from the cluster load test.
- **Header identity.** A person's request names the person in `X-Dispatch-User`. Each such request
  also writes a `people` row. Production uses cookie identity. Agents use the shared bearer token
  and a session actor.
- **No embeddings.** Dispatch gets no AWS credentials or region. Meaning search is unavailable, and
  search falls back to keyword.
- **A smaller dataset.** 1,000 issues, and an event log of the 10,004 events of the issue and
  comment seed plus one per reference target version and source document, at the start of each
  step (`stack.sh seed --min-events N` raises it to N rows, the extra ones cloned comment events).
  A replay step starts on LINUX's 1,047 issues at their real sizes (The replay, above).
- **Browser documents in editor steps only.** A step with `--editors` opens document websockets
  and types into specs (Editors, above); the others open none. The browser share of the route mix
  is plain GETs. The live sockets subscribe to the event feed alone (no delivery or agent views)
  and time each event frame; with `--live-resume` they also reconnect and refetch as the dashboard
  does (The restart scenario, above), but hold no query cache: the refetch is the route mix's
  dashboard routes, not the queries a real tab holds.
- **One listener, sessions on their own relay.** The sessions receive nothing over core NATS, as
  the pi plugin receives nothing there: each registers with port 0 and asks for consumer
  delivery (Consumer delivery, above), and the one listener relays every session's consumer to
  it. A mention's send reaches a session the same way, as a frame of that relay stored on its
  agent subject.
- **One process each.** One Dispatch process, one NATS server and one listener, all on
  `127.0.0.1`. Dispatch's `GOMAXPROCS` is `LOADTEST_GOMAXPROCS`, by default the server list's CPU
  count when `LOADTEST_SERVER_CPUS` is set and nproc otherwise; production's was 16.

## Differences from the root report

Compare the right rows:

- 0.25x and 0.5x run 100 and 200 sessions (the spec's definition). The report ran 350 and 367.
- Every step starts from the seed. The report's database grew across steps, which it ran in the
  order 1x, 2x, 5x, controls, 10x, 1x-rerun, 0.25x, 0.5x.
- Delivery is reported from arrival and from commit (the spec's columns), and from sent. The report
  had "after commit response" and "after event created_at".
- Committed writes come from the database. The report counted 2xx responses.
- The default event mix is production's (`production-2026-10-26`), which adds replies and uploads.
  `--event-mix report-2026-10-27` runs the report's mix. Compare that row with the report's
  `step-1x-rerun`.
- The CPU profile covers the whole window. The report took 30 s.
- The goroutine dump and the heap profile come at the end of the window, outside the CPU profile.
  The report took the dump inside the profile (its bias 6).
- The lock probe runs from 20 s into the window to its end. The report sampled for 60 s.
- Postgres CPU counts only the stack's postmaster, its children and its exited children. The
  report summed every process named `postgres` on the box.
- The request generator caps at 25,000 requests in flight. The report capped at 4,000.
- Dispatch is built from this checkout. The report built a branch with a patched pool size, which
  main now has (`sharedPoolSize = 64`).

## Running on a cluster copy

`cluster/cluster.sh` runs this load on a full-size copy of Dispatch in a Kubernetes namespace
([INFRA-598](dispatch://INFRA-598)). It runs from a Legion worker pod. The copy is Postgres at the
Cloud SQL tier's size, Dispatch with production's 16 CPUs and the memory `up --dispatch-memory`
gives it (default `32Gi`), the Envoy listener, a three-pod NATS JetStream hub, and a runner pod in
which `loadgen` runs. Every pod of the copy carries the label `dispatch-loadtest/run=<run id>`. The
copy holds the harness's synthetic seed and, for the replay, INFRA-639's seed of LINUX (The replay
on the copy, below). It takes no production credential: every token and password is random and
made for the run.

Every pod of the copy (each Deployment's and StatefulSet's pod template, and the bare runner pod)
also carries the label `theorem.dev/omp-session=<session>`, the session that ran `up`, so the
compute spend accounting (`agent_spend`) charges the copy's cost to that session. The session is
the first of `OMP_SESSION_ID`, `DISPATCH_SESSION_ID` and `PI_SESSION_ID` that is set and not
empty, the order this repository's builds Jobs take for theirs. `up` records it in `state.json`
(`session`), and every render of a manifest takes it from there, so the pods a later command of
the run makes (`db-size`'s Postgres, `redeploy`'s Dispatch) carry the session that ran `up`,
whoever runs them. `up` refuses, before it creates anything, a value that is not a Kubernetes
label value (at most 63 characters: letters, digits, `-`, `_` and `.`, beginning and ending with
a letter or digit), naming the variable. With none of the three set (a person running
`cluster.sh` by hand), `up` says so in one note, `state.json` records `session` null, and no pod
carries the label.

#2402's server change serves `/metrics` at `DISPATCH_METRICS_ADDR` (`:6062`, the Service
`dispatch-metrics`). The copy passes that address as `-metrics` to its `loadgen` commands. On a
build with that change, each step's `samples.json` and tables carry the per-pool and admission
series (admitted units in flight, queues, and the request pool's in-use and waiting connections).
This tree's Dispatch does not serve that endpoint. The harness records each scrape as a failed
read, so those metric columns stay empty.

### Prerequisites

- **A namespace.** `--namespace` names it on every subcommand. There is no default: a Legion pod's
  own namespace is `builds`. Every `kubectl` call names the namespace.
- **These rights in the namespace.** Check each row with `kubectl -n <ns> auth can-i <verb>
  <resource>`:

  | Resource | Verbs | What `cluster.sh` does with it |
  | --- | --- | --- |
  | `configmaps` | `create`, `get`, `list`, `watch`, `patch`, `delete` | The lock, NATS's configuration, and the copy's token issuer's documents |
  | `secrets`, `services` | `create`, `get`, `list`, `watch`, `patch`, `delete` | The run's random credentials and Dispatch's minted identity token, and the copy's Services (all ClusterIP) |
  | `deployments.apps`, `statefulsets.apps` | `create`, `get`, `list`, `watch`, `patch`, `delete` | Dispatch, the listener, the token issuer and nats-box; Postgres and NATS. `kubectl rollout status` watches them. |
  | `deployments.apps/scale` | `patch` | `kubectl scale` in each reset |
  | `pods` | `create`, `get`, `list`, `watch`, `delete` | The runner pod; `kubectl wait`; the pod lookups of the sampler and the crash check |
  | `pods/exec` | `create` | `psql` and `pg_restore` in Postgres (and the replay's dump streamed into it), the `nats` CLI in nats-box, Dispatch's `/healthz`, `cpu.max` and its identity check at the listener, the sampler's cgroup reads, `kubectl cp` and the replay's bundle into the runner, `loadgen`, `envoy-dispatch stored-order` and `browsertype` in the runner, and `kubectl cp` and `loadgen open-docs` in the open-documents drive's pod |
  | `pods/log` | `get` | Each step's container logs |
  | `persistentvolumeclaims` | `get`, `list`, `delete` | `down` |
  | `jobs.batch` | `create`, `get`, `list`, `delete` | The open-documents drive's Job (Open documents, above), and `down` |
  | `replicasets.apps` | `get`, `list` | `down`'s listing of what is left |

  `down` names these kinds one by one. `kubectl get all` also lists kinds such as
  replicationcontrollers and daemonsets, which such a Role may not list, so it is refused.
- **The lock.** One copy runs in a namespace at a time. `up` creates the ConfigMap
  `dispatch-loadtest-lock` with six data keys: `holder-pod`, `holder-uid`, `issue`, `run`,
  `started` and `heartbeat`. `up` reads the uid and the issue from `POD_UID` and `LEGION_ISSUE`,
  which a Legion pod sets. The heartbeat changes every 60 s while the run is being driven: each
  command registers its pid and start time in `<run>/commands/`, and the heartbeat stops once
  none of them is the same live process any more and no hold (`all --keep-for`, `cluster.sh
  hold`) holds the run. A run whose command was killed without its
  EXIT trap (a SIGKILL, an OOM, an interrupted worker turn) thus leaves a lock that ages, and the
  run's next command starts the heartbeat again. The sampler stops with the heartbeat: once
  `heartbeat.pid` has named no live heartbeat of the run for 60 s, or the run directory is gone,
  it stops its eight `kubectl exec` reads and exits, so a killed or torn-down run leaves neither
  open execs nor error lines appended to `cgroup.jsonl` every 5 s. While the lock exists, `up`
  refuses with exit
  status 2 and names the holder and the heartbeat's age. A heartbeat older than 15 min is stale,
  and `up` then names the holder's pod and issue, says to confirm with that issue's holder that
  the run is abandoned, and gives the `down` command that clears it (Clean up after a killed run,
  below).
  prove-loadtest's pod mode
  refuses to run while this ConfigMap exists, so its quota fill cannot starve a running copy. The
  name and the six keys are that contract: do not change them.
- **One PID namespace drives a run.** `up` records its PID namespace (`readlink
  /proc/self/ns/pid`) in `state.json` as `pid_ns`. A Legion pod runs each role in a PID namespace
  of its own over one `LOADTEST_CLUSTER_ROOT`, so the pids one role recorded (the run's command
  files, the daemons' pidfiles) name nothing in another. Every subcommand but `status` and `down`
  is refused from another PID namespace, before it registers a command or starts a daemon, naming
  the recorded namespace, the holder pod and the issue: only the role that ran `up` drives that
  run, and another role runs a copy of its own in another namespace. `down` still deletes the
  run's objects and the lock; it says that it cannot stop daemons it cannot see, which stop on
  their own (the heartbeat once the lock is gone, the sampler once that heartbeat is). A
  `state.json` from before `pid_ns` is not checked.
- **The quota.** The copy at the 16-vCPU tier requests 47.25 CPUs, 121.31Gi of memory with
  Dispatch at the default `up --dispatch-memory 32Gi` (89.31Gi besides Dispatch's), 14.5Gi of
  ephemeral storage, 9 pods, 8 Services, and 4 claims on `--storage-class`: NATS's three of 20Gi
  (60Gi) and Postgres's data volume, `up --pg-volume` (default `100Gi`), 160Gi in all. The
  namespace's quota allows `requests.storage` 300Gi over 10 claims, so `up` refuses a
  `--pg-volume` above 240Gi. At the
  4-vCPU tier (`db-size 4 15Gi`) Postgres requests 12 CPUs and 45Gi less, on the same claim. The
  open-documents drive's Job adds 4 CPUs, 8Gi of memory, 5Gi of ephemeral storage and one pod
  while it runs (Open documents, above). No Service is a LoadBalancer or a NodePort, and no pod
  has a priority class.
- **The tools on the worker's `PATH`:** `kubectl`, `jq`, `curl`, `gh`, `go`, `git` (`up`'s
  stored-order checker and `--browsertype-commit`), `setsid`, `timeout`, `tar`, `gzip` and
  `base64` (the stored-order evidence), `sha256sum`, `uv` (collect's zstd compression) and
  `dispatch` (only for `--upload-issue`). `gh` must read the deployment repository that
  `--production-repo` names: `up` reads its main's `dispatch/main.go` (`databaseVersion`) and
  `dispatch/Pulumi.prod.yaml` (`<project>:listenerImage`).
- **For the replay:** `LOADTEST_REPLAY_ISSUE`, the issue the parts are file artifacts of (the
  manifest names none), and `DISPATCH_URL` and `DISPATCH_TOKEN_FILE` (a token that may read that
  issue's artifacts), from which `replay-prepare` downloads the parts, as
  `stack.sh replay-get` does. The copy's pods never reach production: the worker downloads, and
  pushes into the copy.
- **An image of the commit** (An image for a commit, below).
- **For the stored-order check:** the `--dispatch-commit` in this checkout's git store (`jj git
  fetch` fills it), and, when its tree has no `packages/envoy/cmd/dispatch/storedorder.go`, a
  `--stored-order-source` there too (The stored-order check, below).
- **For browser typing:** the `--browsertype-commit` in this checkout's git store, with
  `packages/envoy/loadtest/browsertype` in its tree (Browser typing, below).
- **Prebuilt binaries, to keep builds off the worker pod:** `up` builds loadgen (`./loadtest`) and
  the stored-order checker (a static `envoy-dispatch`) with `go` on the worker unless
  `LOADTEST_CLUSTER_LOADGEN` and `LOADTEST_CLUSTER_CHECKER` name static binaries built elsewhere,
  such as a cluster Job. Each names one file, which `up` copies in place of that build, and `up`
  refuses, before it creates anything, a variable that names no executable file, and a
  `LOADTEST_CLUSTER_LOADGEN` whose `oidc-mint -h` lists no `-sub <subject>=<file>`, as it refuses
  a built one (Dispatch's identity at the copy's listener, below).
  `LOADTEST_CLUSTER_CHECKER` must be built from the tree the checker would be built from (The
  stored-order check, below); `state.json`'s `stored_order` records `prebuilt: true`, since the
  caller vouches for that tree. `redeploy` with `LOADTEST_CLUSTER_CHECKER` set installs that file
  as the checker of the commit it deploys, so the steps after it check with that commit's
  renderer (`renderer_matches` true).

### Dispatch's identity at the copy's listener

The listener takes a send's role mark from Dispatch's verified principal alone
(`ENVOY_DISPATCH_PRINCIPAL`), and the replay's role-routed issues need that mark. It verifies
Dispatch's identity token against the issuer it discovers (`ENVOY_OIDC_ISSUER`). A listener that
cannot read that issuer's discovery document takes no mark from Dispatch: an older one exits, and
a newer one starts and answers that issuer's tokens 503 until it can read it. The
namespace's NetworkPolicy lets the copy's pods reach each other and DNS and nothing else, so the
cluster's own token issuer is out of their reach. The copy has an issuer of its own instead:

- `loadgen oidc-mint -issuer <url> -audience <aud> -lifetime <duration> -sub <subject>=<file>
  [-sub <subject>=<file>]...` generates one P-256 key, writes one ES256 token of it for each
  `-sub` to that `-sub`'s file (mode 600), and prints the key's public half, `{"kid", "x", "y"}`.
  A subject is `system:serviceaccount:<namespace>:<name>`, the shape the listener's
  `ENVOY_OIDC_ACCOUNTS` lists. The private key stays in that process's memory and is never
  written, so one call mints every token a run needs. `up` names one subject, Dispatch's: `iss`
  `http://oidc-issuer.<namespace>.svc:8080`, `sub` `system:serviceaccount:<namespace>:default`
  (the listener's `ENVOY_DISPATCH_PRINCIPAL` and `ENVOY_OIDC_ACCOUNTS`), `aud`
  `envoy-listener-loadtest` (`ENVOY_OIDC_AUDIENCE`), living 168 h, longer than any run (the runner
  pod ends 12 h after `up` creates it). `state.json` keeps the issuer (`oidc_issuer`), the key's
  public half (`oidc_key`) and the token (`secrets.account_token`). The mint runs once the lock is
  taken, so `up` builds loadgen (or copies `LOADTEST_CLUSTER_LOADGEN`) before it takes the lock and
  refuses, with nothing created, one whose `oidc-mint -h` lists no `-sub <subject>=<file>` (a
  loadgen from before `oidc-mint`).
- `manifests/oidc-issuer.yaml` serves the discovery document and the key set inside the
  namespace: a ConfigMap of the two documents, served by socat (the pprof sidecar's image) through
  a short script, behind the Service `oidc-issuer`. `up` starts it before the listener. A render
  takes this namespace's exact issuer URL alone, so no other namespace's issuer is ever rendered.
- `manifests/dispatch.yaml` mounts the token from the run's Secret as Dispatch's
  `ENVOY_ACCOUNT_TOKEN_FILE`, where production's Dispatch has the kubelet's projected token.
- Once Dispatch is up, `up` checks the whole chain from Dispatch's container. On the token's file it
  sends a send that names no target and is marked with the role `-identity-probe`, which no claim
  can name, so every answer is a refusal and nothing is written. A listener that reads role marks
  (from #4387 on) answers 400 naming the role only after it takes the mark from Dispatch's verified
  principal. A build from before role marks answers 400 naming the missing target: it admitted the
  token, and the replay's role-routed sends reach their targets unmarked. A 503 is a listener still
  starting (its readiness passes on `/healthz`'s `starting`, before `/v1` serves) or one that cannot
  read its issuer, so `up` sends again every 3 s for 120 s, and a 503 that lasts the 120 s stops it.
  A send that did not run (an API server error, kubectl's own time-out, curl's exit 7 or 28) is made
  again the same way. Any other answer stops `up` and names it: 401 is a token the listener did not
  verify, 403 is another principal. A listener whose Deployment names no
  `ENVOY_DISPATCH_PRINCIPAL` takes a send's source dispatch from no one, so it refuses every send
  Dispatch makes, and Dispatch sends no direct message through its send route; a message to a
  session that no store of the listener knows still goes, since Dispatch publishes it on the
  session's subject itself (`queueForUnknownSession`). `up` stops there, naming the setting and
  why, and makes no send.
- A run that a `cluster.sh` from before this issuer started keeps the cluster's https issuer in its
  `state.json`, and no `oidc_key` or account token, so its manifests no longer render. `db-size` and
  `redeploy` refuse it before they change anything; take it `down` and start it `up` again.

### The one command

```bash
packages/envoy/loadtest/cluster/cluster.sh all --namespace loadtest --storage-class premium-rwo \
  --dispatch-commit <sha> --pg-major <n> --production-repo <owner/repo> \
  --profile full
```

`<owner/repo>` is the deployment repository. `all` runs `up`, `seed`, the series (1x, 2x, 3x, 5x,
7x, 10x, then the control `10x-reads`), the refinement (profile `full` only), the hour
`10x-hour`, `replay-prepare` and the replay `r16`, `db-size 4 15Gi`, the step `1x-db4`, the replay
`r4`, `collect` and `down`. It packs each phase when the phase ends (the phase `replay` after each
replay). A manifest whose seed is null, or whose seed check failed, skips the replay phases:
`all` prints one line for each (`skipped phase replay-prepare: …`, `… replay r16: …`, `… replay
r4: …`) and goes on. A replay-prepare that fails skips both replays the same way. Any exit runs
`down`, unless `--keep`, which instead holds the run for `--keep-for` (default 2h). A full run
takes hours: start it with `setsid`, with its output in a file.
`all` runs no browser typing, so its curves and replays are the load alone; the typing runs (for
INFRA-514: `replay r16-typing`, `replay r4-typing` and `step 10x-typing 10`, each with `--typing`)
run on a copy that `up --browsertype-commit` (or `all --browsertype-commit --keep`) left up, whose
hold `cluster.sh hold --namespace <ns> --for <duration>` extends while you type them
(Browser typing, below).

| Flag | What it sets |
| --- | --- |
| `--namespace` | The namespace of the copy. Required. |
| `--storage-class` | The storage class of the Postgres and NATS claims. Required. For GKE: `premium-rwo`. |
| `--dispatch-commit` | The full 40-hex commit whose envoy image Dispatch runs. Required. |
| `--pg-major` | `16` or `18`. Required. It must equal production's major (`databaseVersion` in the deployment repository), else `up` refuses and names both. |
| `--production-repo` | The deployment repository, `owner/repo`. Required. |
| `--pg-volume` | The size of the Postgres data volume, a whole number of Gi (`100Gi`). Default `100Gi`. `up` refuses more than `240Gi`, which is what the namespace's quota leaves beside NATS's three 20Gi claims. `db-size` keeps the claim, so one run has one volume size. |
| `--dispatch-memory` | Dispatch's memory request and limit, a whole number of Gi from 1 to 96 (`21Gi`). Default `32Gi`. `up` refuses any other value. `state.json` keeps it as `dispatch_memory`, and `redeploy` renders Dispatch with it. |
| `--listener-image` | The listener's image. Default: production's `listenerImage` from the deployment repository. |
| `--stored-order-source` | The full 40-hex commit whose INFRA-707 files (`internal/dispatch/docs/storedorder.go`, `cmd/dispatch/storedorder.go`) and `stored-order` registration are added to the `--dispatch-commit` tree to build the stored-order checker (The stored-order check, below). Required when that tree has no `cmd/dispatch/storedorder.go`; refused when it has one. For INFRA-598's 9b92ac14: INFRA-707's head. |
| `--stored-order-checker-commit` | The escape: the full 40-hex commit the stored-order checker is built from wholly, in place of the `--dispatch-commit` tree. `up` warns that its renderer may differ from Dispatch's and records `renderer_matches: false`. Refused beside `--stored-order-source`. |
| `--browsertype-commit` | The full 40-hex commit whose INFRA-707 `browsertype` types into documents for `step --typing` and `replay --typing` (Browser typing, below). Optional: without it, `--typing` is refused. `all` itself runs no typing. |
| `--profile` | `quick` or `full` (Profiles, below). Required. |
| `--manifest` | The replay's manifest. Default: the committed `replay-2026-10-26.json`. |
| `--upload-issue` | A Dispatch issue key. Each phase's tar parts go to that issue with `dispatch artifact`. |
| `--keep` | No `down` at the end or on a failure. The run stays up for debugging, held for `--keep-for`. |
| `--keep-for` | How long `--keep` holds the run: a duration (`90s`, `30m`, `2h`). Default `2h`, and valid only with `--keep`. Until the hold expires the heartbeat renews the lock with no command of the run running, so no other worker's `up` calls it stale; `cluster.sh hold` extends it. |

### Subcommands

Each subcommand needs `--namespace`. After `up`, a subcommand finds its run from the lock's `run`
key, or from `--run <id>`. A `--run` that names a run other than the one the lock names is
refused, naming both: the copy answers to fixed names (the pods `runner` and `postgres-0`, the
deployments `dispatch` and `listener`), so they all reach the run the lock names, and a command
of the other run would stop, scale or clear that run's copy. Three subcommands take such a
`--run`: `status`, which reads; `collect`, which reads the run's directory on this pod and
reaches no pod of the copy; and `down`, whose deletes are scoped to one run's label. Which paths
read the lock before they write into, kill in or remove from the copy's pods, and which are
exempt, is one list, in `cluster.sh`'s header. A `kubectl exec` that
only reads (a `psql` query, a nats-box listing,
a file read in the runner or a container) and fails on a transient API server error (`error
dialing backend`, as in `Error from server: error dialing backend: dial timeout, backstop`, or a
refused or reset connection to the API server) is retried once, 5 s later, with one line saying
so. A write (`drop database`, a `kubectl cp`, a start in the runner) is never retried.

No credential of the copy is an argument of anything, on this pod or in the runner, where every
argument of every process is readable by every user of the machine (`/proc/<pid>/cmdline`). `up`
makes the copy's four secrets (the Postgres password, the two tokens, the signing key) and gives
each to the `jq` that writes `state.json` as a file it reads (`--rawfile` from a pipe), never as
a value; each manifest takes them through `sed`'s standard input. Each `loadgen` job that reads
the Dispatch agent token, the listener token or the Postgres URL with its password — `seed`,
`seed-refs` and `seed-finish`, a step's and a replay's `loadgen run`, and `replay-checksum` —
gets them on the standard input of the `kubectl exec` that starts it. The
runner's `sh` writes them into `/work/secrets/<job>.<random>`, a directory of mode 700 that one
start alone claims (its `mkdir` fails on one that is there, and then nothing is written, removed
or started), each in a file of mode 600, and `loadgen` is given `-token-file`,
`-listener-token-file` and `-pg-file` (The guard, above). The `sh` that waits on the job removes
the directory once the job has ended, however it ended, and on a `HUP` or `TERM` of its own
(a detached job's shell ignores `INT`, as `sh` does in every background job, so an `INT` leaves
it running with its job), so no credential outlives the job that read it, and two starts of one
job name never share a directory. Browser typing is given none.

| Subcommand | What it does |
| --- | --- |
| `up <up's flags>` | Refuses, before it creates anything, a commit with no image, a `--pg-major` other than production's, a `--pg-volume` that is not a whole number of Gi or is above 240Gi, a `--dispatch-memory` that is not a whole number of Gi from 1 to 96, a session id that is not a Kubernetes label value (Running on a cluster copy, above), an image tag that does not resolve to a digest, stored-order flags it cannot build the checker from (The stored-order check, below: a `--dispatch-commit` the git store does not hold; a tree without `cmd/dispatch/storedorder.go` and no `--stored-order-source`, or one with it and a `--stored-order-source`; a source or checker commit the git store does not hold or whose tree lacks INFRA-707's files or registration), an overlay whose subcommand table lacks the registration's anchor, a checker that does not compile (naming the dispatch commit, the source commit and the compiler's first error), and a `--browsertype-commit` that the git store does not hold, whose tree has no `loadtest/browsertype` or whose `browsertype` has no `-protect` or no `-person` flag (Browser typing, below). Refuses with exit status 2 while the lock exists. Then takes the lock, installs the copy (Dispatch with the memory request and limit of `--dispatch-memory`, which `state.json` keeps as `dispatch_memory`), builds `loadgen` and (with `--browsertype-commit`) `browsertype`, starts the heartbeat and the sampler, and prints each container's requests and limits and the size of the Postgres data volume. |
| `seed` | `loadgen seed` from the runner through Dispatch's Service, then `loadgen seed-finish`. Then it stops Dispatch and the listener and renames the database to the template `dispatch_seed`. |
| `step NAME FACTOR [--duration 10m \| --schedule F1x:D1,F2x:D2,...] [--reads-only] [--typing [--typing-peers 2] [--typing-rate 5] [--typing-docs 20]] [--open-docs M]` | The reset, the Postgres data volume read (The Postgres data volume, below), then one `loadgen run` at FACTOR × (4 events/s, 60 requests/s) with the `series-sessions` count, then the crash check, the stored-order check, `cgroup-merge` and `tables`. The run is given `-heap-samples`, so its samples carry the heap the curves and the trend show (Resources, above); a `replay` step is not. FACTOR can be fractional (`8.5`). `--schedule` hands `loadgen run` its `-schedule` (Recovery, above): each segment's factor multiplies FACTOR's rates, the window is the segments' total, so it is refused beside `--duration`, and `summary.json` carries the recovery after the last drop (`step recovery 1 --schedule 0.5x:60s,10x:60s,0.5x:120s`). `--reads-only` sends 0 events, and is refused with `--typing`. Postgres's write-out counters go into `pg-stats-before.json` and `pg-stats-after.json`. `--typing` adds browser typing (below), into the documents `loadgen plan-docs` says the step's own writes plan the most versions for. `--open-docs M` runs the open-documents drive at multiple M beside the load, and judges it (Open documents, above). |
| `series [--duration 10m]` | 1x, 2x, 3x, 5x, 7x, 10x and `10x-reads`, then the refinement (below). |
| `soak [--duration 60m]` | The step `10x-hour`. |
| `db-size CPU MEMORY` | Postgres at the Cloud SQL tier of CPU and MEMORY (for example `4 15Gi`), restarted on the same claim. Postgres's `cpu.max` must then read the new limit. |
| `redeploy --dispatch-commit SHA` | Dispatch on the image of another commit, then a reset. A before-and-after pair runs on one copy. |
| `replay-prepare [--manifest FILE] [--from-dir DIR]` | The replay's template `dispatch_replay` (The replay on the copy, below). It refuses, before it touches the copy, a manifest whose seed is null or whose seed check failed. |
| `replay NAME [--from 0] [--to 39m] [--typing [--typing-peers 2] [--typing-rate 5] [--typing-docs 20]] [--open-docs M]` | One replay step from `dispatch_replay` (refused without it) over the sub-window FROM to TO after 22:55, with the same Postgres data volume guard as a step (below), then the step's after-work and `loadgen codepaths` beside the outage. `--typing` adds browser typing (below). `--open-docs M` runs the open-documents drive at multiple M beside the replay, its issues in the project of the replay bundle's `state.json`, and judges it (Open documents, above). |
| `open-docs NAME --multiple M [--warmup 5m] [--duration 1h] [--updates-per-minute 1]` | The open-documents drive alone, into `steps/NAME` (Open documents, above): the reset, a container snapshot, `loadgen open-docs` in the drive's Job at M × the reading's documents in the project `LGD`, a second snapshot and the crash check, then on this pod `loadgen open-docs-series` and `loadgen open-docs-judge` against the target M × 35. It needs `seed` first. It exits with the judge's status, 0 on a pass and 1 on a miss. It refuses, before it touches the copy, an M that is not a whole number from 1 to 100, a `--warmup` that is not 0 or a whole number of s, m or h, a `--duration` that is not a whole number of them, an `--updates-per-minute` not above 0, a step directory that exists, and a pod whose metadata server names no GCP project. |
| `collect [--upload-issue KEY]` | The cross-step outputs, with every step in the order the steps ran (`meta.json` `start`): `STORED-ORDER.md` (with each step's typing), `TABLES.md`, `loadgen curves` into `curves/` over every step but the phase `replay`'s, those that ran browser typing and those the open-documents drive ran in (the phase `open-docs`, and each step with an `open-docs.json`), and `loadgen codepaths` in each step directory that holds `summary.json` (a replay step's with the flags `replay` gives it). Then it packs each phase and the phase `results`. A failed command is reported, the rest still runs, and `collect` exits with status 1. |
| `status` | The lock, the run, its PID namespace when it is not this one, its hold, its heartbeat and sampler, and its pods. It runs from any PID namespace. |
| `down [--run ID]` | Removes the run's hold, stops the heartbeat and the sampler, deletes everything labelled with the run id (the claims, the Secrets and the lock too), waits until nothing of the run is left, and prints that listing. It removes the lock of another run only when `--run` names that run. It runs from any PID namespace: a run another one started keeps its daemons, which `down` says and which then stop on their own. |
| `hold [--for DURATION]` | Holds the run that is up for DURATION (default `2h`), starting its heartbeat and sampler again when they stopped. While the hold lasts the heartbeat renews the lock with no command of the run running, so the copy keeps its seed for the steps and replays you type by hand. Each call sets the hold afresh, so it extends one. Refused when no run is up. |
| `all <up's flags> --profile quick\|full [--manifest FILE] [--upload-issue KEY] [--keep [--keep-for DURATION]]` | The one command (above). |

**The refinement** (profile `full`, and `series`): `loadgen curves` over the steps of the series
and of the refinement writes `refine.txt`. Each line is one factor at which a refinement step
narrows a knee's bracket. `cluster.sh` runs each factor F as the step `<F>x` (for example `8.5x`)
for the grid's duration, then runs `curves` again. It stops when `refine.txt` is empty. `curves`
gives at most two refinement steps per knee.

### The Postgres data volume

The copy's Postgres keeps its data, its WAL among it, on one claim of `up --pg-volume` (default
`100Gi`) on `--storage-class`, mounted at `/var/lib/postgresql/copy` with `PGDATA` under it.
`db-size` renders the StatefulSet again and keeps that claim, so one run has one volume size.

A full volume is not a slow step but a lost one: on a 20Gi volume, a replay with browser typing
on the reference seed filled it mid-run, and Postgres crash-looped with `FATAL: could not write
to file "pg_wal/xlogtemp.49": No space left on device`, so the step's stored-order check could
not even connect. So every step and every replay guards the volume with `df -B1
--output=size,used,avail` of that mount in the Postgres pod:

- After its reset and before any load. With less than `15%` of the volume free
  (`LOADTEST_PG_DISK_MIN_FREE_PCT`, a whole percent from 1 to 99, overrides it), the step sends no
  load: it is a failed step (`step-failed.json` kind `pg_disk`) whose one message names the
  volume's size, what is used, what is free, the threshold and `--pg-volume`. The series goes on
  and shows the failed row.
- Every 30 s while `loadgen run` runs. The first reading under the threshold stops that runner job
  and the step's browser typing and records the same failed step with the reading, so Postgres
  never reaches a full volume with load still arriving. The step's after-work (the copy back, the
  crash check, the stored-order check, `cgroup-merge`, `tables`) still runs. A watcher whose step
  is gone stops at its next reading, recording nothing and stopping no job: a step killed outright
  runs neither its stop nor its `EXIT` trap, and step names, job names and pods repeat across
  runs, so a watcher left behind would mark a dead step failed and stop a later run's job of the
  same name.
- When the load ends.

Each step and replay writes `<step>/pg-disk.json` from those readings (Output files, below). A
read that failed is a sample with `error` and no number, and is never 0: it is no measurement, so
it never refuses a step by itself.

### The replay on the copy

The replay (The replay, above) runs on INFRA-639's pieces: the manifest `replay-2026-10-26.json`,
its bundle and seed dump parts on dispatch://INFRA-639, and `loadgen run -source replay`.

**`replay-prepare`** (once per run) refuses, before it touches the copy, a manifest whose `seed`
is null (it says that INFRA-639's seed is not uploaded yet), a seed whose check failed:
`check.passed` not true, or `version_size_mismatches` or `anchors_outside_logged_block` not 0
(INFRA-514's architect requires both counts to be 0), and an unset `LOADTEST_REPLAY_ISSUE`, which
names the issue the parts are file artifacts of, since the manifest names none (`--from-dir`
included). Then, on the worker, it gets the parts under
`<run>/replay/` with `stack.sh replay-get`'s own code (common.sh `replay_get_bundle` and
`replay_fetch_parts`): each part's sha256 against the manifest, downloaded from `DISPATCH_URL` or
copied from `--from-dir`; the joined bundle parts against `tar_zst_sha256`, unpacked and checked by
`loadgen replay-verify-bundle`; the joined seed parts against `dump_sha256`. In the copy: Dispatch
and the listener to 0; a fresh database `dispatch`; the dump streamed into the Postgres pod (on
its claim, its sha256 checked there) and `pg_restore --no-owner --no-privileges -j 8` into it,
which must give the manifest's migration; a seed that holds `loadtest.replay_ids` and no
`public.loadtest_replay_ids` gets its id map and anchors moved into `public` as
`public.loadtest_replay_ids` and `public.loadtest_replay_anchors`, the names
`loadgen run -source replay` reads, in one transaction that drops the schema `loadtest` too
unless it holds anything else, with one note naming them — because INFRA-639's seed dump is older
than this tool's move of its tables into `public` (The spec loop's seed, above;
dispatch://INFRA-988) and holds them as `loadtest.replay_ids` and `loadtest.replay_anchors`,
on which the replay stops at once (a seed with the `public` names is left as it is); NATS
purged, the listener, then Dispatch at
`--dispatch-commit`, which migrates the seed forward (`/healthz` within 1,800 s, its
`schema_version` kept) — because INFRA-639's seed is at migration 114 and its project `LINUX`
names no `default_assignee`, once migration `0116_project_default_assignee` adds the column and
any project's `default_assignee` is null, `replay-prepare` applies migration
`20261111210103_projects_default_assignee_not_null`'s repair once
(`update projects set default_assignee = (select lower(email) from people order by email limit 1) where default_assignee is null`,
naming the project keys and the login, and failing with the migration's message if `people` has no
row) and deletes the crash-looping Dispatch pod so it starts again at once; the block-index
backfill tables, those that exist, empty
(`document_block_versions` with a null version, `block_grammar_owed`; at most 3,600 s); the quiet
check from the sampler's reads of Dispatch's container (below 0.05 cores over 30 s, at most
900 s); Dispatch and the listener to 0; `vacuum analyze`; `loadgen replay-checksum` from the
runner; the rename to the template `dispatch_replay`. A template of the same seed dump is reused.

**`replay NAME`** resets as each step does, but from `dispatch_replay`, and reads
`loadgen replay-checksum` of the new database before Dispatch starts (`reset.json` `checksum`).
It copies the bundle into the runner (`/work/bundle`, checked again there), and writes the two
files `loadgen run` reads for the replay's inputs under the runner's `LOADTEST_ROOT=/work/root`:
`replay/last-reset.json` (`seed_dump_sha256`, so `inputs.seed_dump_sha256` is the dump's) and
`bin/envoy-dispatch.json` (`dispatch_commit`, so `inputs.dispatch_commit` is the commit's). It
sets `LOADTEST_GOMAXPROCS` to Dispatch's container CPU limit, rounded up, so
`inputs.gomaxprocs` is Dispatch's. Then, detached in the runner:

```bash
/work/loadgen run -allow-foreign -source replay -events 0 -requests 0 -replay-inputs /work/bundle \
  -replay-rate 1 -replay-from <from> -replay-to <to> -rng-seed 1 -warmup 30s \
  -copy-meta ... <every endpoint flag>
```

The reads, their mix, the upload share and the roster are INFRA-639's defaults. After it: the
step's after-work (the copy back, the crash check, the stored-order check, `cgroup-merge`,
`tables`), then `loadgen codepaths -heap-start heap-start.pprof -heap-end heap-end.pprof
-outage-cores 11.1,13.8 -outage-memory 13.8 -residual-notes <run>/replay-residual.md
-window-offset <from>`, where `<run>/replay-residual.md` is `cluster/replay-residual.md` followed
by two lines from the manifest's seed check: the anchors by placement rule, with the share placed
on the nearest surviving block, and the versions whose size change has its sign flipped (`not
recorded` for a count the check does not give).

**`cgroup-merge` fills the replay block** of `summary.json`, whose CPU fields a foreign run leaves
null (`cpu_source` `none`), from the `dispatch` role's samples: `cpu_source` `cgroup`;
`dispatch_cpu_s` (the role's `cpu_s` over the window, which `window_s` then holds);
`idle_cores_before` (the 30 s before `window_start`); `cores_full_rate` and
`cores_full_rate_idle_corrected` by the formulas above with `inputs.rate_factor`; `drain_cpu_s`
(from `window_end` to `meta.json` `end`, at most 300 s); and `saturated` and `saturated_reasons`:
`loadgen run`'s `timeouts` and `inflight_at_end` reasons stay, and `dispatch_cpu` is added when the
5 s cores reach 0.9 × the Dispatch container's CPU limit in at least 10% of the window's sample
intervals. A figure the samples cannot give stays `null`, never 0: the window's needs the role's
`cpu_s`, the idle and drain spans need good reads on both sides with no gap over 30 s. A re-run
gives the same block, and the rest of `summary.json` keeps its bytes. A block with `cpu_source`
`proc` (the local stack) is left as it is.

`all` runs `replay r16` on the 16 vCPU database after the hour, and `replay r4` on the 4 vCPU
database after `1x-db4`, both over 0 to 5 min under `quick` and 0 to 39 min under `full`, at
F = 1. The replay steps are the phase `replay`. `curves` leaves them out: they are not points of
the scaling curves.

### The stored-order check

The check is INFRA-707's correctness oracle, `envoy-dispatch stored-order`
([INFRA-707](dispatch://INFRA-707)). For each document, it folds the stored updates in version
order and compares the result with every stored class and every version's markdown. It reads
only, in read-only transactions, and runs no migration. Each step and each replay runs it, so
every spec that the load wrote is checked after its runs.

The checker must render markdown as the Dispatch under test does: a checker with another
renderer reports renderer skew as a mismatch (on replay r16 of 9b92ac14, a checker built from
ac29b1a9, which has #2272's table rendering of a pipe in inline code, reported one such
document). So `up` builds the checker from `--dispatch-commit`'s own tree: `git archive <sha>
packages/envoy` from this checkout's git store, then `CGO_ENABLED=0 GOWORK=off go build
./cmd/dispatch` in a scratch directory, before it takes the lock, then into
`<run>/envoy-dispatch`. The runner gets the binary as `/work/envoy-dispatch` only when its sha256
differs there, as with `loadgen`.

A dispatch tree older than the command (INFRA-598's 9b92ac14 has no `stored-order`) needs
`--stored-order-source <sha>`, which `up` refuses for a tree that has the command. The overlay is
applied to the scratch copy only: it copies that commit's
`packages/envoy/internal/dispatch/docs/storedorder.go` and
`packages/envoy/cmd/dispatch/storedorder.go` into it, and inserts that commit's `stored-order`
entry of the subcommand table (`packages/envoy/cmd/dispatch/subcommands.go`, from its
`{"stored-order", func(` line to the `}},` that closes it) on the line after the dispatch tree's
table opener `var subcommands = []subcommand{`. `up` refuses a source without that entry, and a
dispatch table that holds the opener on other than exactly one line, naming the anchor. For
9b92ac14 with INFRA-707's head, nothing else is needed: the build compiles, and the binary's
`stored-order` without `DATABASE_URL` answers `stored-order: DATABASE_URL is required`.

The escape `--stored-order-checker-commit <sha>` builds the checker wholly from another commit
whose tree has the command. `up` warns that its renderer may differ from Dispatch's, so a mismatch
it reports may be renderer skew, and records `renderer_matches: false`. It is refused beside
`--stored-order-source`, and when it names `--dispatch-commit` itself.

A checker that does not build is refused before `up` creates anything: `up` shows go's output,
then one line naming the dispatch commit, the source commit (or `none`) and the first error.
`state.json` `stored_order` records the checker: `dispatch_commit` (the commit it was built for),
`built_from` (the commit whose tree was built), `overlay_source` (or `null`), `overlay_files` (`[]`
without an overlay), `registration` (the file the overlay edited, or `null`), `renderer_matches`
(`true` but for the escape) and `sha256`, the binary's.

The check runs after the step's window, when `loadgen run` has finished and while Dispatch still
runs: before the next reset or scale-down, so the document rooms are still resident, as INFRA-707
asks. In the runner:

```bash
DATABASE_URL=<the copy's Postgres URL, the one Dispatch uses> \
  timeout 7200 /work/envoy-dispatch stored-order --since <meta.json window_start>
```

The bound is 7,200 s, and `LOADTEST_STORED_ORDER_SECONDS` (a whole number of seconds) overrides
it: a typed document carries thousands of stored updates, and at 10x with 20 typed documents the
old 1,800 s bound ran out after 976 of 1,000 documents (run `lt-20261029t115927-655c`).

A step that typed (Browser typing, below) is checked twice, both calls inside that one bound:

1. The typed documents alone, `stored-order --since <window_start> --artifact <id>` with one
   `--artifact` of each, into `stored-order-typed.txt` and `stored-order-typed.json` (the same
   fields as `stored-order.json`). It runs first, so INFRA-707's own documents have a result even
   when the run over every document then runs out of the bound.
2. The run over every document, with what is left of the bound, into `stored-order.txt` and
   `stored-order.json`. With nothing left, it does not run: its `exit` is `null` and
   `stored-order.txt` says the typed call used the whole bound.

The URL goes to the runner on the standard input of `kubectl exec`. It is on no command line and
in no recorded file. `--since` folds the rows and versions from before the window as the base,
without a check. Each call prints one line with the checker and its counts. Each step then
writes:

- `stored-order.txt`: the command's standard output and standard error. That is one line for each
  document, one line for each mismatch, and the summary line `stored-order: documents=N clean=N
  mismatched=N refused=N failed=N`, which INFRA-707's checker from eb0fe0be on ends with
  ` unchecked=N`: a document it compared no update and no version of, which it never counts as
  clean, and for which it exits 1.
- `stored-order.json`: the checker's fields from `state.json` (`dispatch_commit`, `built_from`,
  `overlay_source`, `overlay_files`, `registration`, `renderer_matches` and `sha256`), `exit`,
  `since`, and `documents`, `clean`, `mismatched`, `refused`, `failed` and `unchecked`, from the
  last summary line; `unchecked` is `null` for a checker whose line has no such count.
  `STORED-ORDER.md` has an Unchecked column, and a Typed unchecked column for the typed call.
  `renderer_matches` is `false` too when `redeploy` moved Dispatch to another commit than
  the checker's `dispatch_commit` (`redeploy` warns so). A count is `null`, never 0, when there
  is no summary line. A run that takes longer than the bound is stopped: its `exit` is 124 and its
  counts are `null`. A step whose `meta.json` has no `window_start` does not run the command: its
  `exit` is `null`.
- `stored-order-typed.txt` and `stored-order-typed.json`: the same two files of the typed call,
  only for a step that typed.

`cluster.sh` prints one line with the checker (its commits and `renderer_matches`) and the counts.
Exit 0 means that every document replays. Exit 1 (a mismatch, a refused document, or a read that
failed) is a correctness finding, not a failed step: the step goes on, and it writes no
`step-failed.json` reason. `collect` writes `<run>/STORED-ORDER.md`, which names the checker (the
dispatch commit, its own tree or the overlay's source commit and files or the escape's commit,
`renderer_matches` and the binary's sha256) and has one row for each step, in the order the
steps ran: `since`, the exit, the five counts (`not run` for a step with no `stored-order.json`),
the five Typed counts of the step's typed call (`stored-order-typed.json`, `none` for a step that
typed into no document), the step's `renderer_matches`, and Typing, the keystroke updates browser
typing sent during the step (`browsertype.json` `sent`), or `none` for a step without `--typing`
(Browser typing, below).

The next step's reset drops the database, and with it the rows behind a mismatch. So when
`stored-order.txt` names a document as mismatched or refused (its document line has
`mismatches` above 0 or a `refused=`, or a `version number=`, `class update=` or `pending
update=` line names it), the check exports that document's rows before the step ends, into
`<step>/stored-order-evidence/<artifact uuid>/`, as gzipped CSVs with a header line:

- From database `dispatch` at the step's end: one file per table that `stored-order` reads for
  it, `artifacts.csv.gz` (`id`), `doc_checkpoints.csv.gz`, `artifact_versions.csv.gz` (by
  `number`) and `doc_updates.csv.gz` (by `version`, the `update` bytes as psql's hex), and
  `doc_snapshots.csv.gz` (by `name`), each the rows `artifact_id` names.
- `issue-events-in-window.csv.gz`: the events of the document or of its issue (`artifact_id` is
  the document, or `issue_key` is the document's issue) created at or after the step's
  `window_start`, by `seq`.
- `version-<n>.md`: the stored markdown of each mismatched version, byte for byte, when it has one.
- `start-doc_checkpoints.csv.gz`, `start-artifact_versions.csv.gz`, `start-doc_updates.csv.gz` and
  `start-doc_snapshots.csv.gz`: the same tables from the template database the step was reset from
  (`template` in `reset.json`: `dispatch_seed` for a step, `dispatch_replay` for a replay), the
  document as it was before the step. Without a template in `reset.json`, they are not exported,
  and `error` names each.

Each file is one `psql -c "set statement_timeout = '<s>s'" -c '\copy (select ...) to stdout with
csv header'` in the Postgres pod, streamed out through `kubectl exec`, so no file is left in the
pod; the statement timeout is what is left of the export's time, so a psql that outlives its
`kubectl exec` does not hold the template database that the next reset copies. A document that
failed to read (`error`) is not exported. `stored-order.json` `evidence` lists each document as
`{artifact, files: {<file>: <rows>}, versions: [<n>], error}`, with `error` only when a part
failed; a clean run's is `[]`. The export of one step stops after 600 s; a part that fails or runs
out of time is printed and named in `error`, and is never a step failure. The evidence holds
document text, which a replay recreates from a production bundle, so it stays in the run directory
on the worker pod: `collect` leaves it out of the tar parts and uploads nothing of it.

### Browser typing

INFRA-707's race is agent writes through the HTTP API against browsers typing into the same
document over its websocket room ([INFRA-707](dispatch://INFRA-707)). Without typing, a step's
documents get agent writes alone, and the stored-order check can only find what those writes
break. `step --typing` and `replay --typing` add the browsers: INFRA-707's `browsertype` connects
`--typing-peers` peers (default 2) to each of the step's `--typing-docs` documents (default 20)
and each types inside existing paragraph text at `--typing-rate` keystroke updates per second
(default 5), each peer a person of its own, while `loadgen run` sends the step's own writes. The
curves run without it: `all` runs no typing, and `collect` leaves a step that typed out of
`curves/` (a replay is left out anyway), so typing never moves a knee. The steps that type are
the caller's: for INFRA-514, the two replays and the step `10x-typing`, each named with
`-typing`.

`up --browsertype-commit <sha>` builds `browsertype` from that commit with the stored-order
check's build code, before it takes the lock: `git archive <sha> packages/envoy` from this
checkout's git store, then `CGO_ENABLED=0 GOWORK=off go build ./loadtest/browsertype` in a scratch
directory, moved into `<run>/browsertype` once the lock is taken. `state.json` `browsertype`
records the commit and the binary's sha256. The runner gets the binary as `/work/browsertype` only
when its sha256 differs there. Before it creates anything, `up` refuses, and names, a commit that
git does not have or whose tree has no `packages/envoy/loadtest/browsertype`, and, after the
build and still before the lock, a `browsertype` whose `-help` lists no `-protect` and one whose
`-help` lists no `-person`. A `--browsertype-commit` before INFRA-707's `67ac05a4` is refused for
that second reason: its driver connects with the copy's agent token, which Dispatch's document
room no longer admits (sjawhar/legion#2541), so its peers would type nothing. Give `67ac05a4` or
a later commit. `--typing`
on a run that `up` gave no `--browsertype-commit` is refused, naming the flag, before the step
touches anything.

`-protect` is what keeps typing from breaking the load. A load step's edits replace the spec's
`Revision token r<N>` and its uploads read it. A browser that types into that paragraph changes the
token, and every later edit of the document fails `404 TARGET_NOT_FOUND` and every later upload
stops at its read: in run `lt-20261029t115927-655c`, with a driver that had no `-protect`, step
`10x-typing` lost 114 edits and 30 uploads that way, and its typed documents kept 0 to 5 versions.
`cluster.sh` passes `-protect 'Revision token'`, so no peer types into that paragraph. A replay's
edits find their logged text, which typing can change too: `r16-typing` and `r4-typing` of that run
lost 82 and 85 of 874 edits, against none without typing. `-protect` does not cover those, and a
replay with typing is not compared with the outage.

The documents are the ones the step writes most:

- A replay: the artifacts with the most agent writes in the bundle's `window.jsonl` over the
  replay's sub-window (`artifact.version` events that the replay sends: not a person's, which a
  browser made, and not a named version with no diff), among the documents of the bundle's
  `state.json`, mapped to the copy's ids through `public.loadtest_replay_ids` (kind `artifact`)
  of the reset database. Ties go by the logged id. A document the window creates has no copy id
  when the replay starts and is not typed into.
- A load step: the K documents `loadgen plan-docs` names (The load, above: `plan-docs`), those
  that the step's own in-window edits and uploads plan the most versions for, most first, ties by
  artifact id. `cluster.sh` runs it with the step's own flags, the ones it then gives `loadgen
  run`: `-seed <run>/seed.json -sessions <series-sessions> -top <K> -events <4 × factor> -warmup
  30s -duration <window> -rng-seed 1`. With `--schedule`, the window is the schedule's total and
  `cluster.sh` passes the same `-schedule` to `plan-docs` and `run`.
  When the Kth document has fewer than 10 planned
  versions, the versions INFRA-707's acceptance 2 needs of every typed document, one warning line
  names the count and the step runs on; `--reads-only` with `--typing` is refused, since a step
  with no agent write has nothing to rank its documents by.

The peers are people, not the copy's agent: Dispatch admits only the identity service's person
into a document room (sjawhar/legion#2541). Peer n of every document connects as the person
`browsertype-<n>`, named in the `X-Dispatch-User` header, which the copy's Dispatch reads a
person from and trusts (`manifests/dispatch.yaml`:
`DISPATCH_IDENTITY=header:X-Dispatch-User`, `DISPATCH_IDENTITY_HEADER_TRUSTED=1`). `browsertype`
is given no token of the copy: the people the header names are its peers, and all it is given of
the step is the document list under `/work/typing`, removed when typing stops. (The runner does
hold the copy's tokens: `loadgen run` is given them on its command line.) Just before `loadgen
run` starts, so the peers connect during its 30 s warm-up, the runner starts:

```bash
/work/browsertype -url http://dispatch.<namespace>.svc:8766 \
  -identity-header X-Dispatch-User -person browsertype \
  -artifacts-file /work/typing/<step>.docs -peers <P> -rate <R> \
  -duration <s> -seed 1 -protect 'Revision token'
```

`-duration` is `loadgen run`'s bound (its warm-up, window, grace and drain), the stored-order
check's 7,200 s and 600 s more, so it outlasts the window and both of the check's calls.
`cluster.sh` stops it with SIGTERM right after the last stored-order command ends, while the
peers still hold their rooms, before
the evidence export (and at the latest when the step ends, also when the step dies on the way).
The step then writes:

- `browsertype.txt`: browsertype's output, one line per peer: `artifact=<id> peer=<i> sent=<n>
  skipped=<n> errors=<0|1> error="<message>"`.
- `browsertype.json`: `commit`, `docs` (the copy ids), `planned_versions` (a load step's planned
  edits and uploads of each typed document, by artifact id; `null` for a replay), `peers`,
  `rate`, `exit` (0, or 1 when a
  peer failed to connect or ended early; `null` when it gave no exit status within 120 s of the
  SIGTERM) and `sent`, `skipped` and `errors`, the sums of the peer lines (`null`, never 0, when
  there is none).

`cluster.sh` prints one line with the sums. A peer error is reported, never a step failure.

### Profiles and timings

| Profile | Step window | Hour | Replays | Refinement | Time |
| --- | --- | --- | --- | --- | --- |
| `quick` | 2 min | 5 min | 0 to 5 min | none; `all` prints one line that says so | 47 min without the replay, measured on 2026-10-28: `up` about 5 min, the seed 183 s, each reset 23 to 39 s, each 2-minute step about 3.8 min. The replay is not measured. |
| `full` | 10 min | 60 min | 0 to 39 min | until `refine.txt` is empty | About 2.8 h without the replay, and about 12 min for each refinement step. [INFERENCE] Not measured: it is the quick run's time for each step added to the full windows. Each replay adds its 39 min, its reset and up to 5 min of drain; `replay-prepare` is not measured. |

### Output files

The run directory is `${LOADTEST_CLUSTER_ROOT:-$TMPDIR/dispatch-loadtest-cluster}/<run id>/`, on
the worker pod.

| File | What it holds |
| --- | --- |
| `state.json` | Mode 600. The namespace, the run id, the storage class, the commit, the Postgres major, the deployment repository, the start time, the holder pod, the holder's PID namespace (`pid_ns`, which every subcommand but `status` and `down` must run in), every image by digest, the Postgres tier, its data volume (`postgres.volume`, `up --pg-volume`) and its settings, `dispatch_memory` (Dispatch's memory request and limit, `up --dispatch-memory`), `stored_order` (the stored-order checker: `dispatch_commit`, `built_from`, `overlay_source`, `overlay_files`, `registration`, `renderer_matches` and the sha256 of its `envoy-dispatch`), `browsertype` (the `--browsertype-commit` and the sha256 of its `browsertype`, or `null` without the flag), and the run's random credentials. |
| `loadgen` | The static `loadgen` of this checkout, which the runner also gets. |
| `envoy-dispatch` | The stored-order checker: the static `envoy-dispatch` of `--dispatch-commit`'s tree (with `--stored-order-source`'s overlay, or of `--stored-order-checker-commit`), which the runner also gets (The stored-order check, above). |
| `browsertype` | Only with `--browsertype-commit`: the static `browsertype` of that commit, which the runner also gets (Browser typing, above). |
| `seed.json`, `seed.meta.json` | The seed (The seed, above), and its migration, build commit, start time, `seed_seconds` and counts. |
| `postgres-settings.txt`, `postgres-version.txt` | Postgres's `SHOW ALL` (after `up` and after `db-size`) and `select version()`. |
| `cgroup.jsonl` | The sampler's reads: every 5 s, for each copy container (`dispatch`, `pprof`, `postgres`, `nats-0`, `nats-1`, `nats-2`, `listener`, `runner`), one line with `at` (the worker's clock), `role`, `pod`, `container`, `usage_usec`, `throttled_usec`, `cpu_max`, `memory_current`, `inactive_file` and `memory_max` (`memory.max` as the kernel writes it: the limit in bytes, or `max` for a container with no limit). A failed read, a read whose `memory.max` is neither among them, is a line with `error`, no number and an empty `memory_max`. The open-documents drive's container is sampled into its step's `drive-cgroup.jsonl` instead (Open documents, above). |
| `steps/<name>/` | One step directory (below). |
| `phases/<phase>` | The steps of each phase (`series`, `refinement`, `soak`, `replay`, `db4`, `open-docs` for the `open-docs` subcommand, and `steps` for the `step` subcommand), in the order they started. |
| `replay/` | `replay-prepare`'s inputs: `parts/` (INFRA-639's parts), `bundle/` and `bundle.unpacked.json`. |
| `replay-prepared.json` | `replay-prepare`'s record: `template`, `manifest`, `seed_dump_sha256`, `bundle_tar_zst_sha256`, `bundle_meta_sha256`, `dispatch_commit`, `dispatch_image`, `migration_before`, `migration_after`, `schema_version` (`/healthz`'s), `checksum` (`loadgen replay-checksum` of the template), `postgres_version`, `prepared_at`, and `seconds` for `inputs`, `stream`, `restore`, `migrate`, `backfill`, `quiet`, `vacuum`, `checksum` and `total`. |
| `TABLES.md` | The tables (The tables, above) of every step, in the order the steps ran. |
| `STORED-ORDER.md` | The stored-order check (above): the commit its `envoy-dispatch` was built from, the commit `browsertype` was built from, and one row for each step, in the order the steps ran, with `since`, the exit, the counts, the typed call's counts (`none` for a step that typed into no document) and the typing (`sent`, or `none`). |
| `curves/CURVES.md`, `curves/curves.csv` | One row per step: the six series (delivery latency, throughput, CPU, memory, database connections, database CPU), pool waiters, commit-order lock waiters, failed rows, the Pass table, and the control's and the 4 vCPU step's comparisons. The memory series' Go heap is `heap_live_mib_p50` and `heap_live_mib_max` ("Go heap live … (heap profile)"), the heap profile's in-use bytes from `resources.heap_live_mib`; an older run's step, whose `summary.json` holds runtime.MemStats `HeapInuse` (`resources.heap_inuse_mib`), fills `memstats_heap_inuse_mib_p50` and `memstats_heap_inuse_mib_max` ("MemStats HeapInuse … (older run)") instead, so the two metrics never share a column. |
| `curves/KNEES.md` | The knee series' failed steps, each listed as `not judged (failed: <kinds>)`, then each knee: the criteria it tripped, its bracket, the measured limit and the evidence files. |
| `curves/refine.txt` | The refinement's factors, one per line. Empty when no knee needs another step. |
| `curves/TREND.md` | Only with an hour step: the trend of Dispatch's cores, working set and Go heap over minutes 5 to 60. The heap series is `Go heap live MiB (heap profile)`, or, from an older run's `samples.json` (`heap_inuse`), `MemStats HeapInuse MiB (older run)`. |
| `upload/` | The tar parts, `cluster-load-test-<run id>-raw-<phase>.tar.zst.partNN`, each under 24 MiB, and the markers `<phase>.packed` and `<phase>.uploaded`. The run id begins with the run's date and time, so two runs of one day upload apart. The phase `results` holds `curves/`, `TABLES.md`, `STORED-ORDER.md`, and each step's `CODEPATHS.md` and `codepaths.json`. |
| `logs/` | The heartbeat's and the sampler's logs, `seed.log`, `seed-finish.log`, `replay-restore.log` (`pg_restore`'s output), and the reset record of each `redeploy`. |
| `commands/<pid>`, `hold-until` | What holds the run alive for the heartbeat: the start time of each command that registered its pid, and the epoch second a hold (`all --keep-for`, `cluster.sh hold`) ends. `down` removes the hold. |
| `heartbeat.pid`, `sampler.pid` | The daemons' pids, in the PID namespace that `up` ran in. Each daemon removes its own when it stops. |

A step directory holds the files of `loadgen run` (The step directory, above). `TABLES.md` takes
its cores and working set from `cgroup.json`. It also holds:

| File | What it holds |
| --- | --- |
| `meta.json` | Also `copy` (`copy-meta.json`, as given) and `pg_clock`: at the start and after the window, the reads, `rtt_ms_min`, `rtt_ms_p50` and `offset_ms` (Postgres's clock minus `loadgen`'s), or `error`. The delivery latency from commit spans the two clocks. |
| `copy-meta.json` | The copy at the step's start: the namespace, the run id, the step's phase (`phase`) and whether it sent reads alone (`reads_only`, which with `phase` places the step in the curves), the commit, the deployment repository, the Postgres major, the images, Postgres's version, the SHA-256 of its `SHOW ALL`, its tier, data volume (`postgres.volume`) and settings, the node CPU model in the Dispatch and Postgres containers, and each pod's node and each container's image and resources. |
| `postgres-settings.txt` | Postgres's `SHOW ALL` at the step's start. |
| `reset.json` | The reset before the step: `started`, `ended`, `seconds`, the template, the stream `ENVOY_NOTIFICATIONS` on 3 replicas, each KV bucket's replicas, and in a replay step `checksum` (`loadgen replay-checksum` of the new database before Dispatch started). |
| `pg-stats-before.json`, `pg-stats-after.json` | Postgres's write-out counters just before and just after `loadgen run`: `at`, `bgwriter` (`pg_stat_bgwriter`) and, on Postgres 17 and later, `checkpointer` (`pg_stat_checkpointer`). The difference shows a disk-bound step: checkpoints, their write and sync times, and the buffers written. A failed read leaves no file. |
| `pg-disk.json` | The Postgres data volume over the step (The Postgres data volume, above): `size_bytes`, `used_before` and `used_after` (the readings around the load), `used_peak`, `free_min`, `samples` (each reading with its `at`, or with `error` and no number when that read failed) and `threshold_pct`. A figure no reading gave is `null`, never 0. |
| `replay-prepared.json`, `last-reset.json`, `envoy-dispatch.json` | Only in a replay step: `replay-prepare`'s record, and the two files written into the runner's `LOADTEST_ROOT` for `loadgen run` (above). |
| `containers-before.tsv`, `containers-after.tsv` | Each sampled container's role, pod, container, `restartCount` and `lastState.terminated.reason`, before and after the step. |
| `step-failed.json` | Only when the step failed: `reasons`, each with `kind`, `role` and `detail`. `restart`: a container of the copy restarted during the step. `loadgen_exit`: `loadgen run` exited non-zero. `copy_back`: the step's files could not be copied back from the runner, so they are missing here and stay in the runner at `/work/steps/<name>`; a `heap.txt` that alone did not come back is no failed step, since the step is whole without it, and has no reason here: it leaves the marker file `heap-missing.txt` (below). `pg_disk`: the Postgres data volume had less than `threshold_pct` free, so the step sent no load, or the watcher stopped its load; the detail names the reading and `--pg-volume` (The Postgres data volume, above). `sampler_gap`: a container had no good cgroup read for more than 30 s in the window. `open_docs`: the open-documents drive ended with an exit status other than 0, or, beside a load, did not hold its documents before the load, or its judge named a miss or gave no verdict (Open documents, above). |
| `heap-missing.txt` | Only when `heap.txt` alone did not come back from the runner, which leaves a whole step without its heap profile (`loadgen codepaths` then shows `-` in the `runtime.MemStats` rows), never a failed step: the words of the note the step printed, written after the removal it describes and from that removal's result. One of three: both tries of that file's own stream failed and the step's other files were removed from the runner, so `heap.txt` stays there alone at `/work/steps/<name>/heap.txt`; the same with that removal failed too, so every file of the step stays at `/work/steps/<name>`; or the read of whether the runner holds `heap.txt` failed, and nothing of the step was removed there. |
| `cgroup.json` | `loadgen cgroup-merge` of `cgroup.jsonl` over the window: `window_start`, `window_end`, `window_s`, `failed` and `failures`, and for each role `pods`, `container`, `samples`, `failed_reads`, `restarts`, `cpu_max`, `limit_cores`, `cores_mean`, `cores_peak_5s`, `cpu_s`, `throttled_s`, `working_set_bytes_mean` and `working_set_bytes_max` (`memory.current` less `inactive_file`), `max_gap_s`, and `minutes` (each whole minute's cores and mean working set; `null` for a minute with a gap over 30 s). A figure the reads cannot give is `null`, never 0. |
| `loadgen.out` | The output of `loadgen run` in the runner. |
| `stored-order.txt`, `stored-order.json`, `stored-order-evidence/` | The output of `envoy-dispatch stored-order --since <window_start>` over every document after the step, and the checker's fields (`dispatch_commit`, `built_from`, `overlay_source`, `overlay_files`, `registration`, `renderer_matches`, `sha256`), `exit`, `since` and the counts of its summary line (`null` without one, never 0) and `evidence`; and the rows of each mismatched or refused document, never uploaded (The stored-order check, above). A non-zero exit is a correctness finding, not a `step-failed.json` reason. |
| `stored-order-typed.txt`, `stored-order-typed.json` | Only with `--typing`: the same two files of the call over the typed documents alone (one `--artifact <id>` each), which runs first (The stored-order check, above). |
| `browsertype.txt`, `browsertype.json` | Only with `--typing`: browsertype's output, one line per peer, and `commit`, `docs`, `planned_versions` (a load step's planned edits and uploads of each typed document; `null` for a replay), `peers`, `rate`, `exit` and the sums `sent`, `skipped` and `errors` (Browser typing, above). A peer error is reported, not a `step-failed.json` reason. |
| `open-docs.json`, `open-docs.log`, `drive-cgroup.jsonl`, `series.json`, `judge.txt`, `open-docs-judge.json`, `REPORT.md` | Only where the open-documents drive ran (`open-docs`, or `--open-docs`): its report and output, its container's samples, its series, the judge's lines and measures, and the report of the run (Open documents, above). |
| `dispatch.log`, `listener.log`, `postgres.log`, `nats-0.log`, `nats-1.log`, `nats-2.log` | Each container's log from the step's start. |
| `CODEPATHS.md`, `codepaths.json` | `loadgen codepaths` (a replay step's from `replay` and again from `collect`, with the replay's flags; every other step's from `collect`): Dispatch's CPU by entry point and by subsystem (cores = the share × the Dispatch container's `cores_mean`), its working set at the window's end split into heap by code path, heap idle retained (HeapSys − HeapInuse − HeapReleased), stacks, other runtime memory and non-Go memory (working set − (Sys − HeapReleased)), with HeapReleased, the heap the runtime has returned to the OS and so outside the working set, on a line under the table and in no row (a `runtime.MemStats` block without HeapReleased keeps HeapSys − HeapInuse and working set − Sys, with a note saying so), and the outage's 10-minute buckets beside it. |

### The pass rule and the knee rule

- `loadgen curves -series cluster|loop` is the rule a set of steps is judged by: its grid, how
  narrow a knee's bracket is refined to, the criteria of its Pass table, and whether a starved
  generator voids a step. There are two load tests and two rules, so the rule is the flag and not
  a constant: `cluster`, the default, is INFRA-598's series on a cluster copy, and reads as it
  always has; `loop` is the Verified Linux spec loop's on the deployment of virtual machines
  (Running on the deployment, below).

  | `-series` | Grid | Bracket | Criteria |
  | --- | --- | --- | --- |
  | `cluster` (default) | 1, 2, 3, 5, 7, 10 | 1.0 | (a) to (f) |
  | `loop` | 1, 2, 3, 4, 6, 8, 12, 16, 20 | 0.5 | (a) to (h), and the void rule |

- A step passes when each criterion its series judges holds: (a) committed events/s ≥ 0.95 ×
  offered; (b) requests 2xx ≥ 0.99 × sent, and sent/s ≥ 0.95 × the target; (c) delivery p99 from
  arrival ≤ 1,000 ms; (d) no container's mean cores ≥ 0.9 × its CPU limit (`cgroup.json`);
  (e) Dispatch's pool acquire waiters have a p50 of 0; (f) no failed row: no `step-failed.json`,
  and `cgroup.json` is present, not failed and holding the `dispatch` role; **(g)** no notification a loop session was owed is
  lost — every class of `events.by_class` lost 0, which is n/a for a step with no loop session
  class, and where a write on the boundary of a session's life is no loss (The spec loop's
  sessions, above); **(h)** the Cloud SQL instance's cores mean < 0.9 × its vCPUs, from
  `cloudsql-cpu.json`, which is n/a for a step on a database that is not a Cloud SQL instance and
  so has no such file. (e) is FAIL when the sampler measured no waiters: a criterion wants a
  measurement, and want of one is not a pass. (d) and (f) read the roles `cgroup.json` holds and
  not the file's being there, for the same reason: a file of no role at all, and one that sampled
  every container but Dispatch's, leave the container the test measures unread, so (d) is FAIL
  rather than a pass over the roles the file does hold, and (f) is FAIL rather than a file to
  point at.
- **The void rule** (the `loop` series): a step whose files do not show its own load generator
  keeping up is **void**: neither a pass nor a failure. That is a generator that held a cores
  mean of **0.7 or more of its own processors**, which offered what that machine could send and
  not what the step asked for, so the step measures the generator and not Dispatch; and it is
  also a step that recorded no `config.generator_role`, one with no `cgroup.json`, and one whose
  generator role carries no cores mean against its processors, since "not void" is the claim that
  the generator kept up and those steps hold nothing that supports it.
  It ends no knee bracket, it is no knee, and every renderer says `void` of it where
  another step reads yes or no — `curves.csv` carries a `void` column saying what voided it (the
  generator's role and its cores mean as a share of the machine's processors, or what the step
  did not record), and `CURVES.md`
  and `KNEES.md` list each void step under the Pass table. What a reader does with a void step is
  run it again, on a larger generator or with the generator recorded; it measures nothing until
  then. The generator is
  `summary.json` `config.generator_role`, from `loadgen run -generator-role vm-<host>`, and never
  a `vm-` role of `cgroup.json` read by its name: the application VMs report a `vm-` role of their
  own, so only the run that sent the load knows which machine sent it, and a series whose steps
  ran on different generators still reads right. A step naming a role its `cgroup.json` holds no
  series for is an error, not a step that can silently never be void.
- **The set-aside rule** (every series; The set-aside rule, above): a step whose `summary.json`
  carries `set_aside` — its generator sent more than a tenth over a second's schedule, or a kind it
  was to send recorded nothing scheduled — is **set aside**: neither a pass nor a failure.
  The Pass table and `curves.csv`'s `passes` read `set aside`, `CURVES.md` and `KNEES.md` list it with why, and it is no knee and ends no bracket.
  A step from before the rule carries no `set_aside` and reads as it always has.
- A step's factor is `loadgen run -loop-factor`, which `summary.json` records as
  `config.loop_factor`: the factor of its series' grid that the step stands at, which is where
  `curves` draws it. Without it the factor is the step's own rates over the cluster series'
  baseline (requests/s ÷ 60, or events/s ÷ 4), which is no baseline at all for a series whose
  steps each offer their own rates.
- The knee series is the grid and refinement steps, in factor order. A knee is a step of it that
  fails after the previous judged step passed, or the series' first judged step when it fails. A
  failed step is not judged: it gives no number, so it is neither a knee nor the end of a bracket,
  and `KNEES.md` lists it as `not judged (failed: <kinds>)`. Its row still shows FAIL on (f) in
  the Pass table, and a refinement never asks for its factor again. The control, the hour and the
  4 vCPU step are judged, but are not in the series.
- Where a step sits comes from the run, not from its name. With a `meta.json` `copy` that names
  the phase (the cluster step's `copy-meta.json`): the hour is the phase `soak` or a window of an
  hour or more; the 4 vCPU step is a copy whose Postgres has fewer than 16 vCPUs
  (`copy.postgres.cpu`, the knee series' tier); the control is a step the run marked `reads_only`,
  one that offered no event, or one that drove none of this series' load — for a series whose
  steps each offer their own rates (the loop series), a step whose summary carries no
  `config.loop_factor`, which reads factor 0 (`droveNoSeriesLoad`); every other step is in the
  knee series. Without such a copy (a `run-step.sh` run on the local stack, a `vm.sh series`
  run, which passes no copy, or a run from before `cluster.sh` recorded the phase, whose `copy`
  names the series' tier for every step) the step's name says it: `-hour`, `-db4`, `-reads`; and
  a step that drove none of the series' load is the control there too (`droveNoSeriesLoad`).
  The name is the row's label either way.

### Differences from production

- The commit is `--dispatch-commit`. INFRA-598's run measures 9b92ac14, not the outage's 35efd326:
  #2302's pipelined outbox and 64-connection pool, and every other change of
  `git log 35efd326..9b92ac14 -- packages/envoy/cmd/dispatch packages/envoy/internal/dispatch`.
- GOMAXPROCS is 16, from the container's CPU limit, as in production.
- No cloud-sql-proxy sidecar (0.14 to 0.19 cores in production, BG-11).
- Postgres runs in a pod, not in Cloud SQL, with `track_commit_timestamp` on and the commit-time
  trigger. A setting that Cloud SQL's documentation does not give stays at PostgreSQL's default.
  JIT is off (`jit=off`), as in Cloud SQL, whose features page lists LLVM JIT compilation as
  unsupported; at PostgreSQL's default, on, INFRA-1950 measured JIT at about 1,330 ms of a
  1,350 ms references statement.
- The copy's database carries only Dispatch. Production's instance also serves the secrets broker
  and Legion's daemons. No synthetic load stands for them, also not on the 4 vCPU database.
- Dispatch reaches NATS directly, not through the tailnet SOCKS5 proxy.
- NATS has no auth, and runs on three pods, not on one e2-small VM.
- Header identity, not cookies. No tailnet front door.
- Dispatch's identity at the listener is a token `up` mints for the copy's own issuer, served inside
  the namespace, not the kubelet's projected token of the cluster's issuer. The listener
  verifies it with the same code; it reads the key set from inside the namespace (Dispatch's
  identity at the copy's listener, above).
- `meta.json`'s `pg_clock` gives the copy's Postgres round trip, not that of production's proxy
  path.
- The node CPU model is read in the containers. Production's machine type is not readable by the
  worker: nodes are outside the Role.
- The curves use the harness's synthetic data set (1,000 issues, specs of 4 to 50 KB) and its event
  mix from INFRA-512's counts (5 write kinds), not every event type of production.
- The replay: reads assumed at ρ = 1; the edit and upload split assumed at U = 0.25; version
  history that holds the 22:55 text with a marker line; anchors placed on a substitute sentence
  where the logged quote is gone; not the 22:47Z restart's cold rooms; not other projects' writes
  (2.6% of the window); not browser tabs beyond 2 streams; no embeddings. `cluster/replay-residual.md`
  lists every difference, and `codepaths` prints it under the residual of each replay.
- The database's disk is a claim of `up --pg-volume` (default `100Gi`) on `--storage-class`
  (`premium-rwo` for GKE). Production's
  Cloud SQL disk is 14.7 GiB of PD_SSD. So the IOPS ceiling differs. Each step and replay records
  Postgres's write-out counters before and after it (`pg-stats-before.json`, `pg-stats-after.json`:
  `pg_stat_bgwriter`, and `pg_stat_checkpointer` on Postgres 17 and later), so a disk-bound step
  shows in them.

### An image for a commit

`up` resolves `--dispatch-commit` to `ghcr.io/cybermonklabs/legion/envoy:<full sha>` by digest. A main
commit that touches the image's inputs (`packages/envoy` among them) gets its image on push. A
branch head gets one from:

```bash
gh workflow run release-envoy-listener.yaml --ref <branch>
```

That run builds and smoke-tests the branch head's images, pushes nothing itself and releases nothing
off main. Once it ends green, `.github/workflows/image-candidate.yaml` pushes its image as
`envoy:<sha>`, a few minutes later; the image carries no attestation. `up` refuses a commit with no
image before it creates anything. It names the commit and the newest first-parent ancestor on main
that has an image.

### Clean up after a killed run

A run killed with no `down` leaves the copy and the lock. Its heartbeat stops (and its sampler
within 60 s of that). 15 min later, `up` in that namespace says:

```text
that heartbeat is older than 15 min, so the holder is stale: pod <pod>, issue <KEY>.
confirm with issue <KEY>'s holder that run <id> is abandoned before you clear it (ask on <KEY>: a
kept run holds its copy for typing steps and replays, and the down below deletes it).
once they confirm, clear its copy and the lock with: cluster.sh down --namespace <ns> --run <id>
```

A stale heartbeat is not proof that the run is abandoned: a run that `all --keep` held may have
outlived its `--keep-for`, and its copy holds an hour of seeding and the steps its issue is
measuring. Ask that issue's holder first (`dispatch ask --issue <KEY>`, or a comment on it); when
they confirm, run the command:

```bash
packages/envoy/loadtest/cluster/cluster.sh down --namespace <ns> --run <id>
```

It deletes everything labelled with the run id and the lock, and prints the empty listing. `down`
without `--run` refuses to remove the lock of another run. A holder who needs the copy for longer
runs `cluster.sh hold --namespace <ns> --for <duration>` instead, which keeps the lock fresh.

A step whose `cluster.sh` command is killed (SIGKILL, an OOM, an interrupted worker turn) leaves
its runner job going in the copy: `loadgen run` (job `step-<name>`, or `replay-<name>` for a
replay) and, with `--typing`, `browsertype` (job `typing-<name>`) run in the runner pod until they
end by themselves, after the step's window, grace and drain. They keep sending load to the copy
meanwhile, so a step started before then measures both. The run's daemons stop on their own; the
jobs do not. `down` ends them with the runner pod. To keep the copy, stop each job by the pid it
recorded, then start the next step:

```bash
kubectl -n <ns> exec runner -c runner -- sh -c 'kill -TERM "$(cat /work/logs/step-<name>.pid)"'
kubectl -n <ns> exec runner -c runner -- sh -c 'kill -TERM "$(cat /work/logs/typing-<name>.pid)"'
```

`kubectl -n <ns> exec runner -c runner -- ls /work/logs` lists the jobs; a job whose `.rc` file
exists has ended.

A killed `open-docs`, `step --open-docs` or `replay --open-docs` also leaves the open-documents
drive's Job (`drive`, `manifests/drive.yaml`) running until its `activeDeadlineSeconds` (keeping
its sockets open and typing on the copy), and then Failed until deleted, which blocks any later
drive of the run because the Job has the fixed name `drive`. `down` removes it with the run; to
keep the copy, delete it before starting another drive:

```bash
kubectl -n <ns> delete job -l dispatch-loadtest/run=<run>,dispatch-loadtest/role=drive
```

What the killed step leaves on the worker's own pod needs nothing: its disk watcher, its wait on
the runner job and the drive's sampler loop hold the step shell's pid and start time, and each
ends at its next poll (30 s, 15 s and after an open stream ends with its pod) once that shell is
gone, recording nothing in the dead step's directory and stopping no job. That matters because
step names, job names and pods repeat across runs: an orphan that went on polling would, at the
dead step's deadline, `kill -TERM` the pid `/work/logs/step-<name>.pid` holds in whatever pod is
then named `runner` — a later run's step of the same name — or sample a later drive into an old
step's file.

The same names are why nothing of one run touches the copy once the lock names another: before
it stops a runner job, removes a step's files or its browser typing document list from the
runner, copies that list in, scales
`dispatch` or `listener`, resets the runner's own directories or streams the replay's bundle into
it, or streams, restores or removes the replay dump in `postgres-0`, `cluster.sh` reads the lock
and leaves all of it alone when the run there is not its own, saying which copy it left. That
guard fails closed: a read of the lock that fails is tried three times, 2 s apart, and once
every try has failed the run stops and removes nothing there either, since a lock it cannot read
may name another run; the note that says so carries the words of that last failed read, which is
all anyone is told about it. Failing closed is to act on nothing this time, not to stop
watching: a step's disk watcher and its wait on the runner job, the two that keep polling,
record nothing and stop no job at a poll where no read of the lock answered and read it again at
the next poll, while a lock that names another run ends them. A step that ends because its wait
found the lock renamed therefore stops no typing job and deletes no document list of the run
that holds the namespace now.

A runner pod that can take no exec at all is the other way a step could hold the namespace for
ever: an OOM kill, an eviction, a `delete` or the 12 h `activeDeadlineSeconds` of the runner
pod itself leaves every `kubectl exec runner` answering `cannot exec into a container in a
completed pod`, so past its deadline the step's wait can neither stop the runner job nor read
that job's `.rc`. Each step of that stop is bounded by 120 s instead: no SIGTERM delivered
within one of the deadline, no SIGKILL within two of the SIGTERM, or no exit status within one
of the SIGKILL ends the wait non-zero, naming the pod it could not reach. The step
command then ends under `set -e` — its `EXIT` trap stops the disk watcher and the browser
typing — so no command of the run is live, the heartbeat stops, and the lock ages into the
stale state above instead of being renewed while no load runs. The disk watcher is bounded the
same way from the other side: a kill `kubectl` refused has it try again at its next poll, and
the TERM `pg_disk_watch_stop` sends at the end of the step ends it at its next check, between a
failed kill and the nap that would follow it included.

## Running on the deployment

`vm/vm.sh` runs the spec loop's load on the deployment of [INFRA-988](dispatch://INFRA-988): the
virtual machines its deployment file names and a Cloud SQL instance of its own
([INFRA-1051](dispatch://INFRA-1051)), driven from a Legion worker pod over ssh.
`cluster/cluster.sh` is the model — the same subcommands, the same flag parsing and refusals, the
same run directory — and only the deployment changes, from a Kubernetes namespace to a set of
virtual machines and a managed instance. The machines and the instance are INFRA-1051's to create
and to remove: no subcommand creates, resizes or removes one.

Every subcommand needs `--config`, the deployment file (below); there is no default. After `up`,
a subcommand takes the run named in `<root>/current` unless `--run` names another. The run
directory is `${LOADTEST_VM_ROOT:-$TMPDIR/dispatch-loadtest-vm}/<run id>`, on the worker pod:
`state.json` (mode 600), the run's own OS Login keypair with the `oslogin.imported` record of
when that key was last imported, `cgroup.jsonl`, `steps/`, `curves/` and `logs/`.

| Subcommand | What it does |
| --- | --- |
| `up --config FILE [--run ID] [--loadgen PATH]` | Starts every container of the specification below by image digest, each on the machine the file puts it on, with its CPU and memory limits and nothing silently defaulted, installs `loadgen` and the stub embedder on the load machine, makes the database `cloudsql.database` names when the instance does not hold it yet, and waits until Dispatch answers `/healthz`. It makes the run directory and names the run. |
| `check --config FILE [--run ID]` | The read-back: every container's CPU, memory and image, Dispatch's network mode, the instance's own settings from the Cloud SQL Admin API, every machine's run-time limit from the Compute API, every endpoint setting of every container, and that each production address the file names is refused from every machine. One markdown table of expected beside found, and exit 1 on any difference. |
| `seed --config FILE [--run ID] [--embed-timeout 8h] [--workers 8]` | Both seeds a step draws on: `loop-seed-plan`, `loop-seed-write` on the load machine, `loop-seed-check`, `loop-seed-export`, then the baseline population's own seed (`loadgen seed` on the load machine, into `paths.remote_work`/`seed.json`), then `seed-finish` with the embedding gate, whose one wait covers the items of both seeds; each phase's wall clock and the gate's coverage progress in `<run>/seed.json`; then the template database. A deployment is seeded once and every later run adopts that seeding (below). A phase is idempotent: a `seed.json` already on the load machine with the deployment's own shape — projects, and at least `load.baseline.sessions` issues, each with a key and its route — is left as it is rather than written a second time. |
| `reset --config FILE [--run ID]` | The whole reset (below), its duration recorded. |
| `step --config FILE [--run ID] NAME FACTOR [--duration 10m] [--warmup 30s]` | One step: the reset, the VM sampler, the profiling tunnel (below), Postgres's own collectors (below), `loadgen run` at FACTOR, then `cgroup-merge`, `cloudsql-cpu` and `tables`. Every profile of the window is `loadgen run`'s own, taken through the tunnel; the driver reads nothing of Dispatch's profiling port (below). A step stopped before its window is out takes its remote work with it (below). |
| `series --config FILE [--run ID] [--duration 10m] [--long 60m] [--long-warmup 5m]` | The baseline, 1x and 2x at `--long` after a `--long-warmup` warm-up, then the grid 3, 4, 6, 8, 12, 16 and 20 at `--duration`, stopping at the first failing step, then the refinement `loadgen curves` asks for until `refine.txt` is empty. |
| `collect --config FILE [--run ID]` | `loadgen curves -series loop` over the run's steps, in the order they ran, into `<run>/curves`. |
| `down --config FILE [--run ID]` | Stops every container and the stub embedder, and removes the run's credential files from the load machine. The machines and the instance are left alone. |

```bash
packages/envoy/loadtest/vm/vm.sh up --config <deployment file>
packages/envoy/loadtest/vm/vm.sh check --config <deployment file>
packages/envoy/loadtest/vm/vm.sh seed --config <deployment file>
packages/envoy/loadtest/vm/vm.sh series --config <deployment file>
packages/envoy/loadtest/vm/vm.sh collect --config <deployment file>
```

A step whose machine is stopped is discarded, never recorded: each machine stops itself 72 hours
after it starts, and a machine that is gone is no Dispatch failure. `step` reads every machine's
Compute status before the reset and again after the load; any one of them not `RUNNING` removes
the step's directory, names the machine that stopped, and ends the step with status 3, which
`series` reports and stops on.

**A deployment is seeded once, and every later run adopts that seeding.** The seed is hours of
writes — twelve on this deployment — and the template database is named once on the instance, so
`seed` on a run that holds no record of its own, against an instance that already holds the
template `cloudsql.template` names, writes nothing: it proves the deployment really is seeded,
records in that run's `<run>/seed.json` the template it adopted and that it adopted rather than
wrote it, and exits 0. The proof is read, never assumed — the template's own loop seed id map
(`public.loadtest_loop_ids`) and the issues of the production seed's projects, counted in the
template, and both seed files on the load machine, `seed.json` of the shape a step reads and
`loopseed.seed.json` with its proposals — and a deployment missing any one of them is refused by
the name of that part, with the reminder that `seed` writes a seeding only on a deployment that
holds no template. A run that already holds its own `<run>/seed.json` is refused as before.
Before this, a second run of a seeded deployment could never run a step: `up` made the run,
`step` refused it (`no <run>/seed.json: vm.sh seed first`), and `seed` refused to write that
record because the instance already held the template, so the only way through was dropping the
template and seeding again — twelve hours. A replaced pod, a machine Google stopped at its
72-hour limit, a rehearsal beside a real run and an operator picking the work up tomorrow each
make a new run.

`vm.sh` needs `ssh`, `ssh-keygen`, `curl`, `jq`, `psql`, `tar`, `gzip` and `loadgen` on the worker
pod, and `nc` on the machines.

### The machines, and the containers on them

`vms` takes any number of machines, each one `{"host": ..., "instance": ...}`: the address the
other machines reach it at, and its Compute instance name. `containers` says which of them each
container of the specification below runs on. The deployment this was written for has three — an
application machine, a load generator, and a machine of their own for NATS and the hub listener,
which is production's own shape — and a file that keeps NATS on the application machine describes
a deployment of two just as well.

Two machines have a role the script's own work depends on, and the file names both:

- **the load machine**, `load_vm`: `loadgen` is installed there, both seed writers — `seed` and
  `loop-seed-write` — and every `loadgen run` run there, the stub embedder serves from there,
  `paths.remote_work` is there (both seeds among its files), and
  the near end of a step's profiling tunnel listens there;
- **the machine Dispatch runs on**, which `containers.dispatch` names, so the file says it once
  and cannot say it twice over: it is the far end of that tunnel, the machine a step fetches its
  profiles from, and the machine the stub embedder's certificate is copied to.

A container `containers` places nowhere, a container it places that this deployment does not run,
a container placed on a machine `vms` does not name, a machine no container runs on, and a
`load_vm` that is no machine of the file are each refused **by name**, before anything is started.
Everything that walks the machines follows the file: `up`'s mount of each remote root, `check`'s
read-back, the sampler's `-vm` arguments, `down` and the reset's restarts.

### Reaching the machines: OS Login

The machines carry `enable-oslogin` and `block-project-ssh-keys`, and a Legion worker pod's Google
identity is a federated Kubernetes principal with no POSIX profile of its own, so no key of the
pod's authenticates anywhere. Before it reaches a machine, each subcommand:

1. mints an access token for `login_service_account` — the account that holds
   `roles/compute.osAdminLogin` on the machines — at `iamcredentials`, with the pod's own metadata
   token;
2. imports the run's public key for that account at `oslogin`, with an expiry of 24 hours, and
   records the second it did so in `oslogin.imported` beside the keypair, which is where the
   work that follows reads how much of that life is left;
3. reads that account's POSIX user name from its login profile;
4. runs every ssh as `ssh -F /dev/null -i <the run's private key> -o
   StrictHostKeyChecking=accept-new -o UserKnownHostsFile=<the run directory>/known_hosts <that
   user>@<the machine's host>`, so no `~/.ssh/config` of the pod's can change where an ssh goes
   or who it goes as, and no `known_hosts` of the pod's decides what the run trusts. The
   machines are made by a merge and this pod has never met them, so there is no host key to have
   known beforehand: `accept-new` takes each machine's key the first time and refuses it if it
   changes while the run lasts, which is the part worth refusing, since a machine replaced
   mid-series is not the machine the earlier steps measured. `docker` on a machine runs under
   `sudo`, because that user is not root and the docker socket is.

The keypair is the run's own, made once under the run directory, mode 600, and copied nowhere; a
second `up` of one run imports the key it already has. The minted token lives in one shell
variable and reaches no log, no command line another process can list — `curl` takes the
`Authorization` header on its standard input — and no file the run keeps. A refusal names which of
the four steps failed and what the endpoint answered, and `up` refuses before it starts anything.

Twenty-four hours outlasts a subcommand, not a run. A `series` of hour-long steps and a `seed`
whose embedding gate waits eight hours are each **one process** that can outlive the key it
imported when it started, and a key that expires part way through refuses every ssh after it
with `Permission denied (publickey)` — which `check` reads back as containers it cannot see
rather than as a key it cannot use, which is how this was found. So every step (`run_step`) and
every seed phase (`seed_phase`) begins by reading `oslogin.imported`, and imports the same
public key again, with the same 24-hour expiry, when under two hours of its life is left. The
expiry stays at 24 hours, the keypair is still made once per run, and the key is never imported
again while it is good: the cost is one more call to the OS Login API per step or phase, at
most, and none at all for a run that finishes inside the day.

Because `vms.<name>` no longer carries a user, the file names a host and an instance alone. The
profiling tunnel is the exception that proves it: its command runs **on the load machine**, not
on this pod, so `vm.sh` puts the run's own private key on that machine for the life of the run
and appends `-i <that file>` to the command, with the run's own `known_hosts` under
`accept-new` (The profiling tunnel, below). The deployment file names no key of its own.

### Where the deployment's credentials go

`ps -eo args` on this pod, and on any machine an `ssh` carries a command to, lists every argument
of every process, so a credential of the deployment is not one:

- **Every container's settings** go in an environment file of mode 600 on its own machine,
  written over `ssh`'s standard input and given to `docker run` as `--env-file`, so Dispatch's
  `DATABASE_URL`, its agent token, the listener token and the embedder's key are no arguments of
  `docker`.
- **The credentials of the commands that run on the load machine** — the Dispatch agent token,
  the listener token, the Postgres URL with its password and the embedder's api-key — go in
  files of mode 600 under the run's own directory there, `<paths.remote_work>/runs/<run id>`,
  written the same way; `seed`, `loop-seed-write` and `loadgen run` are given `-token-file`,
  `-listener-token-file` and `-pg-file`, and the stub embedder `-key-file` (The guard, above).
  The endpoint flags that are addresses alone stay on the command line.
- **The profiling tunnel's identity** — the run's own OS Login private key — goes in a file of
  mode 600 in that same directory, put there by the first `step` that opens a tunnel, because
  that tunnel is an `ssh` the load machine runs itself (The profiling tunnel, below). It is the
  one credential there that reaches all three machines, and `down` removes it with the rest.
- **The credentials of the seed's phases that run on this pod** — `loop-seed-check`,
  `loop-seed-export` and `seed-finish` — go in files of mode 600 under the run's directory
  here, given as `-pg-file` and, for the embedding gate, `-token-file`. Each is removed when the
  seed ends, whatever ends it, so the run directory this pod keeps holds no credential.
- **`psql`** is given the instance's URL without its password and reads the password from a
  passfile of mode 600, written under the run directory for that one call and removed with it.
- **The minted OS Login token** reaches `curl` on its standard input (above).

No credential of the deployment is an argument anywhere, on either machine. `down` removes the
run's own directory from the load machine with every credential file in it, and says so: a
deployment that is turned off should leave no token, no api-key and no database password on a
disk that outlives it. The containers' environment files are their machines' own and stay with
them, as the machines and the instance do (`dispatch://INFRA-1051`'s merge removes those).

#### What reads each file on a machine, and at what mode

Mode 600 is a credential's: the writer's own and nobody else's. A container runs as a user of its
own, not as the ssh user this script writes as, so a path a container opens for itself needs more
than that. The stub embedder's certificate — the one such file `put_file` writes — went in at 600
once, and Dispatch, which reads it through `SSL_CERT_FILE`, opened nothing, trusted nothing, and
answered every embedding of the seed `tls: bad certificate` — 12,412 of them, with the whole
seed's embedding gate hanging on it — while the certificate itself was correct in every other way
([INFRA-988](dispatch://INFRA-988)). The local stack cannot show that defect at all: there
Dispatch runs as the user that writes the file. So `put_file` takes the mode its file's own
reader needs, and these are the readers:

| Path on the machine | Read by | Mode |
| --- | --- | --- |
| `paths.cert`, mounted read-only at `/etc/ssl/stub-embed.pem` in `dispatch` | the Dispatch container, **as its own user**, through `SSL_CERT_FILE` | 644 — a certificate is public, and a 600 one is unreadable to every user but the ssh user that wrote it |
| `paths.nats_store`, mounted at `/data` in `nats` | the NATS container, **as its own user**, as its JetStream store | 755 — `up` makes it with `mkdir` under the machine's own umask, never with `put_file`, so it is no owner-only directory |
| `<paths.remote_root>/env/<container>.env`, given as `--env-file` | `docker`, as **root**, before the container starts | 600 — it holds the credentials above, and no container user reads it |
| `<paths.remote_work>/runs/<run id>/<name>` | the command on the load machine it is given to as a `-…-file` flag, as the ssh user that wrote it | 600 |
| `paths.remote_loadgen` | the load machine, which executes it | 755 |

`vm/vm.test.sh` reads every one of those modes off the file itself after an `up`, and takes the
paths handed to a container out of the `docker run` calls `up` made rather than from a list of its
own, so a file that lands at the wrong mode fails the suite however the mode came to be applied.

### The deployment file

Nothing of the deployment is named in the script. Every machine, address, port, image, credential
and production address comes from the JSON file `--config` names, because the deployment's own
shape has changed twice under this issue and will change again. It is one object, and
`packages/envoy/loadtest/vm/deployment.example.json` is one: every key the script reads, each
optional one at its own default, with placeholder machines, addresses and credentials
throughout. Copy it and edit it:

```bash
cp packages/envoy/loadtest/vm/deployment.example.json my-deployment.json
```

The example is the only copy of the shape: `vm/vm.test.sh` reads the keys out of `vm.sh`'s own
`cfg` filters and fails when the example carries a key the script never reads, or lacks one the
script does. What the example cannot carry is why each key is there, which is below.

- `cloudsql.expect` is read as it is written: each key is a path into the Cloud SQL Admin API's
  answer and each value what that path must read, so a change of production's instance is a change
  of this file and not of the script.
- `production_addresses` are the addresses the deployment may never reach; `check` proves each one
  refuses a connection from every machine.
- `load` holds what a step sends. A step drives two populations at once, because the question
  INFRA-988 asks is whether production Dispatch carries the spec loop's load on top of
  production's own usual traffic. The baseline population is INFRA-598's 1x, which every step
  carries as it is: its writes are drawn from `seed.json`'s issues with `baseline.event_mix` and
  its reads from the production routes `loadgen run` holds embedded. The loop population's rates
  are multiplied by the step's factor: its writes are drawn from `loopseed.seed.json`'s
  proposals with `loop.event_mix` and its reads from `loop.route_mix`. So a step at factor F
  sends `baseline.events + loop.writes × F` events a second, of which `baseline.events` are
  production's own, `baseline.requests + loop.reads × F` requests a second, of which
  `baseline.requests` are production's own, `baseline.sessions` flat sessions and
  `loop.unit_starts × F` unit starts a second. Its defaults are `{"baseline": {"events": 4,
  "requests": 60, "sessions": 400, "event_mix": "production-2026-10-26"}, "loop": {"writes":
  3.5, "reads": 38.5, "unit_starts": 1.75, "event_mix": "spec-loop-2026-11-03", "route_mix":
  "routes-spec-loop-2026-11-03.txt"}, "unit_life": "5m", "driver_topics": 614,
  "receipt_deadline": "1s"}`. Every step names both seeds, both event mixes and both portions,
  factor 0 included: a step at factor 0 is the baseline alone because the loop's share of its
  rates is 0, and `loadgen run` counts the two populations apart and together, so the report
  shows production's own writes beside the loop's at every factor.
- `loop.route_mix` is a file, and the step reads it where the load runs. A bare name, such as
  the loop's own `routes-spec-loop-2026-11-03.txt`, is read from `packages/envoy/loadtest`, the
  directory holding the committed mixes; a value that starts with `/` is a path on the pod that
  drives the run, taken as given. The step puts that file in `paths.remote_work` on the load
  machine, once per run, and gives `loadgen run` `-route-mix <that copy>`, because `loadgen`
  opens the file on the machine it runs on. A `route_mix` that names no file on the driving pod
  is refused with the deployment file's other values, before a container or a step is touched:
  an hour-long step that starts without its mix dies in its first second. An empty `route_mix`
  names no file and leaves the loop's reads to `loadgen`'s own committed
  `routes-2026-10-26-1719Z.txt`. The baseline population has no `route_mix` of its own:
  `-route-mix` carries the loop's reads alone, and production's reads are the routes `loadgen`
  holds embedded.
- `paths.stateful_dir` is the directory under `/mnt/stateful_partition` that `up` bind-mounts at
  `remote_root`, on every machine, at every run. The machines run Container-Optimized OS, where
  `/var` is mounted `noexec`, so a `loadgen` copied under `/var/lib/...` cannot be executed and
  every step would fail at its first command. `up` makes that directory with `sudo`, mounts it
  where it is not mounted already, remounts it `exec,nosuid,nodev`, gives it to the ssh user,
  reads the mount table back, and refuses before it starts anything when the root is not mounted
  or still reads `noexec`. The mount is the harness's and not the deployment's, so `check`'s
  table has no row for it, as it has none for the profiling tunnel. Its default is
  `remote_root`'s own last element, so a deployment that moves `remote_root` does not silently
  share one backing directory with another.
- The other optional keys and their defaults: `ssh_command` `"ssh"`, `ports.pprof_tunnel` `16060`,
  `pprof_tunnel_command` `"ssh -N -o BatchMode=yes -o ExitOnForwardFailure=yes"`, `paths.loadgen`
  `"$LOADTEST_ROOT/bin/loadgen"`, `paths.remote_loadgen`, `paths.remote_work`,
  `paths.nats_store`, `paths.cert`, `paths.cgroup`
  `"/sys/fs/cgroup/system.slice/docker-%s.scope"`, `pprof_url` (the profiling endpoint the
  sampler is given when no step tunnel stands in for it, `http://<the host of Dispatch's
  machine>:<ports.pprof>`), `embed_tokens_per_minute` `1000000`, production's own quota, and
  `token_url`, `sqladmin`, `compute`, `iamcredentials` and `oslogin`, the Google endpoints, for a
  test server.

### The containers

`up` starts these and `check` reads them back. Every container is started by image digest, never
by a tag, so a run can name the bytes it measured. Which machine each one runs on is no part of
this table: `containers` in the deployment file says it (The machines, and the containers on
them, above):

| Container | CPU | Memory | Other | What it reads off its machine's disk |
| --- | --- | --- | --- | --- |
| `dispatch` | 16 | 32 GiB | `DISPATCH_PPROF_PORT`, host networking, the entrypoint `envoy-dispatch` | `paths.cert` read-only at `/etc/ssl/stub-embed.pem`, mode 644, as its own user; its environment file, mode 600, read by `docker` as root |
| `auth-proxy` | 200m | 256 MiB | | nothing: its arguments are addresses alone |
| `dispatch-listener` | 500m | 512 MiB | | its environment file, mode 600, read by `docker` as root |
| `nats` | none | none | JetStream, its store on its machine's disk | `paths.nats_store` at `/data`, mode 755, written as its own user |
| `hub-listener` | none | none | | its environment file, mode 600, read by `docker` as root |
| `load-listener-1` to `-4` | 500m | 512 MiB | The listeners the loop's sessions register on: the unit sessions round-robin over the first three and the driver takes the fourth | its environment file, mode 600, read by `docker` as root |

NATS and the hub listener have no limit, as production's hub VM gives its two processes the whole
machine. Dispatch's container names its own entrypoint because the Envoy image carries four
binaries and its entrypoint is `envoy-listener`: without `--entrypoint envoy-dispatch` that
container runs a second listener, which on a machine with host networking binds the port the
real listener already holds and exits "address already in use".

Production's 8 GiB ephemeral limit — the setting that exists because Autopilot's 1Gi default
evicted production's Dispatch — has no form here. `docker` takes such a limit as `--storage-opt
size=`, which the daemon on these machines refuses ("`--storage-opt` is supported only for
overlay over xfs with 'pquota' mount option": their overlay is over ext4), so Dispatch's
writable layer is bounded by the machine's own disk instead. That is a difference from
production, and the report names it; `check` reads back the network mode alone.

Dispatch's identity is `DISPATCH_IDENTITY=header:X-Dispatch-User` with
`DISPATCH_IDENTITY_HEADER_TRUSTED=1` and a shared agent token, as `stack.sh` sets them: the
deployment has no front door, no Tailscale and no OAuth, and the report says so. Its embedder is
`loadgen stub-embed` on the load machine, which `up` starts **before** Dispatch, because Dispatch
reads the stub's certificate at startup (`SSL_CERT_FILE`) and a Dispatch started before it has
nothing to trust (The embedding gate and the stub embedder, above). `check` proves every endpoint
setting of every container, and a setting whose value is a credential by its presence alone, so no
token reaches its table.

Dispatch's own environment carries `ENVOY_MACHINE_ID=dispatch` and `ENVOY_ALLOW_REMOTE_NATS=1`
too, because NATS runs on a machine of its own here: without that variable every connect
refuses a NATS server that is not this machine's and the process exits
(`internal/bus/reach.go`). The wait on `/healthz` that follows reads `.ok and .nats`, as
`stack.sh`'s `dispatch_healthy` does — the body carries no `status` field, and a Dispatch whose
database is up but whose NATS is not would serve the API while every notification of a step went
nowhere. Each poll reads the container's state first and refuses at once, printing the last 20
lines of its log, when it is no longer running: that log is where every reason Dispatch refuses
to start is written, and waiting out the bound tells a reader nothing it does not already know.

### The reset

Every step starts from the same state. `reset` stops Dispatch and the listeners, drops the
database and makes it again from the template, restarts NATS on an emptied JetStream store, then
starts the four load listeners, the Dispatch listener and Dispatch, and waits on `/healthz`. The
NATS and listener restart is part of it because the listener keeps interests, sessions and role
claims in NATS KV, and every unit session leaves a durable consumer with a 72-hour inactivity
threshold: without it, step N+1 would start with step N's consumers.

Stopping those containers does not detach what they left on the instance. Dispatch and the
listeners reach it through the Cloud SQL Auth Proxy container on their own machine, which the
reset leaves running, and `docker rm -f` takes a container's sockets with it without sending the
server a Terminate, so every session the proxy opened for that container stays attached, idle,
until the proxy notices that its client has gone. PostgreSQL drops and renames no database while
a session is attached to it (`database "dispatch" is being accessed by other users`), and `with
(force)` is no answer to that on its own: it signals the attached backends and then waits five
seconds of the server's own, and refuses the whole statement when they outlast those seconds.
That is what ended this issue's series at its 3x step, with 274 sessions still attached
(dispatch://INFRA-988).

So the reset's drop, and the seed's rename of that same database to the template, clear the way
before the statement: up to `DB_FREE_SECONDS` (60 s) for the sessions to go by themselves, read
from `pg_stat_activity` every 2 s, since a session the proxy closes ends tidily; then a
`pg_terminate_backend` pass over that database for whatever outlasted the wait, and
`DB_TERMINATED_SECONDS` (15 s) for the backends it signalled to go; then the statement itself,
the drop still `with (force)` for a session that attached behind the pass. A drop or a rename
the instance refuses even then refuses the command by name, with the number of sessions it read
for that database at that moment, rather than leaving a series to die halfway through its grid.
The template needs none of this before a step's database is copied from it: no container of the
deployment is ever given its name.

The store is the NATS container's to write and the driver's to clear: that container makes
`jetstream/` inside it as root at mode 700, which the ssh user cannot descend into, so `reset`
removes the store with `sudo` and makes it again as the ssh user at the mode `up` leaves it at
(dispatch://INFRA-988).

### The profiling tunnel

Dispatch's profiling port binds `127.0.0.1` only (`cmd/dispatch/pprof.go`), and Dispatch runs with
host networking, so that port answers on its own machine's loopback and nowhere else. What a step
reads there:

- The CPU profile of a step's window (`cpu.pprof`) is `loadgen run`'s own, taken through the
  tunnel below at its window's start. The driver asks for none: Go serves **one CPU profile at
  a time** (`cpu profiling already in use`), so a second request beside loadgen's is answered
  `500`, and a driver that got in first would take the profiler and leave loadgen's
  window-exact profile refused instead. A step whose tunnel died under it therefore keeps no
  CPU profile at all.
- The three state snapshots (`goroutines.txt`, `heap.pprof`, `heap.txt`) are `loadgen run`'s
  own too, read through the same tunnel at the end of its own window, directly after the CPU
  profile of that window (`run.go` `step.profile`). The driver reads none of them either, and
  that is what leaves the window one owner. Its clock starts when it forks the load's `ssh`,
  and `loadgen` opens its window seconds later — after its stack check, its dashboard probe,
  a 5 s `box_busy` read and the registration of every session — so a driver reading "at the
  window's end" read inside the window it was measuring: a stop-the-world goroutine dump and
  a 500 MB `heap?debug=1` render inside `loadgen`'s own CPU profile, and three files a healthy
  step then dropped for `loadgen`'s own, which are the ones it keeps (dispatch://INFRA-988).
  `profiles.txt` in the step directory names the writer of each of the four files and what it
  covers, and names `none` with the reason for one the step does not hold.
- The 5 s sampler inside `loadgen run` reads Dispatch's goroutines, its pool acquire waiters and
  its heap **while the step runs**, and it runs on the load machine.

So `step` opens a tunnel for the life of the load — `ssh -N -L <ports.pprof_tunnel>:127.0.0.1:
<ports.pprof> <the machine Dispatch runs on>`, run on the load machine — and gives `loadgen run
-pprof http://127.0.0.1:<ports.pprof_tunnel>`. It is proven before any load, with a read of
`/debug/pprof/goroutine?debug=1` through it, and a step whose tunnel does not answer is **refused
by name**, its directory removed so it can run again under it: without that read the sampler
measures no pool acquire waiters, pass criterion (e) is FAIL for want of a measurement, and the
step is worth nothing. The tunnel is closed when the step ends, however it ends, and leaves no
process and no pid file on the load machine.

That `ssh` is the generator's own, not this pod's, so the identity it presents is the run's own
OS Login private key, which `step` puts on the load machine in a file of mode 600 under the
run's directory there and names with `-i`, the host key going into a `known_hosts` of the run's
own there under `accept-new`: with no identity that `ssh` is refused `publickey` — the machines
carry `block-project-ssh-keys` and the load machine has no `~/.ssh` of its own — and
`ExitOnForwardFailure` then leaves no tunnel at all, which refused all four steps of the first
rehearsal on the deployment. `down` removes that key with the run's other credential files.

The tunnel is the harness's, not the deployment's: `up` starts none, `down` stops none, and no row
of `check`'s table reads it — `check` says so under its table, naming the ports it runs between,
so a reader is not left looking for it among the deployment's own readings.

### What a step records of Postgres

R6 asks each step for the instance's CPU and memory, its slowest statements and its lock waits,
and the database's size at the start and at the end of the step. The CPU and the memory are
`loadgen cloudsql-cpu`'s, from Cloud Monitoring, in the step's `cloudsql-cpu.json`. The other
three are two collectors of the step's own, which run on this pod and read the instance directly,
as `cloudsql-cpu` does, over the database's URL in a file of mode 600 under the run's directory
here that the step removes when it ends. What each of them reads and writes is The step's
Postgres readings, above; when the step runs them is here:

| When | What runs | What it writes |
| --- | --- | --- |
| after the reset of the deployment, before any load | `loadgen pg-size -phase start` | `<step>/pg-size.json`, `start_bytes` |
| the same moment, for the length of the step | `loadgen pg-statements` | `<step>/pg-statements.json` when the step stops it: `statements`, slowest first, and `lock_waits` |
| when the load has ended | `loadgen pg-size -phase end` | `end_bytes` in the same file |

Both run **after** the reset, so what a step's statements show is the step's own writes and not
the reset's: `pg-statements` resets `pg_stat_statements` at its start, then samples `pg_locks`
while the load runs. A collector that ran and found nothing writes its file with an empty array;
one that never ran leaves no file, and `loadgen step-check` reads the difference, so neither file
is written to be tidy. Each one failing is a note and never a step failure, as `cgroup-merge` and
`cloudsql-cpu` are: what the step measured stands without it.

Before either of them, the step runs `create extension if not exists pg_stat_statements` in the
step's database. `pg_stat_statements.track` and `.max` are flags of the instance, but the view
itself belongs to the database the extension was made in, and every reset makes the step's
database again from the template, so without that statement `pg-statements` refuses at its start
and the step keeps no statement at all. It is idempotent: a template that already carries the
extension pays one statement a step.

### Stopping a step

A step stopped before its window is out — an operator's `SIGTERM` or `SIGINT`, a refusal, a
failure anywhere in it — takes its remote work with it: the `loadgen run` on the load machine,
the profiling tunnel there, the VM sampler and the Postgres collector on this pod, and the pid
file of each. Before this, a `series` stopped with a `TERM` left all of it running — the load
with its whole window to go, loading the deployment the next step would measure — to be killed by
hand on both machines ([INFRA-988](dispatch://INFRA-988)). Two things do it, because either alone
leaves half:

- `ssh` carries no signal to the command it runs, so killing the local `ssh` is nothing to the
  load. The load is started through a small `sh` that records the pid of the `loadgen run`
  itself on the load machine before it `exec`s it, and the step's stop kills that pid over a
  connection of its own — `TERM`, then `KILL` after 10 s — and removes the file.
- A bash script with no trap for a signal dies of it and never runs its `EXIT` trap, so `step`
  traps `INT` and `TERM` beside `EXIT`, and ends with the status a shell killed by that signal
  has (130 and 143). The load is waited on in the background, so the trap runs the moment the
  signal arrives rather than when that `ssh` returns, which for a step's load is an hour away.

## What this harness does not do

- A run of `loadgen run -allow-foreign` against another stack, with every endpoint and token flag
  and its own seed, gets:
  - no `/proc` CPU or RSS columns, because it has no pids,
  - no Pools and admission metric readings unless `-metrics` points to an endpoint that serves #2402's metrics,
  - no committed counts, issue-topic receipts, delivery latencies or recovery verdicts at all when
    its database lacks `public.loadtest_event_commits`. The read of the commit rows fails, every
    cell that depends on them shows `-` with the mark `(commit rows not read)` (The tables,
    above), and `loadgen run` exits non-zero naming the read (`events.commits_error`). Such a
    database needs `commit-trigger.sql` (`loadgen trigger-sql` prints it) installed before the
    run, and `track_commit_timestamp = on`,
  - no delivery latency from commit when its database has the trigger but
    `track_commit_timestamp` is off: `commit_times_missing` counts those events, and the
    committed counts, receipts and the other latencies stay,
  - no reset per step. `cluster.sh` resets its copy before each step (Running on a cluster copy,
    above).
- `cluster.sh` runs the 10-minute steps, the hour with its trend, and INFRA-639's replay of
  LINUX's log on the 16 and the 4 vCPU database.
  Sampling of the production database is not in this package.
  Restarts during load are: `--restart-at` restarts Dispatch on the local stack (The restart
  scenario, above), and `restart-step.sh` restarts the listener (The listener restart, above).
- The editors type only into paragraphs of specs, one word at a time; they neither format, delete,
  nor send awareness, and each editor keeps one document.
- The replay of LINUX's write log is this package's second request source (`-source replay`). The
  route-mix file and `routes.go` stay its GET generator.
- `run-series.sh` passes no `-replay-*` flag: a replay step is one `run-step.sh <name> --replay`
  (The replay, above).
