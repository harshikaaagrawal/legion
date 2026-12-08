# live-rig-smoke.sh

- `live-rig-smoke.sh`

  the rig the daemon's live proofs run on ([`packages/daemon/internal/daemon/RIG.md`](../../../packages/daemon/internal/daemon/RIG.md)) boots, and its parts work together, one step each, driven through the whole daemon `legion start` boots, over a PostgreSQL the caller names, with the Envoy listener release production pins, built from its own commit and run with production's configured session age, a `nats-server` of the run's own with the grants production renders, two real `legion worker-shim` processes around real Oh My Pi sessions with this checkout's two plugins, an implementer and the project's controller, and a scratch Dispatch that publishes its events on the rig's NATS:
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

```sh
LEGION_OMP_PATH=/opt/omp/bin/omp \
  LEGION_TEST_PG_DSN=postgres://<user>@127.0.0.1:<port>/<database>?sslmode=disable \
  [LEGION_E2E_MODEL_KEY_FILE=<file>] [LEGION_E2E_NATS_BIN=<nats-server>] bash scripts/e2e/live-rig-smoke.sh     # → "live rig smoke e2e: PASS in <n>s (evidence: <dir>)", exit 0
```

The live proof of the rig the daemon's live proofs run on ([`RIG.md`](../../../packages/daemon/internal/daemon/RIG.md)): that each part the rig says it runs is the part that runs, and that the parts work together, one step each, before any proof reads anything through them.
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

- `LEGION_E2E_NATS_BIN`, optional: the nats-server to run; when it is unset, the run installs [`lib/live-daemon-proof.sh`](./lib/live-daemon-proof.md#liblive-daemon-proofsh)'s pin with `go install`.

- `LIVE_RIG_SMOKE_EVIDENCE_DIR`, optional: the evidence directory, kept and printed, by default a fresh one under `TMPDIR` (or `/tmp` when it is unset).

- `LIVE_RIG_TEST_TIMEOUT`, optional: the driver's `-test.timeout`, `90m` when it is unset.

The run fetches the two pinned commits from the checkout's git when it holds them, else from the public repository with no credential, into a git repository of its own, and writes nothing to the checkout's git.
The five checks below are [`lib/live-rig.sh`](./lib/live-rig.md#liblive-rigsh)'s.

| check | what it holds |
| :--- | :--- |
| `prerequisites` | `LEGION_TEST_PG_DSN` on a loopback host, the tools on PATH, the checkout's `node_modules`, an executable `LEGION_OMP_PATH`, a `nats-server` named or installed, and the model the run takes, `either` for this script: the gateway when a key is named, else the stand-in |
| `pinned-listener` | the listener of `testenvoy.PinnedRevision` built as its image builds it, and the grants of `testenvoy.PinnedGrantsRevision` read into `grants.json` |
| `driver` | a test binary of `TestTheRigBootsAndItsPartsWorkTogetherLive` (`internal/daemon/rig_smoke_live_test.go`, `-tags e2e`) |
| `proof` | the eleven steps below, each printing what it read between its own `== <step>` and `ok <step> (<s>s)`; a step that fails prints `FAIL <step> at <assertion> (<s>s)`, naming the assertion `fails` gave, or `FAIL <step> at none of its named assertions (a wait or a read of its own) (<s>s)` where a read of the rig's, the runtime's, the daemon's or the nats-server's failed it (`step` in `rig_live_test.go` prints that text), and the next step still runs |
| `teardown` | after the driver exits, whatever its status, no process carries the run's mark |

The driver boots the whole daemon through `run`, the function `legion start` calls, on the rig [`RIG.md`](../../../packages/daemon/internal/daemon/RIG.md) describes.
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
`LIVE_RIG_SMOKE_EVIDENCE_DIR` keeps what [`lib/live-rig.sh`](./lib/live-rig.md#liblive-rigsh) lists, with the fifth step's stored message as `stored-role-message.json`;
the run's work directory, the listener and the driver among it, is under `TMPDIR` too, since a pod's own disk is small and its `TMPDIR` names the issue's volume.
