# The daemon's live-proof rig

The daemon's live proofs run on one rig: the whole daemon, as `localruntime_live_test.go` boots it, among the real parts production runs around it.
This note is how a proof uses the rig.
The rig is `rig_live_test.go`, `rig_nats_live_test.go` and `rig_runtime_live_test.go`, each behind the `e2e` build tag, with `rig_model_test.go` and `rig_notices_test.go`, which carry no tag, so their tests run in the package's ordinary `go test` and the tagged rig reads the same types.
Each file's header says what it holds.
`packages/daemon/internal/testenvoy` starts the listener, `scripts/e2e/lib/live-rig.sh` makes the run around a driver, and `scripts/e2e/live-rig-smoke.sh` runs the rig's own proof, `rig_smoke_live_test.go`, which drives each part the rig carries once.

## What the rig is

| Part | What runs | Where it is |
| --- | --- | --- |
| The daemon | `run`, the function `legion start` calls (`startDaemonLoggingFor`), with its own NATS user, the listener's bearer as its Envoy token, and the rig's runtime; its API port is one socket the rig holds for the whole run (`takeHeldSocket`, `heldSocketListen`), so a daemon the rig restarts serves where every pane was told | `r.boot`, `r.d`, `r.apiSocket` |
| Workers | the real `legion worker-shim` this checkout builds (`buildProofLegion`) around a real Oh My Pi, each launch a child process group of the driver, which the rig starts through `localRuntime` itself | `r.rt` (`localRuntime`) |
| PostgreSQL | the server `LEGION_TEST_PG_DSN` names, on a loopback host; the daemon runs on a clone of the package's migrated template there (`testDSN`) | `r.cfg.PostgresDSN`, `r.st` |
| NATS | the real `nats-server` that `scripts/e2e/lib/live-daemon-proof.sh` pins (`nats_version`), or the one `LEGION_E2E_NATS_BIN` names, with JetStream, at a loopback address of its own, both its ports the kernel's pick, read back from its log | `r.nats` (`rigNATS`, `startRigNATS`) |
| The grants | a client that presents no credential is `members`, the `no_auth_user`, holding `core.SessionPermissions`; the listener holds `core.ListenerHostPermissions(legion-rig)` and Dispatch `core.DispatchPermissions(legion-rig)`, all three read at `testenvoy.PinnedGrantsRevision`; the daemon holds this head's `natsgrant.Daemon`; the rig's own reads go through a user of the harness's that holds every subject | `rigGrants`, `readRigGrants`, `scripts/e2e/lib/live-rig-grants.go` |
| `/connz` | the server's monitoring port, read with each connection's user | `r.nats.connections()`, `r.nats.userOf` |
| Envoy | the listener release production pins (`testenvoy.PinnedRelease`), built from its commit as its image is built, with production's configured session age (`rigSessionAge`) and its own NATS user | `testenvoy.PinnedBinary`, `testenvoy.Start`, `r.listener` |
| The listener's front | a reverse proxy every pane and the daemon reach the listener through, which can refuse one session's registrations | `r.front` (`rigFront`) |
| The worker stream | a relay on a unix socket of its own, which every shim dials, that carries each connection to the daemon's stream unchanged and records each frame the daemon sends the shim | `r.relay` (`rigRelay`) |
| Sessions and plugins | each pane an Oh My Pi with this checkout's `@sjawhar/pi-envoy` and `@sjawhar/pi-legion`, in a profile of the run's own, which registers with the real listener and reaches NATS as `members` | `installProofPlugins`, `r.home`, `r.profile` |
| The model | the driver's scripted stand-in (`paneStandin`), or the model gateway the run names, whichever the run took (`rigModelFor`) | `r.choice`, `r.model`, `r.standin` |
| Dispatch | the stand-in the other live proofs use, which the daemon reads; where a proof asks, also a real scratch Dispatch that publishes its events on the rig's NATS as Dispatch's user, which every pane is told | `r.board`, `rigOptions.dispatch`, `r.scratch` |
| The run's mark | `LEGION_E2E_RUN`, the run's work directory, which `lib/live-rig.sh` exports; the panes are told it (`localRuntime.environment`), and the listener and the nats-server carry it from the driver | `rigRunEnv`, `marked_processes` |

## The inputs

`lib/live-rig.sh` reads these:

- `LEGION_TEST_PG_DSN`, required: the PostgreSQL the daemon migrates and runs on, on a loopback host, or the run is refused with exit 2 (`require_loopback_env`).
  In an issue pod it is the pod's own test PostgreSQL, never the database the file `OMP_SESSION_SQL_DSN_FILE` names, which is the live sessions database every pod shares (`skills/legion-worker/references/tools.md`).

- `LEGION_OMP_PATH`, required: an executable Oh My Pi, which every pane runs.

- The model, optional.
  With neither `LEGION_E2E_MODEL_KEY_FILE` (a file that holds the key) nor `LEGION_E2E_MODEL_KEY_COMMAND` (an Oh My Pi `!command` that prints it) set, a proof that takes either model runs on the driver's stand-in, which needs no key and no base URL.
  With one set, it runs on the model gateway at `LEGION_E2E_MODEL_BASE_URL`, or at `ANTHROPIC_BASE_URL` where that is unset, and `LEGION_E2E_MODEL` names the model (`sessionsDefaultModel` when it is unset).
  In an issue pod the key is `LEGION_E2E_MODEL_KEY_FILE=/var/run/model-gateway-key/key` and the base URL is the pod's own `ANTHROPIC_BASE_URL`.

- `LEGION_E2E_NATS_BIN`, optional: the nats-server to run.
  Without it the run installs `nats_version` with `go install` into a GOBIN of its own.

- `LIVE_RIG_TEST_TIMEOUT`, optional: the driver's `-test.timeout`, 90 minutes when unset.

- The evidence directory, which the entry script reads from a variable of its own (`LIVE_RIG_SMOKE_EVIDENCE_DIR` for the smoke), optional: a fresh directory under `TMPDIR` when it is unset.

- `LEGION_E2E_RIG_LEAVE_OUT`, which a negative control sets (below): `listener`, or empty, which runs every part.

The run hands the driver these, and the driver skips its test, naming the variable and the script, only where `LEGION_OMP_PATH`, `LEGION_E2E_ENVOY_LISTENER` or `LEGION_E2E_RIG_GRANTS` is unset, which is a driver run outside its script.
Every other input it cannot use fails the test with the reason.

| Variable | Is | The driver |
| --- | --- | --- |
| `LEGION_E2E_ENVOY_LISTENER` (`testenvoy.PinnedListenerEnv`) | the listener `pinned-listener` built | refuses a binary `testenvoy.CheckPinned` refuses |
| `LEGION_E2E_RIG_GRANTS` (`rigGrantsEnv`) | `grants.json` in the evidence | refuses, naming the file and the variable, a file it cannot read or decode, one read at another tree than `testenvoy.PinnedGrantsRevision`, one that names no machine, and one that gives a user no publish or no subscribe entry (`readRigGrants`) |
| `LEGION_E2E_NATS_BIN` (`rigNATSBinEnv`) | the nats-server | refuses an unset one and one that is no executable |
| `LEGION_E2E_RIG_MODEL` (`rigModelEnv`) | `standin` or `gateway`, the model the run took | refuses an unset or unknown value, and one the proof does not take (`rigModelFor`) |
| `LEGION_E2E_RIG_LEAVE_OUT` (`rigLeaveOutEnv`) | the part a control leaves out | refuses any value but `listener` and the empty one |
| `LEGION_E2E_DAEMON_LOG` | `daemon.log` in the evidence | writes the daemon's log there, and beside it the nats-server's log, each pane's log and what a step keeps |
| `LEGION_E2E_RUN` (`rigRunEnv`) | the run's mark | tells every pane it |
| `TMPDIR` | the run's work directory | keeps its temporary directories there |

An entry script whose proof starts a scratch Dispatch also exports `LEGION_E2E_REPO_ROOT`, the checkout testbuild builds that Dispatch from, since the driver runs from a directory where testbuild finds no checkout of its own.

In an issue pod a run starts from a clone of the head under `$TMPDIR`, never from the shared workspace, whose files the issue's other roles change:

```sh
d=$(mktemp -d "$TMPDIR/rig.XXXXXX") && git clone -q "$LEGION_WORKSPACE" "$d/legion" && git -C "$d/legion" checkout -q --detach <head>
cd "$d/legion" && bun install --frozen-lockfile
LEGION_TEST_PG_DSN="$LEGION_TEST_PG_DSN" LEGION_OMP_PATH="$LEGION_OMP_PATH" bash scripts/e2e/live-rig-smoke.sh
```

## How a proof runs

A proof has an entry script under `scripts/e2e/` that sets `set -euo pipefail` and `root`, the checkout, sources `lib/live-rig.sh`, and calls `live_rig_proof` as its last command:

```sh
. "$root/scripts/e2e/lib/live-rig.sh"     # sourced, never run
live_rig_proof LABEL SLUG PATTERN EVIDENCE [EXPECT [MODEL]]
```

`scripts/e2e/live-rig-smoke.sh` is the one to copy.
`PATTERN` is the driver's `-test.run`, `EXPECT` is `pass` (the default) or `fail`, and `MODEL` is `standin`, `gateway` or `either` (the default).
Each check prints `== <check>`, what it observed and `ok <check> (<s>s)`, and the first that fails prints `FAIL <check>: <why>` and ends the run, with exit 2 for an input of the caller's and exit 1 for every other failure.
A failed `proof` is the one exception: it is printed, `teardown` still runs, and the run then exits 1.
The last line is `LABEL e2e: PASS in <n>s (evidence: <dir>)`, or `LABEL e2e: FAIL at <check> after <n>s (evidence: <dir>)`.

| Check | What it holds |
| :--- | :--- |
| `prerequisites` | `go`, `git`, `bun`, `awk` and `python3` on PATH; `LEGION_TEST_PG_DSN` on a loopback host; the checkout's `node_modules`, which the driver packs the two plugins through; an executable `LEGION_OMP_PATH`; the model `MODEL` and the inputs give (`live_rig_model`); and a nats-server, named or installed |
| `pinned-listener` | both pins, read from `testenvoy`'s `pinned.go`; each commit fetched into a git repository of the run's own and checked out detached there; the listener built as its image's Dockerfile builds it (`testenvoy.PinnedBuild`), after `bun run gen:go` left its tracked files as they were, and its build information naming `PinnedRevision` and an unmodified tree (`vcs.revision`, `vcs.modified`), as `testenvoy.CheckPinned` holds the driver's listener to; and `lib/live-rig-grants.go` run in the grants tree's `packages/envoy/infra`, whose answer the evidence keeps as `grants.json` |
| `driver` | the daemon package's `-tags e2e` test binary (`build_daemon_driver`) |
| `proof` | the driver, with `-test.run PATTERN` and an environment that holds none of the caller's own Envoy, Dispatch, NATS or Oh My Pi session variables; it fails when the pattern matched no test or the test skipped, and, with `EXPECT` `pass`, when the driver exited non-zero or printed no `--- PASS` line for the test |
| `teardown` | after the driver exits, whatever its status, no process of the run is left (below) |

`MODEL` is the model the proof's panes take their turns from, and `live_rig_model` decides the run's from it:

- `standin`: the driver's scripted stand-in, which needs no key and no base URL.
  A run that names a key is refused with exit 2, since nothing would read it.

- `gateway`: the model gateway.
  A run that names no base URL or no key is refused with exit 2.

- `either`: the gateway when the run names a key, and the stand-in when it names none.

The run names its choice to the driver in `LEGION_E2E_RIG_MODEL`, unsets the key variables for a stand-in run, and writes `model.txt` to the evidence: the model, and on the gateway its base URL, its model id and whether its key came from a file or a command, never the key.
The driver holds that choice to the proof's own `rigOptions.model` (`rigModelFor`): `rigModelStandin` for a proof whose claims must each do what it scripts, `rigModelGateway` for one that needs a real model's turns, and `rigModelEither` for one that passes on either.
So the entry script's `MODEL` and the proof's `rigOptions.model` name the same model, and no run passes on a model it did not mean.
A gateway run's profile names the key as an Oh My Pi command, `!cat <file>` or the command given, which Oh My Pi runs at each call: the key is written into no file of the run, and a key file its volume refreshes is read afresh.

The evidence directory, `EVIDENCE` or a fresh `legion-e2e-SLUG-evidence.*` under `TMPDIR`, is kept and printed.
It holds:

- `transcript.log`, the run's own output, and `proof.log`, the driver's;

- `model.txt`;

- `listener.txt`: both pins, production's image, where each commit was fetched from (`checkout`, or the public repository) and the binary's build information;

- `listener-build.log`, every fetch and build of `pinned-listener`;

- `grants.json`;

- `daemon.log`, `nats.log` and `panes/`, one log for each pane's launch, which the driver writes;

- what a step keeps beside them, such as the smoke's `stored-role-message.json`.

The work directory, `legion-e2e-SLUG.<pid>.*` under `TMPDIR`, holds the run's own git repository, the two pinned trees, the listener, the driver and the driver's own `TMPDIR`, and is removed on any exit.
Nothing of the run writes to the checkout's git: a pinned commit the checkout's git holds is fetched from it by its path, a fetch that only reads it, and any other from the public repository with no credential.

A proof whose script is a row of `.github/e2e-scripts.json`'s `hosted` list also runs on a GitHub-hosted runner (`gh workflow run e2e.yaml -R cybermonklabs/legion --ref <branch> -f script=<script>`).
That runner takes no secret, so the run there names no key: a `standin` or `either` proof runs on the stand-in, and a `gateway` proof is refused at `prerequisites`.
Its checkout is one commit deep, so `pinned-listener` fetches both pinned commits from the public repository, and `listener.txt` says so.

## Starting the rig in Go

```go
func TestTheClaimIsReadyOnTheRigLive(t *testing.T) {
	// Not parallel: it gives the process back the operator's own environment, as t.Setenv does (fixtureenv.Live, which startRig calls first).
	r := startRig(t, rigOptions{script: "scripts/e2e/<proof>.sh", model: rigModelEither})
	key := r.cfg.Project + "-1"
	token := r.token(key, claim.RoleImplementer)
	r.seed(rigSeed{issue: key, phase: phase.Implementing, role: claim.RoleImplementer,
		task: "Reply with the one word READY and nothing else. Call no tool."})
	r.boot()
	r.step("the-claim-is-ready", func() {
		r.awaitReady(token)
		if held := r.claim(token); held.Session == "" {
			r.fails("session", "%s is ready with no session", token)
		}
	})
}
```

`startRig` calls `fixtureenv.Live(t)` first, then builds and starts everything but the daemon: the nats-server, the listener, the front, the store, the scratch Dispatch where `rigOptions.dispatch` asks for one, this checkout's `legion`, the profile with its model, the relay and the runtime.
`seed` records issues as the daemon holds them at its boot: each a root in its phase, holding its tree's admission slot with its lifecycle open, its worker's claim mid-launch, and the task the phase's start left pending on the claim, which the pane the boot launches again is sent once it reports ready.
A proof sets what else its daemon boots with on `r.cfg` before `boot`, as the smoke sets `r.cfg.ControllerLaunch` to `config.ControllerLaunchDaemon` and `r.cfg.ControllerWakeInterval` to 30 seconds, so the daemon launches the project's controller through the rig's runtime.
`boot` starts the daemon on the top-level test, so a daemon a step restarts outlives that step, and a boot that fails, with a daemon that exits before it serves or does not answer `/healthz`, fails the test that is running at the assertion `daemon-boot`: inside a step, that step alone (`startDaemonLoggingFor`).
`step(name, body)` runs one step as a subtest of its own, between its `== name` and `ok name (<s>s)` lines, and a step that fails does not stop the next.
A step that fails prints `FAIL name at <assertion> (<s>s)`, naming the assertion `fails` gave, or `FAIL name at none of its named assertions (a wait or a read of its own) (<s>s)` where a read of the rig's, the runtime's, the daemon's or the nats-server's failed it (`step` in `rig_live_test.go` prints that text).
While a step runs, the rig's reads fail that step rather than the whole run.
`fails(assertion, format, args...)` ends the running step at the assertion it names, which a negative control reads back.

The reads a step makes:

- `liveAgentProof`'s: `claim`, `awaitReady`, `await`, `awaitLog`, `awaitLogFrom`, `logs`, `legionClaims`, and the daemon's own log as records (`r.daemon`);

- the rig's: `heldClaim`, a claim as the operator's listing shows it, and false while the daemon holds none of it; `sessionRow` and `lastSeen`, the listener's own session list (`GET /v1/sessions?include=unresponsive`); `roleHolder`, the live holder of a role (`GET /v1/roles/<token>`); `storedFor`, every message the listener's stream holds on a session's agent subjects; `noticesFor` and `roleNotices` (below); `conn`; `markedProcesses`, the teardown's own read; and `clockAt`, a moment as a note prints it.

## The pins and how they move

`packages/daemon/internal/testenvoy/pinned.go` holds two pins:

- the listener production runs: `PinnedImage`, `PinnedRevision`, the commit that image was built from, and `PinnedRelease`, the release tag at that commit;

- the envoy-infra release whose NATS grants production's users hold: `PinnedGrantsRelease` and its commit, `PinnedGrantsRevision`.
  It is not the listener's commit: the deployment repository renders the hub's users with the envoy-infra package it pins, which moves apart from the listener's image.

The reads that give them, which `pinned.go` names beside each, and the read of the session age that moves with them:

1. `envoyImage` in the deployment repository's `envoy-cluster/Pulumi.prod.yaml` is `PinnedImage`.

2. `gh api --paginate "/orgs/cybermonklabs/packages/container/legion%2Fenvoy/versions?per_page=100"` lists that digest with the commit it was built from among its tags: `PinnedRevision`.

3. `gh api repos/cybermonklabs/legion/git/ref/tags/<release>` answers `PinnedRelease` with `PinnedRevision`.

4. The `envoy-infra:` line of the deployment repository's `envoy-cluster/Pulumi.yaml` names `envoy-infra@<version>`, whose tag `envoy-infra-v<version>` is `PinnedGrantsRelease`, and `gh api repos/cybermonklabs/legion/git/ref/tags/<that tag>` answers it with `PinnedGrantsRevision`.

5. Read the session-age setting again whenever the pins move.
   Set `rigSessionAge` (`rig_live_test.go`) to the `ENVOY_SESSION_MAX_AGE` that production's listener uses.
   The current fixture's declaration is in the deployment repository's `envoy-cluster/listener.go`.
   If the deployment declares it elsewhere, read that declaration.
   If no setting exists, read `session_max_age` from the running listener's `/healthz`.
   This value is the session bucket's actual age.
   Do not use `session.BucketMaxAge` at `PinnedRevision` alone.
   A session bucket that already exists keeps its age until the setting changes it.

A proof on the rig makes these reads again before its checks run, and moves `pinned.go` and `rigSessionAge` in a pull request of its own where production moved.
Nothing else names a pin: `lib/live-rig.sh` reads each from its line of `pinned.go` (`live_rig_pin`) and refuses a revision that is not a full commit.
`rigSessionAge`, 2 hours, is the `ENVOY_SESSION_MAX_AGE` the deployment repository sets on production's listener, which is also `session.BucketMaxAge` at `PinnedRevision`, and the smoke's first step holds the listener to it.
The smoke prints both pins, in `listener.txt` and in its first step's note, and reads no file of the deployment repository, since a hosted row holds no credential for that private repository.

## The seams the rig carries

The rig carries each seam that two or more of the proofs on it use, and a step of the smoke runs each one, but for the listener's `Stop(t)`, which no step runs (below).
The smoke's steps, in order:

1. `the-listener-is-the-pinned-release-with-productions-session-age`

2. `the-session-registers-and-holds-its-role`

3. `each-part-is-on-nats-as-its-own-user`

4. `the-daemon-reads-the-claim-ready-through-the-real-shim`

5. `a-role-message-reaches-the-transcript-once`

6. `the-scratch-dispatch-publishes-on-the-rigs-nats`

7. `the-daemon-restarts-on-its-port-and-the-shim-binds-again`

8. `the-front-blocks-and-lets-through-a-sessions-registrations`

9. `the-controller-runs-in-its-own-window-and-holds-its-role`

10. `the-teardown-reader-names-the-rigs-processes`

11. `a-killed-process-group-leaves-no-process`

| Seam | Call | Steps |
| --- | --- | --- |
| The pinned listener's build check | `testenvoy.PinnedBinary(t)`, which `startRig` calls, and `testenvoy.CheckPinned(path)`, which step 1 calls again, each reading the binary's Go build information against `PinnedRevision`; beside them the pins `PinnedImage`, `PinnedRelease`, `PinnedGrantsRevision`, `PinnedGrantsRelease` and `PinnedListenerEnv`, and `PinnedBuild`, which states the build `lib/live-rig.sh` runs and which no code reads | 1 |
| The listener | `testenvoy.Start(t, binary, natsURL, testenvoy.Options{MachineID, NATSSeedFile, SessionAge})`; `r.listener.BaseURL()`, `Token()` and `TokenFile(t)`, which steps 1 and 2 read; `Output()`, which `listener_test.go` reads; and `Stop(t)`, which no step runs: the rig carries it for the checks after this piece | 1, 2 |
| The nats-server with production's grants | `readRigGrants`, `startRigNATS`; `r.nats.connections()`, `r.nats.userOf(c)`, `r.nats.storedOn(subject)`, where a wildcard subject reads every subject it matches | 1, 3, 5, 6, 9; the grants control |
| The rig, its seed and its model | `startRig(t, rigOptions{script, model, dispatch})`, `r.seed`, `r.token`, `r.boot`, `r.step`, `r.fails`, `clockAt`; `r.listenerHealth()` | every step |
| A daemon restarted on its own port | `r.restartDaemon()`, which answers when the old daemon stopped and when the new one served; the panes, the runtime and the relay stay | 7 |
| The daemon's own connection to a shim | `conn, ok := r.conn(token)`, then `conn.GetState(ctx)` | 7 |
| A role's notices | `r.noticesFor(session, kind)`, every notice of kind the listener stored for one session, each stored message read with `noticeIn` and kept with the notice (`data`), which step 9 reads for the controller's session; and `r.roleNotices(token, kind)`, the same read for the live holder of token's role, which fails the step where the listener names no live holder of the role, so no check reads an absence from a role nobody held; `TestNoticeInFindsTheDaemonsNoticeInTheListenersStoredMessage` (`rig_notices_test.go`, untagged) holds `noticeIn` to `testdata/rig/stored-role-message.json`, the message the pinned listener stored for the holder in a run's step 5, formatted, in which it finds the kind, the claim and the reason the step published, and no notice once the payload's `kind` is deleted; the listener stores a role's message on the holder's `notifications.agent.<session>` alone, so that one message is every form it stores | 5, 9 |
| A scratch Dispatch | `rigOptions{dispatch: true}` starts `r.scratch`; `createScratchDispatchIssue(r.t, r.scratch.base)` | 3, 6 |
| The runtime | `r.rt.current(token)`, a claim's latest launch: the pane `localRuntime` started (`*localPane`), with its `spec`, `pid`, `cmd`, `locator` and `running()`; every secret of a spec beside its boot token written as a launch file (`rigSecretFiles`, which `startRig` sets as `localRuntime.secretFiles`); a state home of each claim's own, and the end of what a generation left under it (`rigRoleStateHome`, which `startRig` sets as `localRuntime.stateHome`, and `endRoleProcesses`) | 4, 7, 9, 10, 11; the teardown check |
| The controller's launch | `r.cfg.ControllerLaunch = config.ControllerLaunchDaemon` before `r.boot()`: `localRuntime`'s launch runs the controller in window `controller`, from `<state>/controller` | 9 |
| A process group killed | `killGroup(pid)` | 11 |
| The worker-stream relay | `r.relay.connsOf(bootToken)`, each connection with `firstFrame(typ)`, `opened`, `helloAt`, `ackAt` and `label()`, named by the launch that minted its boot token (`r.rt.bootTokenOf`, which `startRig` sets as the relay's `resolve`) | 4, 7 |
| The listener's front | `r.front.blockRegistrations(session)`, `unblock(session)`, `refusals(session)`; `r.lastSeen(session)` | 2, 8 |

## The seams a later piece adds

Each seam below is used by the checks of one piece alone, so that piece adds it.
Every seam of a launch among them goes on `localRuntime.launch`, the one launch the rig runs and each later piece extends, as an optional field of `localRuntime` that leaves the launch as it is where a proof does not set it, as `secretFiles`, `stateHome` and `claimEnvironment` do.

| Seam | The piece that adds it |
| --- | --- |
| A listener built from the checkout's own commit in place of production's pin, and the run's check that builds it | dispatch://INFRA-6995 |
| The listener's other two session windows (its live window and its gone horizon), an environment of the caller's for the listener, and the read of the shape of its session list | dispatch://INFRA-6998 |
| The listener started again on its port each time it exits, as its Kubernetes Deployment starts it, and the count of those starts | dispatch://INFRA-6997 |
| The nats-server stopped and started again on its own client port and store, the port held by the rig while the server is stopped | dispatch://INFRA-6997 |
| A controller registered with the daemon with no process, as `legion controller start` registers one | dispatch://INFRA-6996 |
| An environment of a proof's own for each launch | none: `localRuntime.claimEnvironment` is that hook already |
| `legion worker-shim` flags of a proof's own for each launch | dispatch://INFRA-6997 |
| Each worker's session kept as rows of a database of the run's own, and a session that holds no claim | dispatch://INFRA-6995 |
| A process reported gone while it runs, a shim started with a boot token the proof names, and the record of every probe of a process by the daemon | dispatch://INFRA-6996 |
| The relay's shim that reads the daemon's stop frame and drops it, its hold and release of a shim's redial, its cut of a connection at both ends, and the list of the frame types the daemon sent a shim | dispatch://INFRA-6996 |
| The relay's hold of the daemon's prompts to a claim's shims | dispatch://INFRA-6995 |
| The front's hold of every request unanswered and its answer of them, its hang of a session's next registration, and the record of each registration as it reached the front | dispatch://INFRA-6997 |
| The session plugin's heartbeat stopped after a time, and its registration watchdog shortened, which is production plugin code (`packages/pi-envoy`) | dispatch://INFRA-6997 |

## The controls

`scripts/e2e/live-rig-smoke.sh` takes two negative controls, each a run that must fail where the part it leaves out is read:

- `--leave-out listener` sets `LEGION_E2E_RIG_LEAVE_OUT=listener`.
  `startRig` starts no listener, notes that, and points the front and the rig's own reads of the listener at a socket it holds and never accepts on, so every call through the front runs out its own deadline with no answer.
  The run fails at step 1, printing `FAIL the-listener-is-the-pinned-release-with-productions-session-age at listener-health`, and at step 2, printing `FAIL the-session-registers-and-holds-its-role at registration` with the session or the claim it waited for, and every step after them still runs.

- `--leave-out grants` sets `live_rig_render_grants=no`.
  `pinned-listener` removes any `grants.json` an earlier run left in the evidence directory before the build, as every run does, writes none, and the run names its path to the driver in `LEGION_E2E_RIG_GRANTS` all the same.
  The run fails in `proof` before any step: `readRigGrants` fails the test with a line that names the grants file, which cannot be read, and `LEGION_E2E_RIG_GRANTS`.

The grants control's last line is `live rig smoke e2e: FAIL at proof after <n>s (evidence: <dir>)`.
The listener control's is the same once the driver ends of itself, after every later step has run, each to its own end: some fail at their bound, some fail or pass at once.
Where `LIVE_RIG_TEST_TIMEOUT` cuts the driver short, the run ends `live rig smoke e2e: FAIL at teardown after <n>s (evidence: <dir>)` when processes the driver left are still running 10 s after it exited (a driver that `-test.timeout` ends runs none of its cleanups), which the teardown names and ends.
With none left, it ends `live rig smoke e2e: FAIL at proof after <n>s (evidence: <dir>)`.

## The teardown

Every process of a run carries its mark.
`lib/live-rig.sh` exports `LEGION_E2E_RUN`, its work directory, once its transcript runs and before it starts anything else (`run_marks`, `scripts/e2e/lib/process-tree.sh`), so the driver carries it, the nats-server inherits it, testenvoy passes it on to the listener, whose environment it builds from nothing, and every pane is told it through `localRuntime.environment`.
Once a pane's process group has ended, the rig ends what that generation left under the claim's state home (`endRoleProcesses`), Oh My Pi's worker-daemon broker among it, which a kill of the group does not reach, as the end of a generation's PID namespace does in a pod.
After the driver exits, whatever its status, the `teardown` check reads the run's processes by their mark (`marked_processes`), waiting up to 10 seconds for one the driver's cleanup has just signalled.
One still there fails the check, each named (`proc_describe`), and is ended (`stop_marked_processes`).
The run's EXIT trap ends every process of the run still alive the same way before it removes the work directory, so a run a signal ended leaves none either.
Both sweeps run with SIGHUP ignored, for the reason `live_rig_cleanup`'s comment in `scripts/e2e/lib/live-rig.sh` gives.

Step 10, `the-teardown-reader-names-the-rigs-processes`, is the teardown's positive read: run through bash from the driver, `marked_processes` names the listener, the nats-server, and each pane's shim and its Oh My Pi, each found apart from that read, so the teardown's read that no process is left is not blind.
Step 11, `a-killed-process-group-leaves-no-process`, ends the process group of the implementer's current launch with `killGroup` and reads that within 10 seconds `marked_processes` names neither its shim nor its Oh My Pi, each held to its pid and start time.
It reads nothing of how the daemon answers the death: each piece proves that for itself.
