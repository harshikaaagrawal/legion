# lib/live-rig.sh

The run a live proof on the daemon's rig ([`RIG.md`](../../../../packages/daemon/internal/daemon/RIG.md)) makes around its driver: the run [`lib/live-daemon-proof.sh`](./live-daemon-proof.md#liblive-daemon-proofsh) makes, but with the Envoy listener release production pins, built from its own commit, the NATS grants production renders, and the panes' model the proof asks for.
[`live-rig-smoke.sh`](../live-rig-smoke.md#live-rig-smokesh) makes it.
It sources `lib/live-daemon-proof.sh`, for `begin`, `note`, `pass`, `refuse`, `fail`, `build_daemon_driver`, the two parts of its `prerequisites` that `live_daemon_proof` makes too (`require_test_pg_dsn` and `require_nats_server`), and `go_tests_passed`, which that file sources, and [`lib/process-tree.sh`](./process-tree.md#libprocess-treesh), for `marked_processes`, `stop_marked_processes` and `proc_describe`.

```sh
. "$root/scripts/e2e/lib/live-rig.sh"     # sourced, never run
live_rig_proof LABEL SLUG PATTERN EVIDENCE [EXPECT [MODEL]]    # the script's last command
```

The caller sets `set -euo pipefail` and `root`, the checkout, and calls `live_rig_proof` as its last command ([`lib/run-verdict.sh`](./run-verdict.md#librun-verdictsh) says why).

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
| `teardown` | after the driver exits, whatever its status: no process of the run is left (`live_rig_leftovers`); it waits up to 10 s for one the driver's cleanup has just signalled, and one still there then fails the check, each named, and is ended (`stop_marked_processes`), that sweep run with SIGHUP ignored (`live_rig_cleanup`'s comment in [`lib/live-rig.sh`](../../lib/live-rig.sh) says why) |

Once its transcript runs, the run exports `LEGION_E2E_RUN`, its work directory, so every program it execs after carries the run's mark ([`lib/process-tree.sh`](./process-tree.md#libprocess-treesh)'s `run_marks`): the driver and, through it, the listener, the nats-server and every pane.
The EXIT trap (`live_rig_cleanup`) ends every process of the run still alive (`stop_marked_processes`), removes the work directory, and prints the last line through [`lib/run-verdict.sh`](./run-verdict.md#librun-verdictsh): `LABEL e2e: PASS in <n>s (evidence: <dir>)` only for a run that reached `run_end`, and `LABEL e2e: FAIL at <check> after <n>s (evidence: <dir>)` for every other.
That sweep runs with SIGHUP ignored, for the reason `live_rig_cleanup`'s comment in [`lib/live-rig.sh`](../../lib/live-rig.sh) gives.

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

[`lib/live-rig.test.ts`](../../lib/live-rig.test.ts) (`bun test scripts/e2e/lib`) takes `live_rig_model`, `live_rig_fetch_source`, `live_rig_fetch`, `live_rig_leftovers` and `live_rig_cleanup` out of the library by name and runs each under the entry scripts' `set -euo pipefail`, in an environment of `PATH` and the row's own variables alone:
`live_rig_model` takes the stand-in for `either` with no key, the gateway for `either` with a key file or a key command, and `ANTHROPIC_BASE_URL` where no base URL is named, and refuses with exit 2 the gateway with no base URL or no key, the stand-in with a key, and a model it does not know;
the fetch's source is the checkout for a commit its git holds and the public repository for one it does not, and a fetch from a scratch checkout checks the commit out detached, one commit deep, in the run's own repository, and leaves the checkout's refs, objects and every file under its `.git` as they were;
`live_rig_leftovers` names a process started with the run's mark and none once it has ended;
and `live_rig_cleanup`, the EXIT trap, run with [`lib/process-tree.sh`](./process-tree.md#libprocess-treesh) and [`lib/run-verdict.sh`](./run-verdict.md#librun-verdictsh) sourced, in a shell that leads a session of its own (`setsid --wait`), as an agent's bash tool starts an entry script, ends two processes that carry the run's mark, one in the shell's own process group and one in a session of its own, and prints the run's `FAIL at proof` last line, though the row's own `kill` sends the shell's group SIGHUP and then SIGCONT after the sweep stops the first, as an issue pod's kernel does and Linux does not.
No row reaches the network.
