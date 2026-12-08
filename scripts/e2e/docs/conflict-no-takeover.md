# conflict-no-takeover.sh

- `conflict-no-takeover.sh`

  A conflict on a strict base does not interrupt a tester's round or request a merge forward.
  The proof runs the daemon with PostgreSQL and NATS.
  It publishes the push onto `main` as a `notifications.github.…` envelope on the `ENVOY_NOTIFICATIONS` stream and drives the roles through the daemon's HTTP routes and worker stream:
  the daemon's first conflicting read is logged and sends nothing to any role or its connection while the tester's turn runs;
  the second read, a minute on, confirms the conflict on a base that requires `ci` and a current head, with no `ci` run on the head;
  the issue stays in `testing`, the tester is told once on its own role topic, nobody is asked to merge or told to hold, the architect takes no `checks-red` notice, and nothing at all is sent to the tester's connection;
  and the tester's completion at the head it tested is taken and moves the issue to `reviewing`, where nothing is asked and nobody is told of the conflict again

```sh
LEGION_TEST_PG_DSN=postgres://<user>@127.0.0.1:<port>/<database>?sslmode=disable \
  [LEGION_E2E_NATS_BIN=<nats-server>] bash scripts/e2e/conflict-no-takeover.sh     # → "conflict no takeover e2e: PASS in <n>s", exit 0
```

This live proof checks that a conflict on a strict base does not interrupt a tester's round or request a merge forward.
`TestConflictDoesNotInterruptActiveRound` also checks loose and unreadable rules.
The daemon reads such a head twice, a minute apart, then records the conflict and tells the tester once.
It asks nobody to merge the base forward, holds nobody, and moves nothing.
Runs on any Linux host with `go`, `git`, `jj` 0.38 or later (the daemon's boot refuses to start without them), `awk` and `python3` (for [`lib/loopback-dsn.py`](./lib/loopback-dsn.md#libloopback-dsnpy)) — no Docker, no cluster, no agent — so a Legion pod, CI and a devbox all run it.
`LEGION_TEST_PG_DSN` is required and names the PostgreSQL the daemon migrates and runs on;
the script starts none.
The DSN's host must be loopback: `prerequisites` refuses one that is not with exit 2, before the driver is built and before the broker starts.
The broker is the run's own: the `nats-server` `LEGION_E2E_NATS_BIN` names, or the pinned `v2.15.1` the script installs with `go install` into a GOBIN of its own, started with JetStream on a port the kernel picks for it (`-p -1`, read back from its log) and stopped on any exit.
The proof waits out the minute the daemon waits between a first conflicting read and its second (`internal/workflow`'s `conflictConfirmWait`), which no setting shortens, so a run takes more than a minute.
The four checks below are [`lib/live-daemon-proof.sh`](./lib/live-daemon-proof.md#liblive-daemon-proofsh)'s, the run `child-adoption.sh` makes too.

| check | what it holds |
| :--- | :--- |
| `prerequisites` | `LEGION_TEST_PG_DSN` is set (the DSN itself is not printed), `go`, `awk` and `python3` are on PATH, the DSN names a loopback host ([`lib/loopback-dsn.sh`](./lib/loopback-dsn.md#libloopback-dsnsh)'s `require_loopback_dsn` reads it, and a host that is not `127.0.0.1`, `localhost` or `::1` ends the run with exit 2 before the driver is built), and a `nats-server` is named or installed |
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
