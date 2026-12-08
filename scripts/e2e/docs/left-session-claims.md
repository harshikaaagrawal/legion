# left-session-claims.sh

- `left-session-claims.sh`

  the daemon releases the Dispatch claim of a session it has left behind, a move out of the workflow releases the claim of its tree's session, and a release that leaves a claim says why in the issue's record (dispatch://INFRA-3144's `c-live-proof`), driven against the real Dispatch server and the real Envoy listener this checkout builds, on a database of its own with its events and the listener on a `nats-server` of the run's own, and the whole daemon booted with `dispatch_url` at it, over a PostgreSQL the caller names, through the real `dispatch` CLI:
  after the controller's `fresh_session`, an architect session the listener has dropped loses its claim of the root to an `issue.released` under the daemon's own session;
  a move to `backlog` releases the claim of the tree's session the same way, and the issue's record names no `claimLeft`;
  a move to `backlog` leaves a person's claim, and the record names `claimLeft` with holder `user:smoke` and reason `person`, which the record route serves no caller below the `claim-left` contract entry.
  Run with `--base-commit <rev>` from a full checkout, it is the change's negative control.
  No GitHub, no cluster

```sh
LEGION_TEST_PG_DSN=postgres://<user>@127.0.0.1:<port>/<database>?sslmode=disable \
  [LEGION_E2E_NATS_BIN=<nats-server>] bash scripts/e2e/left-session-claims.sh     # → "left session claims e2e: PASS in <n>s", exit 0
LEGION_TEST_PG_DSN=… \
  bash scripts/e2e/left-session-claims.sh --base-commit <rev>     # → "left session claims negative control: PASS in <n>s", exit 0
```

dispatch://INFRA-3144's check `c-live-proof` (its R1, R2 and R5): the daemon releases the Dispatch claim of a session it has left behind, a move out of the workflow releases the claim of its tree's session, and a release that leaves a claim on purpose says why in the issue's record.
It runs on any Linux host with `go`, `git`, `jj` 0.38 or later (the daemon's boot refuses to start without them), `awk`, `bun` (after `bun install` at the checkout's root) and `python3` (for [`lib/loopback-dsn.py`](./lib/loopback-dsn.md#libloopback-dsnpy)), and `tar` for the negative control — no Docker, no cluster, no GitHub, no deployed Dispatch.
`LEGION_TEST_PG_DSN` is required and means what it means for [`handoff-records.sh`](./handoff-records.md#handoff-recordssh): the driver also creates Dispatch's own database on that server and drops it on exit, so the DSN's role must be allowed to create and drop databases and the server must offer `pgvector`, and its host must be loopback.
The script starts no database, and the broker is the run's own, as for [`child-adoption.sh`](./child-adoption.md#child-adoptionsh).
Most of a run is building Dispatch, the listener and the driver.
The four checks are [`lib/live-daemon-proof.sh`](./lib/live-daemon-proof.md#liblive-daemon-proofsh)'s;
before them the script refuses a host with no `bun` or no `node_modules` (`require_dispatch_cli`), and exports `LEGION_E2E_REPO_ROOT`, the checkout the driver builds Dispatch and the listener from and runs the CLI out of.

| check | what it holds |
| :--- | :--- |
| `prerequisites` | as for [`handoff-records.sh`](./handoff-records.md#handoff-recordssh) |
| `broker` | that `nats-server`, with JetStream, listening on 127.0.0.1 and ready |
| `driver` | a test binary of `TestLeftSessionClaimsLive` (`internal/daemon/left_session_claims_live_test.go`, `-tags e2e`) |
| `proof` | the three steps below, each printing what it drove and what it read back between its own `== <name>` and `ok <name>`, or `FAIL <name> at <assertion>` |

The rig is the person-handover proofs' (`internal/daemon/person_handover_scratch_dispatch_test.go`), as [`register-gate-basis.sh`](./register-gate-basis.md#register-gate-basissh) runs it, with `newPersonHandoverRigOn` at the script's broker and checkout:
the real Dispatch server `packages/envoy` builds, with the agent token the daemon's `dispatch_token_file` carries, the trusted identity header a person's act goes through, its events on the broker and a database of its own;
and the daemon in the driver's process, booted through `run` with `dispatch_url` at that server, reading those events, on a database of its own, with a cap of three and the design gate off, so a root's architect's own registration of its design opens its tree and starts its planning.
Dispatch judges a session's claim by that session's record in the Envoy registry, which it reads from the listener by id, and refuses to judge one whose listener does not answer (`claimBlockedBy` and `fetchHolderLiveness` in `packages/envoy/internal/dispatch/api/issue_claim.go`).
So the driver starts the Envoy listener `packages/envoy` builds on the same broker first (`startSessionsListener`, as [`approved-version-news.sh`](./approved-version-news.md#approved-version-newssh)'s part two starts it), and starts Dispatch with `ENVOY_URL` at it.
A session comes up as a pane's plugins bring it up: registered with the daemon (`POST /legion/v1/claims/register`) under a session the step names, then with the listener (`POST /v1/interests/subscribe`, asking for its own consumer), which then reads it `live`.
Its process ends with that registration: `DELETE /v1/sessions/<id>`, which a plugin sends at its stop and the daemon's clean stop sends for a role whose process it found gone, after which `GET /v1/registry/<id>?include=unresponsive`, the read Dispatch makes, answers 404, and Dispatch reads the session gone.
Each claim of a session is the real `dispatch` CLI (`bun packages/envoy-client/bin/dispatch.ts`) run as that session, as [`handoff-records.sh`](./handoff-records.md#handoff-recordssh) runs it;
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
