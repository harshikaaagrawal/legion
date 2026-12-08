# look-names-its-check.sh

```sh
LEGION_TEST_PG_DSN=postgres://<user>@127.0.0.1:<port>/<database>?sslmode=disable \
  bash scripts/e2e/look-names-its-check.sh
```

This proof builds and boots the whole daemon and a real Dispatch of this checkout, on databases of the caller's PostgreSQL server and a `nats-server` of its own.
It needs Linux, Go, Git, jj, Bun after `bun install`, awk and Python 3, as [`owner-steps-client.sh`](./owner-steps-client.md#owner-steps-clientsh) does.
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
