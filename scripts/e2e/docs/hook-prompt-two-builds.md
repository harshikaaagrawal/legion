# hook-prompt-two-builds.sh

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
