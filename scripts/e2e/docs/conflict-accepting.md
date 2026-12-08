# conflict-accepting.sh and conflict-retro.sh

- `conflict-accepting.sh` and `conflict-retro.sh`

  an outstanding forward merge lands after the reviewer's approval while the issue stands in `accepting` or `retro`, driven through the live daemon's GitHub envelopes, HTTP routes and worker stream;
  the reviewer first takes its conflict hold, proving its topic is reachable, then takes no message or task after the landing;
  in `accepting`, CI's settlement tells the architect the merged head, and after `retro` the merger's start task names that head with no approval wait

```sh
LEGION_TEST_PG_DSN=postgres://<user>@127.0.0.1:<port>/<database>?sslmode=disable \
  bash scripts/e2e/conflict-accepting.sh
LEGION_TEST_PG_DSN=postgres://<user>@127.0.0.1:<port>/<database>?sslmode=disable \
  bash scripts/e2e/conflict-retro.sh
```

These proofs land an outstanding forward merge after the reviewer's approval, in `accepting` and in `retro` respectively.
They use the same prerequisites, loopback database, private broker and external-service stand-ins as [`conflict-merger.sh`](./conflict-merger.md#conflict-mergersh), through `lib/live-daemon-proof.sh`.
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
