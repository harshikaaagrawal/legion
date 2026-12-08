# delivery-rank.sh

- `delivery-rank.sh`

  Dispatch ranks the daemon's waiting line, including returns, prerequisites and inputs the caller cannot see.
  The proof changes project settings while daemons run, holds and refuses rank reads, and checks mixed releases and `legion rank-readers`.
  No Docker, model, GitHub App or deployed Dispatch.

  See [delivery-rank.sh](#delivery-ranksh).

```sh
LEGION_TEST_PG_DSN='<loopback PostgreSQL with pgvector>' bash scripts/e2e/delivery-rank.sh [--base-commit <rev>]
```

This proof drives Dispatch and the whole daemon through real API calls and JetStream events.
Each step uses fresh projects and isolated databases.
The daemon runs with a fake claim runtime, or with the OMP stand-in when the proof starts the archived `legion` executable.
The compatibility steps start a local Envoy listener so Dispatch receives the actual state messages on JetStream.
No agent, Docker, live GitHub App or deployed Dispatch is required.

Run it on Linux with Go, git, jj, tmux, jq, awk, tar, Python 3 and libpq.
The PostgreSQL role must be able to create and drop databases.
The harness starts its own `nats-server` with JetStream.
Set `LEGION_E2E_NATS_BIN` to use an installed server instead of building the pinned version.

`--base-commit` selects a commit before the reader release.
It defaults to the merge base with `origin/main`.
The proof fetches main without blobs if the checkout is shallow or lacks `origin/main`.
If the merge base already contains the reader, the proof uses the newest first-parent commit of main without it.
The archived base costs two serial Go builds, one for `legion` and one for Dispatch, plus the disk space for the extracted tree.
The proof pays that cost once per run that selects steps requiring a base.

Set `DELIVERY_RANK_STEPS` to a comma-separated list of check IDs or exact step names.
For example, `DELIVERY_RANK_STEPS=c-order,c-unread-move` selects the return-order cases, both holder comparisons, and the waiting issue moved during a read.
`DELIVERY_RANK_STEPS=c-unread-link,c-scope-expiry` selects the link added during a read and the timed reread for hidden inputs.
`DELIVERY_RANK_STEPS=c-order-holders-priority-first,c-order-holders-board-rank-alone,c-unread-holder` selects the three slot-holder steps.
The first two check that a holder inherits its dependent's rank without becoming a P0 holder.
The third checks that a holder's board move makes the daemon discard an answer that was still in flight.
`DELIVERY_RANK_STEPS=c-unread-waiting` selects the step in which a prerequisite finishes during a read, so one more issue waits for a slot.
It checks that the daemon discards the answer in flight and that the slots line then names that issue as the first waiter.
The script stops at the first failure.
`DELIVERY_RANK_EVIDENCE_DIR` keeps the transcript, driver output, and NATS, daemon and Dispatch logs.
If unset, the script creates and prints a directory under `TMPDIR`.
