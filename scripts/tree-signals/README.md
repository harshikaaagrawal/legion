# tree-signals (INFRA-602 step 1)

A listener on the dev box keeps the facts of the eight roster trees (`config.json`) and prints each
tree's active signals. Design: dispatch://INFRA-602/artifact/alerts-design-md. Plan:
dispatch://INFRA-602/artifact/plan-md. It sends no message and writes only under
`~/.local/state/tree-signals/`.

## Read a tree's signals

```sh
bun scripts/tree-signals/cli.ts INFRA-1098   # one root
bun scripts/tree-signals/cli.ts --all        # every root
```

It prints the last full read's time and the count of unknown facts, then each active signal, newest
first: the rule, the item's link, the numbers that crossed the limit, when it started, and the row
of the advice ledger. `(since at least)` marks a start the source does not date. It exits 1 when the
last full read is over 2 hours old. Run it on the dev box host: the store is the host's
`~/.local/state/tree-signals/tree-signals.db`.

| Rule | Fires when | Clears when |
| --- | --- | --- |
| S1 approved-not-queued | approved on its head, checks passed, out of the queue for 6h | it enters the queue, merges or closes |
| S2 approved-pile-up | 2+ open pull requests approved 6h and out of the queue | fewer than 2 remain (merge, queue, close) |
| S3 conflict | approved and conflicting with its base for 6h | conflict gone with an approval on the head, merge or close |
| S4 review-loop | 3+ change-request reviews | it merges or closes |
| S5 no-merge | an approved open pull request and no merge for 12h | a pull request of the tree merges |
| S6 done-with-open-work | a done issue has an approved open pull request | it merges or closes |
| S7 idle-blocker | a blocker not done, or a child at work, with no work for 24h | it shows work or is done |
| S8 old-pr | open 72h | it merges or closes |

## Run it

```sh
bun install
systemd-run --user --unit=tree-signals --working-directory=$PWD --property=Restart=on-failure \
  --setenv=PATH=$HOME/.dotfiles/shims:$HOME/.mise/installs/bun/1.4.4/bin:$HOME/.mise/shims:$HOME/.local/bin:/usr/local/bin:/usr/bin:/bin \
  --setenv=AGENT_SHIM_AGENT=tree-signals --setenv=ENVOY_CONFIG_FILE=$HOME/.config/legion/envoy.json \
  $HOME/.mise/installs/bun/1.4.4/bin/bun scripts/tree-signals/listen.ts
```

`AGENT_SHIM_AGENT` makes the `gh` shim route each read to the GitHub App (`sjawhar-agent[bot]`).
The listener's journal (`journalctl --user -u tree-signals`) has one line per read: points, unknown
facts, frames per repository, and any repository with no frame for 24 hours. `hourly.log` holds the
output of `cli.ts --all` after each full read. `bun test scripts/tree-signals` runs the rule tests.

## The daily check

`check.ts` reads the trees afresh and compares them with the store: membership with each item's
tree, role and link, both ways, then the facts and signal states of a random sample. It exits 1 on
any mismatch, naming it, and 2 (UNKNOWN, never a pass) when it compared no sampled item; it appends
one line to `checks.log`. A difference is `unknown: store newer` when the store read the item after
the fresh read, and a `lag` when the source dates the change after the store's last read and at most
10 minutes (70 for check rollup and last work) before the fresh read; the line counts both. Unknown
starts are reported as unknown, never as a pass. Its fresh read spends
from its own 150 points a run (`checkPoints`), never from the listener's 300 an hour.
`--db <copy>` checks a copy and logs nothing, `--plant <item>` adds an item to the sample, and
`--reuse-fresh` takes the last fresh read (`fresh.json`); the controls use all three. The timer
runs it with `--daily` at 12:00Z, and the seventh daily line stops the timer:

```sh
systemd-run --user --on-calendar='*-*-* 12:00:00 UTC' --unit=tree-signals-check --working-directory=$PWD \
  --setenv=PATH=... --setenv=AGENT_SHIM_AGENT=tree-signals --setenv=ENVOY_CONFIG_FILE=$HOME/.config/legion/envoy.json \
  $HOME/.mise/installs/bun/1.4.4/bin/bun scripts/tree-signals/check.ts --daily
```
