# tree-signals (INFRA-602 step 1)

A listener on the dev box keeps the facts of the eight roster trees (`config.json`) and prints each
tree's active signals (dispatch://INFRA-602/artifact/alerts-design-md, plan-md). It sends no
message and writes only under `~/.local/state/tree-signals/`. Run everything on the dev box host.

```sh
bun scripts/tree-signals/cli.ts INFRA-1098   # one root; --all for every root
```

It prints the last full read's time and the unknown-fact count, then each active signal, newest
first: rule, link, the numbers that crossed the limit, start (`since at least` when the source does
not date it) and the advice ledger's row. It exits 1 when the last full read is over 2 hours old.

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

## The listener

```sh
bun install
systemd-run --user --unit=tree-signals --working-directory=$PWD --property=Restart=on-failure \
  --setenv=PATH=$HOME/.dotfiles/shims:$HOME/.mise/installs/bun/1.4.4/bin:$HOME/.mise/shims:$HOME/.local/bin:/usr/local/bin:/usr/bin:/bin \
  --setenv=AGENT_SHIM_AGENT=tree-signals --setenv=ENVOY_CONFIG_FILE=$HOME/.config/legion/envoy.json \
  $HOME/.mise/installs/bun/1.4.4/bin/bun scripts/tree-signals/listen.ts
```

`AGENT_SHIM_AGENT` routes `gh` to the GitHub App (`sjawhar-agent[bot]`). Each minute an event pass
reads what frames named, and after a push to a default branch its approved pull requests' conflicts;
each hour a full read reads every tree, and `hourly.log` gets `cli.ts --all`. GitHub reads stay
within 300 points an hour. `journalctl --user -u tree-signals` has one line per read.

## The daily check

`check.ts` reads the trees afresh (150 points of its own) and compares them with the store:
membership with tree, role and link both ways, then a random sample's facts and signals. A
difference is `store newer` when every read behind the stored fact is later than the fresh one, a
`lag` when the fact's own change time falls after the store's read and at most 10 minutes (70 for
checks and work) before the fresh read, and otherwise a mismatch. It exits 1 on a mismatch, 2 when
it compared nothing, and appends a line to `checks.log`. `--db <copy> --reuse-fresh --plant <item>`
runs the controls. The timer runs it with `--daily`, and the seventh daily line stops the timer:

```sh
systemd-run --user --on-calendar='*-*-* 12:00:00 UTC' --unit=tree-signals-check --working-directory=$PWD \
  --setenv=PATH=... --setenv=AGENT_SHIM_AGENT=tree-signals --setenv=ENVOY_CONFIG_FILE=$HOME/.config/legion/envoy.json \
  $HOME/.mise/installs/bun/1.4.4/bin/bun scripts/tree-signals/check.ts --daily
```
