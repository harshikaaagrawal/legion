# forward-count.sh

- `forward-count.sh`

  reads retro and merge returns for a date window from deployed Dispatch, GitHub and the transcript store.
  With readings, it writes a verdict for each project and for the whole window.

```sh
bash scripts/e2e/forward-count.sh --from 2026-11-10 --to 2026-11-23 [--readings <readings.jsonl>]     # → "forward count: …", exit 0
bash scripts/e2e/forward-count.sh --from <release day> --days 14 --readings <readings.jsonl>
```

The script collects returns from the retro and the merge within a date window, across the projects a Legion daemon runs (checks `c-forward-count-history` and `v-forward-count`).
`collect` reads Dispatch for the returns, GitHub for each pull request's timeline, and the roles' own transcripts in the transcript store through `tq`; with `--readings` it then runs `resolve`, which writes `resolved.jsonl`, `summary.txt` for the window and `summary-<PROJECT>.txt` for each project.
Each collect reads its sources again, even when it reuses an output directory.
Without `--readings` the run stops after `collect`, with `returns.jsonl` for the readers to read.
The readers read each return by `packages/pi-legion/scripts/skill-scenarios/rubrics/forward-count.md`, the planted returns of `planted-for-readers.jsonl` first.
Reader 2 reads only returns that reader 1 does not count against R23.

Run `bun install` in the checkout.
The script needs `bun`, `gh` signed in, `jq`, and `tq` on PATH for the transcript store.
The shared operator Dispatch helper resolves the server URL and bearer as the `dispatch` command does.
It uses the same-server rule for file credentials and defaults to `${XDG_CONFIG_HOME:-$HOME/.config}/legion/envoy.json`.
The run writes that bearer into a file of its own `mktemp -d`, mode 0600, and deletes that directory at its exit.
It holds no GitHub credential at all: the count reads GitHub through `gh api`, which routes each call to the role App of the repository the path names, because a session of this fleet may not read a person's own `gh auth token` (the `gh` shim refuses it: "A call that acts as that login is the owner's own signature on GitHub; no agent process may use it").
The hosted control keeps the other channel, a `--github-token-file` and HTTP requests to `--github-api-url`, because its GitHub is a stand-in of the run's own that no `gh` reaches.
It reads and starts nothing else: no write of any kind reaches Dispatch or GitHub, which is why it is an `elsewhere` row of `.github/e2e-scripts.json`.

| exit | printed | when |
| :--- | :--- | :--- |
| 0 | `forward count: …`, with the window's summary where `--readings` was given | the run read the window and wrote its files |
| 1 | the program's own failure | `collect` or `resolve` failed |
| 2 | `UNKNOWN: <reason>` | nothing could be read: no Dispatch is named, no credential, no `bun`, `gh`, `jq` or `tq` on PATH, or a usage error |
