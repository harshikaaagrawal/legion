# codegraph-text.sh

- `codegraph-text.sh`

  a real Oh My Pi role session and its `deep-worker` see the CodeGraph warm-up rule and no index maintenance advice in the plugin's prompt, tool definition or results.
  The role session queries a scratch index after one source file changes, and the proof checks that the answers still report the change and that `node` returns the current source.
  Needs a Legion issue pod or a host with the same profile, pinned Oh My Pi and CodeGraph CLI; the model stand-in needs no model key.

```sh
bash scripts/e2e/codegraph-text.sh --tree /path/to/node_modules/@bopstack/pi-codegraph
bash scripts/e2e/codegraph-text.sh --installed
```

This live proof checks the text that the CodeGraph plugin sends to a real Oh My Pi session and its `deep-worker` subagent.
It checks the plugin's guidelines alongside the parent's role prompt, the tool definition each agent sees, and the output of the real plugin and CodeGraph CLI.
Both agents must see the launcher's warm-up rule, and no checked text may tell them to maintain the index.
The parent queries a three-file scratch project after one indexed file changes, checks that the queries report the change or return the current source, and checks that the force guards refuse calls without advertising example calls.

Run it in a Legion issue pod or on a host laid out like the worker image, with `LEGION_OMP_PATH` naming the pinned Oh My Pi, the checkout's Bun dependencies installed, and the image's CodeGraph CLI at `/opt/codegraph/bin/codegraph`.
`--tree` links an installed `@bopstack/pi-codegraph` directory into a scratch copy of the `legion` profile.
`--installed` copies the deployed plugin registration and uses its existing link to the installed plugin; it does not link a tree from the checkout.
The driver writes its profile, workspace, index and file-backed sessions under `$TMPDIR`, which must be set to an absolute directory outside `/tmp`, `HOME`, the repository checkout and `LEGION_WORKSPACE`.
It keeps the pod's settings overlays and appends one that routes both agents to a loopback stand-in, so no model key or live session database is needed.

Each check prints `ok` or `fail`, naming what it read and any offending line.
The exit status is 0 if all checks pass, 1 if setup or a check fails, and 2 for bad arguments.
Pass `--keep` to keep the scratch directory and its `requests.json` transcript; the driver prints the path.
