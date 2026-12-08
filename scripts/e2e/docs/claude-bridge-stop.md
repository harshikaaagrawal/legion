# claude-bridge-stop.sh

- `claude-bridge-stop.sh`

  stops the worker image's pinned Claude Code behind two real builds of `legion claude-bridge`, driving its Unix inbox and daemon RPC over stdin/stdout.
  It compares the checkout with `--base` for the stop capability, and records the raw stream, transcript, native Claude PID, timing and verdict for each case.
  Manual: a real model, no Dispatch, no daemon service and no database.

Run from the checkout with Linux, Go, Bun and bunx, Git and tar, and a writable, absolute `TMPDIR` short enough for the bridge's Unix socket.
Use a model key file (default `/var/run/model-gateway-key/key`, or set `CLAUDE_BRIDGE_STOP_MODEL_KEY_FILE`) and, for a gateway, set `ANTHROPIC_BASE_URL`.
The key's value is not an argument or an evidence field.
The default model is `claude-haiku-4-5`; `CLAUDE_BRIDGE_STOP_MODEL` can name the same model on another route.

```bash
base=5b588242a2ecb93bbdec78643e035dfe5dfa0dc0
bash scripts/e2e/claude-bridge-stop.sh --base "$base"
```

The script builds `legion` from the current checkout and from a `git archive` of `--base` under `TMPDIR`, then runs both against the exact Claude Code pin in `packages/daemon/docker/claude-code/package.json`.
The Bun tap relays the bridge's stream-json unchanged except for any occurrence of the model key.
It records the Claude PID from `initialize` and `system:init`, not bunx's launcher PID.
A real stdio MCP server records the two inbox variables from its own environment; it does not send messages or start a turn.

- `c-bridge-stop` sends on the Unix inbox during fresh `/rename` and resumed `initialize` startup, and again on a later turn.
  It writes Stop as soon as the turns watch names the turn; an attempt counts only when the raw capture puts the first interrupt before that step's `system:init`.
  Each early case gets up to three attempts to reach that window, not three attempts to meet the stop bound.
  The trace records whether the bridge sends a second interrupt at init.
  Another turn starts with a daemon `prompt` RPC and is stopped after its foreground `sh ./slow.sh` writes a marker; left alone the script sleeps 30 times for 1 second.
  The interrupted result and Stop answer must arrive within 2 seconds, with the answer after the result.
  Claude may end that turn `aborted_streaming` or `aborted_tools`; 33 seconds after the marker the script must not have written `slow-finished`, and the shell PID in `slow-started` must have exited.
  The bridge must emit one `agent_end`, plus a `prompt_result` without a provider failure for the daemon prompt.
  The next inbox Send must receive a reply in the same session from the same native process.

- `c-bridge-queue` queues two messages with distinct Dispatch IDs behind a running delivery and checks their withdrawal codes, the stop answer's order, and that neither prompt appears in Claude's input or transcript, including after the next Send.

- `c-bridge-nothing` checks that stopping an idle session changes neither the stream nor the transcript and that a stale turn ID leaves a new 30-second tool turn to finish.

- The real-bridge part of `c-bridge-sign` checks that only the checkout's bridge advertises the stop socket to MCP.
  The base bridge must accept a kind-less delivery carrying the new `message` field exactly once.

The script prints the private evidence directory and keeps it on exit, including failed or unmeasured attempts.
`build-inputs.txt` records the base commit, archive path, Claude Code pin and build input hashes.
Each launch saves `trace.jsonl` (shared timestamped timeline of raw stdin/stdout, RPC, inbox, and measured facts), `transcript.jsonl` and `mcp-environment.json` when available.
`verdicts.jsonl` records per-case verdicts; exit 0 means every case passed, 1 means a case or run failed, and 2 means a prerequisite was refused.
Keep the evidence out of the checkout.

## Negative controls

The command above also runs the unchanged base bridge control.
To run each deliberately broken head, run the block below from the same checkout, with the bridge changes committed at `head`.
The copies share only the Git object store for reading `--base`; they are not worktrees.
The test driver and its assertions stay the same.

```bash
base=5b588242a2ecb93bbdec78643e035dfe5dfa0dc0
head=$(git rev-parse HEAD) # In a Legion jj checkout use: jj log -r @- --no-graph -T commit_id
git_dir=$(git rev-parse --absolute-git-dir)
controls=$(mktemp -d "$TMPDIR/bridge-controls.XXXXXXXX")
for control in no-init-retry premature-answer no-withdrawal; do
  tree="$controls/$control"
  mkdir -p "$tree/scripts/e2e"
  (set -o pipefail; git archive "$head" go.work go.work.sum packages/daemon packages/envoy | tar -x -C "$tree") || break
  cp scripts/e2e/claude-bridge-stop{.sh,.ts,-probe.ts} "$tree/scripts/e2e/" || break
  bun -e '
    const [control, dir] = process.argv.slice(1);
    const [file, before, after] = {
      "no-init-retry": ["bridge.go", "\t\t\tb.interrupt()\n", ""],
      "premature-answer": ["stop.go", "\tcase strings.HasPrefix(id, interruptPrefix):\n",
        "\tcase strings.HasPrefix(id, interruptPrefix):\n\t\tb.answerStop(\"stopped\", nil, nil)\n"],
      "no-withdrawal": ["stop.go",
        "\tn := len(slices.DeleteFunc(captured, withdraw))\n\tb.queue = slices.Delete(b.queue, n, len(captured))\n", ""],
    }[control];
    const path = `${dir}/packages/daemon/internal/claudebridge/${file}`;
    const source = await Bun.file(path).text();
    if (source.split(before).length !== 2) throw Error(`expected one mutation site in ${path}`);
    await Bun.write(path, source.replace(before, after));
  ' "$control" "$tree" || break
  status=0
  GIT_DIR="$git_dir" bash "$tree/scripts/e2e/claude-bridge-stop.sh" --base "$base" || status=$?
  printf '%s exited %s; inspect the evidence below\n' "$control" "$status"
  case "$control:$status" in
    no-init-retry:0 | *:1) ;;
    *) break ;;
  esac
done
```

- `no-init-retry`: read the **later turn** sample whose first interrupt preceded init.
  On the pin that drops that interrupt, the trace must show `terminalReason: "completed"`, `toolFinished: true`, no second interrupt, and a failed stop verdict.
  If the pin did stop on the first interrupt, report that result and the missing retry instead; neither a late sample nor a timeout demonstrates the drop.

- `premature-answer`: read the stop verdict and timing showing `answerAfterResult: false`, not just the process exit code.

- `no-withdrawal`: read the failed queue verdict and the two queued rows in `claude.in` and the transcript after the interrupted result.
  An unrelated model, build or startup failure is not a negative control.
