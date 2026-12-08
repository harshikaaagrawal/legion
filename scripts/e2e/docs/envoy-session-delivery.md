# envoy-session-delivery.sh

- `envoy-session-delivery.sh`

  every Envoy event reaches a real Oh My Pi session and a real Claude Code session under `legion claude-bridge` exactly once
  — agent sends and Dispatch messages, comments on a followed Dispatch issue (in their publish order), role publishes through the listener, core role publishes through the role lane, and a publish to the team topic both sessions follow
  — also when it was published while the session was killed and resumed, its NATS connection was cut, either of two listeners was killed, or Dispatch was SIGKILLed right after its writes, all built from the checkout and run in an issue pod;
  and a message stored on a session's own agent subject before that session first registers reaches it once;
  with `--build-from` an earlier revision's listener and plugins show the losses under a session restart.
  The listener Dispatch sends through names Dispatch's principal and Dispatch presents its identity there, so every Dispatch message must arrive once in every window but d, whose killed listener Dispatch cannot reach.
  Manual, never CI.

  `--serve` runs the same stack and leaves it up instead of driving the windows, which is how a check that drives a browser gets a live stack to open.
  It serves Dispatch's web app built from the checkout: the build `SESSION_DELIVERY_WEB_DIST` names, else one it builds itself.
  Both sessions use a Dispatch-enabled `envoy.json`, so a person's Send from the page can reach the session as that person's own turn.
  The script prints the Dispatch URL, Agents page, session IDs, Claude Code's `CLAUDE_CONFIG_DIR` and transcript, database name, and evidence directory.
  To restart only Claude Code, run the printed `kill -USR1 <pid>` command, including when you run `--serve --plugins-from <rev>`.
  The script resumes Claude Code with the same session ID and transcript, without publishing test events or restarting Oh My Pi or Dispatch.
  Wait for `Claude Code restart complete:` before reopening its live view.
  See the [full guide](#envoy-session-deliverysh) for browser sign-in, request logs, and socket paths.

  The browser those checks drive is Playwright's own, kept on the issue's own volume rather than on the container's disk, which is small enough that filling it evicts the pod.
  From `packages/dispatch`, once per pod:

  ```sh
  PLAYWRIGHT_BROWSERS_PATH="$TMPDIR/ms-playwright" bunx playwright install chromium
  ```

  That installs Chrome Headless Shell 156.0.8078.4 under that directory, and a run that exports the same `PLAYWRIGHT_BROWSERS_PATH` launches it with no `executablePath` of its own.
  No script CI runs downloads it

INFRA-594's live proof: every Envoy event reaches a real Oh My Pi session and a real Claude Code session exactly once, also when it was published while the session, its NATS connection, either listener or Dispatch was down, and when it was stored for a session before that session first registered (INFRA-771).
Manual: it needs a model provider and is never wired into CI.

```bash
LEGION_TEST_PG_DSN='postgres://postgres@127.0.0.1:<port>/postgres?sslmode=disable' \
  bash scripts/e2e/envoy-session-delivery.sh     # → "ENVOY SESSION DELIVERY: PASS …", exit 0

# Negative controls: the listener and both plugins of an earlier revision.
… bash scripts/e2e/envoy-session-delivery.sh --build-from c3d09eec --expect-lost agent,issue,role
… bash scripts/e2e/envoy-session-delivery.sh --build-from 926040d9048572765639e56d516226b822288b46 --expect-lost role

# The rollout state production meets first: this checkout's hub with the plugins of the release
# before it.
… bash scripts/e2e/envoy-session-delivery.sh --plugins-from origin/main

# The upgrade: the sessions start on the plugins of <rev> and are resumed on this checkout's, so
# one session's own life crosses the release — the move every Legion worker makes when its image
# is re-pinned. Only with disruption a, which is the window it upgrades in.
… bash scripts/e2e/envoy-session-delivery.sh --disruptions a --resume-plugins-from origin/main
```

The sessions' model key is read from a file, `/var/run/model-gateway-key/key` by default, where every role pod mounts the model gateway's key (no process of the pod carries it in its environment);
`SESSION_DELIVERY_MODEL_KEY_FILE` names another.
The script reads it into a shell variable it never exports and hands it to the two sessions alone, as their `ANTHROPIC_API_KEY`, beside `ANTHROPIC_BASE_URL` when the caller sets it;
it never prints it, and refuses (exit 2) a file it cannot read or one that is empty.
A caller's own `ANTHROPIC_API_KEY` reaches nothing the run starts.

For browser requests under `--serve`, send `X-Dispatch-User: live-delivery`.
In Playwright, set it in `extraHTTPHeaders`.
The local stack trusts this header through `DISPATCH_IDENTITY=header:X-Dispatch-User` and `DISPATCH_IDENTITY_HEADER_TRUSTED=1`.

Only `--serve` accepts `--log-model-requests`.
This option gives both sessions a logging proxy in front of the model gateway that `ANTHROPIC_BASE_URL` specifies.
The proxy writes one JSON line per request to `logs/model-requests.jsonl` in the evidence directory.
It records header names, the model, and the thinking configuration, but no header values or messages.

It runs in an issue pod: no Docker, tmux or root.
It needs `go` (only to build a Go part that no prebuilt input below names), `bun`, `jq`, `curl`, `socat` 1.8.0 or later (its `ACCEPT-FD` address), `setsid`, `psql`, `git`, `tar`, `mkfifo` and `python3` (for [`lib/held-port.py`](./lib/held-port.md#libheld-portpy)), and the checkout's `node_modules` (`bun install`).
Everything is built from the checkout, by the script itself unless a prebuilt input in the table below names its caller's build of that part:

- `natsd` (`packages/envoy/internal/testnats/cmd/natsd`) with JetStream on a store directory of the run's own;

- two listeners, machine id `shared`, where both sessions register, and machine id `dispatch`, the one Dispatch sends through, which names Dispatch's principal (below);

- `dev-oidc-issuer` (`packages/envoy/cmd/dev-oidc-issuer`), the local stand-in for a cluster's ServiceAccount token issuer, which runs for the whole run and writes Dispatch's token into a file of the run's own, rewriting it before it lapses;

- Dispatch (`envoy-dispatch`), on a database the run creates in the Postgres `LEGION_TEST_PG_DSN` names and drops on exit.
  The script starts no Postgres; in a pod, start one as `docs/solutions/testing/the-real-dispatch-stack-runs-inside-a-legion-pod-with-no-postgres-no-docker-and-no-root-INFRA-42.md` says (Dispatch needs pgvector);

- an Oh My Pi session, `omp --mode rpc --no-extensions -e <pi-envoy>`, the plugin packed by [`lib/pack-plugin.sh`](./lib/pack-plugin.md#libpack-pluginsh);

- a Claude Code session, `legion claude-bridge -- claude -p --input-format stream-json
  --output-format stream-json --verbose --replay-user-messages --thinking-display summarized …`,
  configured as `packages/daemon/internal/runtime/tmux/claude.go` configures a Legion pane:
  an MCP config that runs claude-envoy's `dist/envoy-channel.js`, both plugin directories, `LEGION_CLAUDE_INBOX` from the bridge.
  The claude-envoy plugin is the run's own copy, built from this checkout into its work directory (`packages/claude-envoy/scripts/build.ts --out`), since a pull request's tree carries no fresh `dist/` or `legion/`.
  Claude Code is `bunx --package @anthropic-ai/claude-code@<version> claude`.

Each session reads an `envoy.json` naming listener `shared` and, as its only NATS server, a `socat` proxy of its own, which the script can cut, with Dispatch off.
Dispatch reaches NATS through a proxy of its own too.

Listener `dispatch` names Dispatch's principal (`ENVOY_DISPATCH_PRINCIPAL=system:serviceaccount:e2e:dispatch`) and verifies the issuer's tokens (`ENVOY_OIDC_ISSUER`, `ENVOY_OIDC_AUDIENCE`), and Dispatch presents its token (`ENVOY_ACCOUNT_TOKEN_FILE`), as a deployment gives Dispatch its identity: the listener takes a send's source `dispatch` from that principal alone, and Dispatch makes every send on its identity, so a send it makes on no identity or one the listener refuses is a Dispatch message that never arrives.
A listener that verifies identity tokens takes a bearer on every `/v1` call, so listener `dispatch` also takes a shared token of the run's own (`ENVOY_API_TOKEN`), which the script's own sends and publishes through it carry on curl's standard input; listener `shared` takes no credential.
Its restart in window d keeps the same settings.
The notes quote listener `dispatch`'s start line (`listener role marks: …`), which names the principal, at each of its starts, the token's length at each start of Dispatch, and, before the table, listener `dispatch`'s request lines of sends with source `dispatch` by status.
Cleanup removes the token file with the issuer.

Each session gets one setup prompt, which makes it follow `notifications.dispatch.issue.<KEY>.>` and the run's own team topic `notifications.team.live-delivery-<run>`, and hold a role of its own;
the listener's registry is then read to show them, and `GET /v1/sessions` to show each session's `delivery` reading `consumer` — read again with the table, and a failure either time
— so every count below is a count of what a session's own consumer carried.
Then eight windows run, each with one disruption, and every event of the window is published while the disruption holds:

| window | disruption |
| :--- | :--- |
| a | both sessions SIGKILLed (their whole process groups) and resumed under the same id: `omp --resume <session file>`; the bridge again, with `claude --resume <id>` |
| b | both proxies cut, until natsd's `/connz` shows neither session's agent or relay subscription, then restored |
| c | listener `shared` SIGKILLed and restarted |
| d | listener `dispatch` SIGKILLed and restarted |
| e | Dispatch's own NATS connection cut at its proxy, so its outbox cannot publish what the writes commit; Dispatch's writes made and Dispatch SIGKILLed right after they return; the proxy restored and Dispatch restarted, so events committed before the kill are published after the restart; the run prints the stream's stored time of each comment of the window beside the restart time |
| f | none (the control) |
| g | the Oh My Pi session stopped as a clean shutdown stops it, its stdin closed with no signal, so its plugin deregisters and the listener deletes its session consumer, and then resumed under the same id; the Claude Code session stays up |
| h | the Claude Code session SIGKILLed and replaced by one whose id has never registered, with the window's one envelope published on that id's own agent subject, and stored, before it starts |

Every server takes its port from [`lib/held-port.py`](./lib/held-port.md#libheld-portpy), never a port picked free a moment earlier.
natsd binds the client and monitor ports the kernel chooses (`-p -1 -m -1`), and the script reads both from its log.
Every other server restarts in a window, and a configuration names its port before it first starts:
the sessions' `envoy.json` names listener `shared` and a proxy, and Dispatch's environment names listener `dispatch` and its proxy.
So each serves on a copy of a listening socket a keeper (`held-port.py keep`, one per server) holds for the whole run:
each listener through `ENVOY_LISTEN_FD`, Dispatch through `DISPATCH_LISTEN_FD`, and each proxy as `socat ACCEPT-FD:3,fork` (the helper hands the socket over as descriptor 3).
The keepers use Unix sockets in a short, private directory under `/tmp`, separate from the evidence path.
The script removes that directory after the keepers stop.
A restart serves the same port, and nothing else can take it while the server is down.
A kept port with no server still listens: the kernel queues a connection and nothing answers it.
A client of a server a window has stopped therefore waits rather than being refused, and the script polls every kept port with a timeout (`curl --max-time`, and for a proxy a read of natsd's `INFO` line within 2 s).
Only a listener of a `--build-from` revision that takes no `ENVOY_LISTEN_FD` (`c3d09eec` and `926040d9` take none) binds a number:
it can bind only the `PORT` it is given, so it gets a port picked free below the kernel's ephemeral range, and its restart binds the same number again.

The script creates a separate, short, private directory at `/tmp/envoy-cc.XXXXXXXX` and reuses it across Claude Code restarts.
Claude Code uses this directory as `XDG_RUNTIME_DIR` for its mod socket.
The bridge uses the same directory as its `TMPDIR` for `legion-claude-*/inbox.sock`.
Claude Code and its children still use `sessions/cc/tmp` under the evidence directory as their `TMPDIR`.
The script stops its processes and removes the private directory and both sockets, leaving the evidence in place.

Windows a to g publish these events.
Each event carries a marker of its own in its text:

| kind | events |
| :--- | :--- |
| agent | `POST /v1/messages/send` to each session; a Dispatch message to each session (an aside from a session actor, on a second issue the sessions do not follow) |
| issue | two Dispatch comments on the followed issue |
| role | `POST /v1/messages/publish` to each session's role; a core NATS publish of an Envoy envelope on `notifications.role.<role>`, which the role lane forwards; each is expected once in every window, since a holder that is not live (window g's cleanly stopped session, whose claim stands) gets a `202` kept copy that its registration hands over when it comes back, and only a `404` publish, which kept nothing, is expected 0 times |
| team | `POST /v1/messages/publish` to the team topic both sessions follow, one event counted in both of them; `notifications.team.>` is a stream subject, so the publish is stored and each session's own consumer holds it until that session is back: in window a, which SIGKILLs both sessions, the row must still read 1 for each |

Window h publishes none of them.
Its one event is a core NATS publish of an Envoy envelope on `notifications.agent.<the new Claude Code session id>`, counted in that session alone.
It is a direct core publish rather than a `POST /v1/messages/send` because the listener refuses a send to a session it does not know, and that nothing knew the session yet is the whole case:
the stream captures `notifications.agent.>`, so the envelope is stored while no session of that id exists, and the listener must give the session's consumer the first sequence the stream holds on its own agent subject when it first registers.
An agent subject is one session's alone, so that start is never older than the session itself.
This is what sjawhar/legion#2720's deleted replay sweep did for a brand-new session.

The listener sends go to listener `dispatch`, and to listener `shared` in window d.
Every Dispatch message is expected once, whatever Dispatch answered, in every window but d: Dispatch sends it through listener `dispatch` on its own identity, so one it records failed, a send the listener refused among them, fails the run.
Window d alone kills that listener, by the rig's design, so there Dispatch cannot reach it:
its listener calls wait on the killed listener's kept port (a picked port refuses the connection), so its answer comes after the script's 20 s or records the attempt failed with no envelope.
Nothing was published for such a message, and window d expects it 0 times (`/0` in the table).

After each window, the script waits up to `SESSION_DELIVERY_SETTLE_S` for every marker to reach its session, then `SESSION_DELIVERY_HOLD_S` more for a repeat.
At the end it counts each marker in every transcript the session the event was meant for has had.
A session the run replaces writes a new transcript — window h replaces the Claude Code session — so the windows before the replacement are counted in the transcript it had then, and the run is judged as a whole.
Each later transcript's lines are counted on from the one before it, which the session wrote earlier, so the issue-order comparison reads one rising line number per session.
In the Oh My Pi session file it counts `envoy-message` cards and user messages.
In the Claude Code transcript `<CLAUDE_CONFIG_DIR>/projects/*/<id>.jsonl` it counts user messages (no tool results, no meta lines) and the `queued_command` attachments of prompts Claude Code took during a turn.
It does not count the assistant's replies, Claude Code's `queue-operation` and `api-request-blob` lines, or the plugins' own ledger entries.
The script prints one row per event, with its marker and one count per session.
It then reads the followed issue's comments back from the stream and checks that both transcripts show them in the order the stream stored them, their publish order.
Dispatch's outbox decides that order.
When it differs from the order the comments were written in, the run prints a `note:` line and does not judge it:
after a Dispatch process dies holding an outbox claim, the claimed event waits out the outbox's one-minute claim window while later events of the issue are published (`packages/envoy/internal/dispatch/outbox/publisher.go`, `claimWindow`), and window e shows this.
The run exits 0 only when every count is the expected one and the order holds.
For each wrong count, `wrong-counts.txt` lists every transcript line that carries the marker.

`--build-from <rev>` builds the listener, pi-envoy (packed by that revision's own `lib/pack-plugin.sh`), claude-envoy and the `legion` bridge from `<rev>`, extracted with `git archive <rev> | tar -x` into the run's directory, its `bun install`, pack and claude-envoy build run with the `bun` on `PATH` (`c3d09eec` and `926040d9` pin Bun 1.3.14 and both install and pack under 1.4.4).
claude-envoy is that tree's `scripts/build.ts --out` build when its `build.ts` takes `--out`;
a revision whose `build.ts` does not (`c3d09eec` and `926040d9` among them) is from before pull requests stopped committing `dist/`, and its committed `dist/` and `legion/` are used.
natsd and Dispatch stay this checkout's.
The bridge's argv carries `--replay-user-messages` only when that revision's `claudelaunch.go` (or, before it existed, `runtime/tmux/claude.go`) does.
`SESSION_DELIVERY_LISTENER_BIN` and `SESSION_DELIVERY_LEGION_BIN` are each, when given, the caller's build of the listener or the bridge from `<rev>`, which the run then does not build.
The script still reads `<rev>`'s source for how the listener takes its port and for that argv, so each of the two must be built from that tree.
`--expect-lost <kinds>` (`agent`, `issue`, `role`, `team`) turns the run into a negative control:
it exits 0 only when every event of those kinds in window a counted 0 in both sessions.
It prints the rest of the table and does not judge it.
Main before sjawhar/legion#2228 (`c3d09eec`) loses agent, issue and role events under a session restart.
The merge-forward head of #2228 (`926040d9`) recovers agent and issue events through `POST /v1/replay` and still loses role forwards.

`--plugins-from <rev>` builds pi-envoy and claude-envoy from `<rev>`, as `--build-from` builds them, and leaves the listeners, natsd, Dispatch and the bridge this checkout's:
the mixed rollout, a hub already updated serving a session that still runs the plugins of the release before it.
`--build-from` and `--plugins-from` each name the tree the plugins come from, so the run takes one or the other.
The listener this checkout builds refuses a registration it can give no session consumer before it writes anything, by the reason the canonical list holds (`ErrorWireSchema.reason`, `packages/envoy-client/src/transport.ts`), so `--plugins-from` names a tree whose plugins ask for one;
a tree from before they did is run with `--build-from`, which serves it the listener of its own revision.

`--disruptions a,c` runs only the windows named, any subset of `a` to `h`.
A subset that publishes no comment of the followed issue (`h` alone) has no comment order to compare, and the run says so rather than judging it.
It says so only on the evidence of its own `events.jsonl`, read back and holding no issue event: a record the run cannot read is named and fails the run, since it tells nothing about what was published.

| input | default | meaning |
| :--- | :--- | :--- |
| `LEGION_TEST_PG_DSN` | required | a loopback Postgres with pgvector; the run creates and force-drops a database of its own there with `psql`, gives Dispatch the connection string [`lib/loopback-dsn.sh`](./lib/loopback-dsn.md#libloopback-dsnsh)'s `run_database_url` rebuilds for that database, and refuses the DSN in `setup`, before any build or service, when [`lib/loopback-dsn.py`](./lib/loopback-dsn.md#libloopback-dsnpy) refuses the host or the rebuild |
| `SESSION_DELIVERY_MODEL_KEY_FILE` | `/var/run/model-gateway-key/key` | the file holding the sessions' model key, handed to Oh My Pi and Claude Code alone as their `ANTHROPIC_API_KEY` and never printed; the default is where every role pod mounts its model gateway's key |
| `ANTHROPIC_BASE_URL` | unset | when set, passed to Oh My Pi and Claude Code only, beside the key: a model gateway whose key the key file holds; an issue pod has no Anthropic key of its own; its `ANTHROPIC_BASE_URL` names its model gateway, and `/var/run/model-gateway-key/key` holds that gateway's key |
| `SESSION_DELIVERY_OMP` | `omp` on `PATH`, else `/opt/omp/bin/omp` | the Oh My Pi to run |
| `SESSION_DELIVERY_MODEL` | `claude-haiku-4-5` | both sessions' model (Oh My Pi gets `anthropic/<model>`) |
| `SESSION_DELIVERY_CLAUDE_CODE` | the worker image's pin (`packages/daemon/docker/claude-code/package.json`) | the Claude Code version `bunx` runs |
| `SESSION_DELIVERY_HEARTBEAT_MS` | `10000` | the sessions' `ENVOY_HEARTBEAT_MS` |
| `SESSION_DELIVERY_SETTLE_S`, `SESSION_DELIVERY_HOLD_S` | `60`, `15` | the per-window waits above; window e waits 60 s longer, the outbox's claim window |
| `SESSION_DELIVERY_EVIDENCE_DIR` | a fresh directory under `TMPDIR` | kept and printed: `table.txt` (its first line names the listener tree and the plugins' tree, and, when a prebuilt input is given, each part's source, an input by its path and SHA-256), `events.jsonl` (each event's marker, window, kind, the publisher's answer and the expected count), `logs/` (the builds, natsd, both listeners, Dispatch, `dev-oidc-issuer`, the proxies and each port's keeper, `keep-<server>.log`), `ports/` (the keepers' port files) and `sessions/<pi\|cc>/` (each launch's RPC output and stderr, and the transcripts) |
| `SESSION_DELIVERY_NATSD_BIN` | built here | a prebuilt natsd, which its caller builds from this checkout (`packages/envoy`, `./internal/testnats/cmd/natsd`) |
| `SESSION_DELIVERY_DISPATCH_BIN` | built here | a prebuilt envoy-dispatch, which its caller builds from this checkout (`packages/envoy`, `./cmd/dispatch`) |
| `SESSION_DELIVERY_OIDC_ISSUER_BIN` | built here | a prebuilt `dev-oidc-issuer`, which its caller builds from this checkout (`packages/envoy`, `./cmd/dev-oidc-issuer`) |
| `SESSION_DELIVERY_LISTENER_BIN` | built here | a prebuilt envoy-listener, which its caller builds from the listener tree, the commit `--build-from` names, else this checkout (`packages/envoy`, `./cmd/listener`) |
| `SESSION_DELIVERY_LEGION_BIN` | built here | a prebuilt `legion`, the bridge, which its caller builds from the listener tree, the commit `--build-from` names, else this checkout (`packages/daemon`, `./cmd/legion`) |
| `SESSION_DELIVERY_WEB_DIST` | built here | `--serve` only: Dispatch's web app already built, which its caller builds from this checkout, the directory `bun run build:web` in `packages/dispatch` writes (`packages/dispatch/web/dist`) |

Each prebuilt input is optional.
A part an input names is used where it is, never copied, and the script does not build it; a part with no input is built by the script from its tree.
The script makes a relative path absolute against the caller's working directory, so a later `cd` cannot change what it names.
Before it builds, writes or starts anything, it refuses (exit 2) a program that does not exist (a symlink to a missing path counts as missing), is a directory or another file that is not a regular file, has no execute permission or cannot be read.
It refuses `SESSION_DELIVERY_WEB_DIST` without `--serve`, since no other mode serves a page, and one that does not exist, is not a directory, holds no regular file `index.html` or holds a file or directory the script cannot read.
The script cannot tell which revision built an input, so it computes each one's SHA-256 in that check, and at the start of `build` it logs one `note` line per input, with its absolute path and SHA-256, for the caller to compare with the hash its own build recorded.
With any input given, the build note, the first line of `table.txt` and the `--expect-lost` verdict name each part's source: an input by its path and SHA-256, every other part by the tree it is built from.
The plugins they name are the ones built from the tree the plugins come from, the commit `--build-from` or `--plugins-from` names, else this checkout.
Under `--resume-plugins-from <rev>` the sessions run those plugins only after window a's resume; they start on `<rev>`'s, which the `upgrade:` note alone names.
A program's SHA-256 is `sha256sum` of the file.
The web directory's is the SHA-256 of the `sha256sum` lines of its regular files sorted by path, the first field of what this prints:

```sh
(cd -- <dir> && find . -type f -print0 | LC_ALL=C sort -z | xargs -0 -r sha256sum) | sha256sum
```

The run isolates caller variables for Dispatch, Envoy, NATS, Oh My Pi, Legion, Claude Code and PostgreSQL.
In `--serve` only, it passes `DISPATCH_RUM_APPLICATION_ID`, `DISPATCH_RUM_CLIENT_TOKEN`, `DISPATCH_RUM_SITE`, `DISPATCH_RUM_ENV` and `DISPATCH_TEST_RUM_INTAKE_ORIGIN` to the local Dispatch process.
Use fixture values and set `DISPATCH_TEST_RUM_INTAKE_ORIGIN` to the origin of a loopback HTTP capture.
The browser sends its batches to Dispatch; Dispatch sends the test batches to the capture.
If any RUM setting is present without a capture origin, `--serve` exits 2 before setup.
The shell trace does not include the RUM values.
`ANTHROPIC_BASE_URL` reaches the sessions alone, and `BUN_INSTALL_CACHE_DIR`, when the caller sets it, reaches `bunx`.
On any exit the run stops everything it started by the pid it was started as (a session or proxy by its process group, and each keeper after the servers) and drops its database.
Exit status: 0 pass, or the negative control holds;
1 a wrong count, an order break or a failed step (`FAIL <step>: …`); 2 refused (an input or tool is missing, or an input is wrong).
Do not edit the script while a run is going: bash reads it as it runs.
