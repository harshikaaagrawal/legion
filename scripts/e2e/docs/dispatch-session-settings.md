# dispatch-session-settings.sh

- `dispatch-session-settings.sh`

  Dispatch's live view shows a real Oh My Pi session's current model and thinking level and switches them (INFRA-195), run in an issue pod:
  Oh My Pi in `--mode rpc` with this checkout's Envoy plugin, a real listener, `nats-server`, Postgres and Dispatch, and one held-open Chromium page.
  Each value the header shows matches the session's own RPC answers, its `/effort` output and its session file:
  before any turn; within 20 s of a change at the terminal, by a message or by a fallback;
  after a pick from either picker, including `auto` kept across a model pick, the level a model pick leaves (compared with a twin session), a pick during a turn, a refusal, and a pick to a stopped session that ends in the no-answer line and is refused `ACCEPT_STALE` once it resumes.
  A forged switch (refused by the send route, whose listener names Dispatch's principal, and then put on the bus), an Envoy message and an agent's bearer change nothing.
  An optional base URL per provider reaches the models through a model gateway.
  Another session, a resumed session and a new session each keep their own values.
  A switch is stored under the person who sent it

INFRA-195's local-stack proof.
Dispatch's live view shows a real Oh My Pi session's current model and thinking level and switches them from its header.
The stack is real: Oh My Pi with this checkout's Envoy plugin, an Envoy listener, NATS, Postgres, Dispatch built from the checkout, and its page driven in Chromium.
The rig never takes the page as its own oracle.
Each value the header shows is compared with what the session reports without the page:
RPC `get_state` (the model) and `get_available_models`, the `Thinking:` and `Available:` lines an `/effort` prompt prints (RPC `command_output`), the session file's `model_change`, `thinking_level_change`, `model-cooldown`, `entry_patch`, card and user-message entries, and Dispatch's stored messages, read with the person's header.

```bash
LEGION_TEST_PG_DSN='postgres://postgres@127.0.0.1:5433/postgres?sslmode=disable' \
  bash scripts/e2e/dispatch-session-settings.sh     # → "dispatch session settings e2e: PASS in <n>s", exit 0

# Through a model gateway: its key in the provider's key variable, its URL as the provider's base URL.
LEGION_TEST_PG_DSN=… ANTHROPIC_API_KEY=<gateway key> SESSION_SETTINGS_ANTHROPIC_BASE_URL=<gateway> \
  SESSION_SETTINGS_MODELS="anthropic/<id> anthropic/<id>" bash scripts/e2e/dispatch-session-settings.sh
```

The script does only the setup and the cleanup.
The driver, [`lib/dispatch-session-settings.ts`](../lib/dispatch-session-settings.ts), owns every Oh My Pi process and one held-open page, signed in as `alice`, and runs the checks in order, each its own function.
The parts it drives are its siblings in `lib/`:
[`session-settings-omp.ts`](../lib/session-settings-omp.ts) (Oh My Pi in `--mode rpc`), [`session-settings-services.ts`](../lib/session-settings-services.ts) (Dispatch, the listener and the bus), [`session-settings-browser.ts`](../lib/session-settings-browser.ts) (the held-open page), [`session-settings-session-file.ts`](../lib/session-settings-session-file.ts) (the session file's entries) and [`session-settings-common.ts`](../lib/session-settings-common.ts) (the rig's setup, the transcript and the waits).

The script uses the following setup:

- **It runs in an issue pod.**
  It needs no docker, tmux, mise or root.
  It uses `go`, `bun`, `jq`, `curl`, `psql`, `tar`, `python3` and `perl`.
  Each process the run stops leads a process group of its own: the script starts each service through [`lib/rig.sh`](./lib/rig.md#librigsh)'s `start_process`, and the driver starts each Oh My Pi through [`lib/own-group.ts`](./lib/own-group.md#libown-groupts)'s `ownGroup`, which needs `perl`.
  The cleanup stops each process with `SIGSTOP` before it ends it ([`lib/process-tree.sh`](./lib/process-tree.md#libprocess-treesh)'s `stop_pid`), and one check stops the main Oh My Pi so too.
  gVisor hangs up an orphaned process group that holds a stopped member when another member exits, and the group of every command an issue pod's bash tool runs is orphaned, so a stop inside the caller's group would hang up the caller too.
  In a group of its own, each stop reaches nothing of the caller's.
  The cleanup also ignores `SIGHUP` before it stops anything, so a second signal does not cut it short.

- **Oh My Pi runs in `--mode rpc`, as a Legion pane runs it, not as the TUI in tmux.**
  The command is `omp --extension <pi-envoy> --mode rpc`, with the plugin packed by [`lib/pack-plugin.sh`](./lib/pack-plugin.md#libpack-pluginsh) and unpacked as the worker image unpacks `/opt/legion/pi-envoy`.
  The driver reads and writes the RPC protocol on the process's stdin and stdout.
  The profile is an isolated `PI_CODING_AGENT_DIR` under a `HOME` of the run's own.
  That `HOME` links `.omp/natives` to the caller's cache, as [`lib/omp-home.sh`](./lib/omp-home.md#libomp-homesh) does.
  The Oh My Pi is `LEGION_TEST_OMP`, not a mise tool spec.

- **The model turns use the caller's own provider keys, not the Hawk gateway.**
  The script takes `ANTHROPIC_API_KEY` and `OPENAI_API_KEY` out of its environment before it starts anything, so no build, install, service or log of the run inherits them, and gives them back to the driver alone, which takes them off its own environment at once and passes them to each Oh My Pi it starts and to no other process (Chromium included).
  It sets no key of its own, and prints only each key's length.
  A key is needed only for a model of its provider.
  `SESSION_SETTINGS_ANTHROPIC_BASE_URL` and `SESSION_SETTINGS_OPENAI_BASE_URL` are optional: each one set is the `baseUrl` the run's `models.yml` gives its provider (`anthropic`, `openai`), so that provider's models are reached through a model gateway, whose key goes in the provider's key variable.
  The script takes both out of its environment with the keys and prints neither: its note says only whether each is set, and the evidence's copy of `models.yml` names the input in place of its URL.

- **Postgres is a loopback server the caller names**, in `LEGION_TEST_PG_DSN`, as for [`child-adoption.sh`](./child-adoption.md#child-adoptionsh).
  The script creates a database of its own in it with `psql` and force-drops it with `psql` on any exit.
  It takes the DSN only when [`lib/loopback-dsn.py`](./lib/loopback-dsn.md#libloopback-dsnpy) takes it, through [`lib/loopback-dsn.sh`](./lib/loopback-dsn.md#libloopback-dsnsh)'s `run_database_url`, which it calls in `setup`, before it builds or starts anything.
  Dispatch's `DATABASE_URL` is the connection string `run_database_url` rebuilds from the keywords libpq reads of the DSN, with that database as its `dbname`, so no client of the run is handed the DSN's own text, and `setup` refuses a DSN the rebuild cannot carry.
  psql is libpq, and Dispatch reads that rebuilt string with pgx (`pgxpool.ParseConfig`), which reads the keyword/value form as libpq does: the pinned `github.com/jackc/pgx/v5 v5.11.0` carries a port of libpq's parser, and `lib/loopback-dsn.sh` says what a raise of that pin moves.
  In a pod, start one without root as `docs/solutions/testing/the-real-dispatch-stack-runs-inside-a-legion-pod-with-no-postgres-no-docker-and-no-root-INFRA-42.md` says.

- **NATS is a pinned `nats-server`**: `LEGION_E2E_NATS_BIN`, or v2.15.1, which the rig installs once with `go install`.
  In an issue pod it installs into `/legion/scratch/bin`, on the issue's volume, and otherwise into the run's own directory.
  The server starts with JetStream on a port the kernel picks, as `child-adoption.sh` starts it.

- **No variable of the caller's shell named `DISPATCH_*`, `ENVOY_*`, `NATS_*`, `OMP*`, `PI_*`, `PGHOSTADDR`, `PGSERVICE` or `PGSERVICEFILE` reaches any process of the run.**
  A Legion pane's own Dispatch, Envoy and profile stay out of it, and the three `PG` variables stay out of every psql and every client the run starts.

**The listener names Dispatch's principal, and Dispatch presents its identity there** ([`lib/dispatch-identity.sh`](../lib/dispatch-identity.sh)), as a deployment gives it one.
The listener's send route takes the source `dispatch` from that principal alone, so `forged-switch-changes-nothing` sends its forged frame with the listener token, requires the refusal (403 whose `expected` is `["source"]`), and puts the same frame on the session's agent subject with a bare NATS client instead.

**The model list `picker-refusal` picks from is injected, not reported by the session.**
The check makes the session refuse a model because it has no key for that model's provider.
Under the run's keys, the session lists no such model, so its header cannot offer one.
A bare NATS client publishes a `settings` frame on `agentstream.<session>.frames`.
The frame's `seq` is above the session's own, and it lists the session's own models plus `google/gemini-2.5-flash`, a catalog model of a provider the run has no key for.
The person picks that model.
The refusal comes from the real session, and the page shows it.
The check then reloads the page, so that the session's next replay puts its real frame back.
Any process that can reach NATS can publish this frame.
That is the frames subject's existing exposure.

The default models are the cheapest reasoning models of each provider that the pinned host's `get_available_models` lists under a pod's keys:
`anthropic/claude-haiku-5-5` and `openai/gpt-5-nano`.
Their `/effort` lists differ, and the preflight refuses two models whose lists are the same.
`anthropic/claude-haiku-5-5` offers `off, auto, low, medium, high, xhigh, max`, and `openai/gpt-5-nano` offers `off, auto, minimal, low, medium, high`.
Before any check, the preflight runs a one-word prompt on each model, in a session with no plugin.

The rig serves the checkout's built `packages/dispatch/web/dist` live.
Do not run `bun run build:web` or `bun run e2e` in this checkout while a run is live.

Each item below names an input and its default, then what it means.

- `LEGION_TEST_PG_DSN` — required

  a loopback PostgreSQL with pgvector; the run makes and drops its own database there, and takes the DSN only when [`lib/loopback-dsn.py`](./lib/loopback-dsn.md#libloopback-dsnpy) takes it

- `LEGION_E2E_NATS_BIN` — the pinned `nats-server` v2.15.1, installed as above

  another `nats-server`

- `LEGION_TEST_OMP` — the `omp` on `PATH`, else the worker image's `/opt/omp/bin/omp`

  the Oh My Pi to run.
  The rig refuses a host whose first replay has no `commands` frame, because that host cannot run typed input from Dispatch

- `SESSION_SETTINGS_MODELS` — `anthropic/claude-haiku-5-5 openai/gpt-5-nano`

  two `provider/id` models the caller's keys serve.
  The first is the profile's default model (every `modelRoles` entry) and the fallback target.
  Two Anthropic models run every check but `fallback`:
  Oh My Pi skips a same-provider fallback candidate after a turn with another Anthropic model's signed thinking, and only retries (dispatch://INFRA-309)

- `ANTHROPIC_API_KEY`, `OPENAI_API_KEY` — required for a model of that provider

  passed through to Oh My Pi only

- `SESSION_SETTINGS_ANTHROPIC_BASE_URL`, `SESSION_SETTINGS_OPENAI_BASE_URL` — unset

  each one set, the `baseUrl` the run's `models.yml` gives that provider, such as a model gateway's; an `http://` or `https://` URL of letters, digits and `:/._~-` alone ([`lib/model-endpoint.sh`](./lib/model-endpoint.md#libmodel-endpointsh)'s `model_base_url_refusal`), refused naming the input and never printed

- `SESSION_SETTINGS_CHROMIUM` — `/usr/bin/chromium`

  the Chromium Playwright launches (`executablePath`); a pod has no Playwright browser of its own

- `SESSION_SETTINGS_EVIDENCE_DIR` — a fresh directory under `TMPDIR`

  kept and printed: `transcript.log`; `checks/`, one screenshot per check;
  `logs/`, with the builds, the services, each Oh My Pi's stderr and RPC events (`omp-<label>.rpc.jsonl`), the Oh My Pi logs (`logs/omp/`) and the profile's `config.yml` and `models.yml` (each base URL's input named in place of its URL); and `sessions/`, each session file

The profile's `config.yml` sets `defaultThinkingLevel: low` and every `modelRoles` entry to the first model, so no side request (a title, a summary) goes to another model.
It also sets `retry.fallbackChains` (the key the fork's `session/retry-fallback-chains.ts` reads) from `rig-broken/broken-model` to the first model.
`models.yml` adds the provider `rig-broken`:
a literal key and one model, `broken-model`, whose `baseUrl` is a loopback port that a `python3` process of the run binds and never listens on.
Every connection to that port is refused.
With a base URL input set, `models.yml` also gives its provider that `baseUrl`, which overrides the provider's own endpoint for its catalog models.

Each check prints `== <name>`, what it observed, and `ok <name>`.
The first check that fails ends the run non-zero and names itself.
Check 2 of the plan is three checks here, so a passing run prints 19 `ok` lines.
On any exit, the script stops what it started by the pid it started:
the `nats-server`, the listener, Dispatch, the token issuer of Dispatch's identity, the port holder and every Oh My Pi in `$work/omp.pids`.
It stops an Oh My Pi only while that pid's command line still names the run's work directory.
It also drops the database and removes the work directory.

Each item below names a check, then what it holds.

- `header-before-any-turn`

  before any prompt, the header shows `get_state`'s model and the level on `/effort`'s `Thinking:` line.
  The model picker offers exactly what `get_available_models` lists, and the thinking picker offers `/effort`'s `Available:` list, in its order.
  No turn has run in the session file or on the page

- `terminal-set-model`

  RPC `set_model` to the second model, then back to the first.
  The same open page shows each within 20 s of the RPC answer, `get_state` agrees, and the session file gains no user message

- `terminal-set-thinking`

  RPC `set_thinking_level medium`.
  The page shows it within 20 s, `/effort` reports it, and no user message is added

- `terminal-typed-effort`

  an RPC `prompt` of `/effort high`, the host's own typed route.
  It prints `Thinking set to high.`, the page shows `high` within 20 s, and no user message is added

- `message-switch`

  the composer sends `/model <second>` as a Send.
  The header shows it within 20 s, and the session replies `Model set to <second>.`

- `picker-model`

  a pick of the first model.
  Dispatch stores `/model <first>` authored by `alice`, the thread shows it as hers, and the session's reply `Model set to <first>.` shows on the switch line and in the thread.
  `get_state` and the header agree, and the header shows the level `/effort` reports.
  A composer prompt then runs, and its turn's `model` is the first model in the session file and on the page's turn label

- `picker-auto-kept`

  a pick of `auto`, then a pick of the second model.
  `/effort` still reports `auto`, and the header shows `auto`

- `picker-level-after-model`

  a concrete level of the second model that the first model lacks (`minimal` by default), then a pick of the first model.
  The level the header shows, and the one `/effort` reports, equals what `/effort` reports in a twin session after a person's `/model <first>` Send.
  The twin is a second session of the same profile, brought to the same model and level through RPC

- `picker-effort`

  a pick of a concrete level (`medium`).
  `/effort` reports it, and the header shows it

- `picker-during-turn`

  while a prompt runs `sleep 45` in the bash tool, a pick of the second model.
  The session answers within 30 s, while `get_state` still says the turn is streaming.
  Oh My Pi chooses the route that serves a run once, at the run boundary, so every request of that run is on the first model, each request started after the answer included, and at least one request starts after the answer.
  The next composer prompt runs on the second model

- `picker-refusal`

  the injected list described above, then a pick of `google/gemini-2.5-flash`.
  The switch line reads `The session answered: Failed to set model: No API key for google/gemini-2.5-flash`.
  `get_state`, `/effort` and the header are unchanged.
  A reload brings back the session's own list

- `forged-switch-changes-nothing`

  two sends to the session.
  First, a frame forged with the listener token:
  a person-shaped steer naming a message Dispatch never stored, with the body `/model <the other model>`.
  The send route refuses it, 403 whose `expected` is `["source"]`, since the listener takes the source `dispatch` from Dispatch's principal alone, and the check fails on any other answer.
  A bare NATS client then publishes the same frame on `notifications.agent.<session>`, in the envelope the send route would have stored for it (source `dispatch`, a new event id and dedupe key).
  Second, an Envoy message `/effort <another level>` from a second client registered with the listener.
  The session file records the forged attempt as handled (`envoy-dispatch-handled-attempt`), and both arrive as cards.
  The check prints the refusal and the card of the frame from the bus.
  `get_state` and `/effort` are unchanged.
  The check prints the values before, the values after, and what each would read had a switch been applied, which is its negative control

- `agent-token-refused`

  `POST /api/v1/agents/<id>/messages` with the body `/model <the other model>` and the session's Dispatch bearer gets 403 `OAUTH_SCOPE_REQUIRED`: that bearer holds no `person` scope.
  Dispatch stores nothing new, and the session is unchanged

- `other-session-unchanged`

  a second session of the same profile, started before every switch, still reports the model and level it started with (`get_state`, `/effort`)

- `no-answer`

  the session's Oh My Pi gets `SIGSTOP`, and then a model is picked.
  Dispatch's send does not fail: its attempt stays `pending` or `sent`.
  After 30 s the switch line reads the no-answer text, the header keeps the values it had, and the pickers come back.
  The process gets `SIGCONT` 65 s after the message was stored, so the late frame arrives as a card and a handled attempt.
  The session's log records Dispatch's refusal (`attempt 1 was requested more than a minute ago`).
  The same accept, asked again with the session's bearer, answers 409 `ACCEPT_STALE`.
  `get_state` is unchanged, and Dispatch records no acceptance

- `resume-keeps-switch`

  one page, held open from before the first relaunch to the last step, and three steps.
  **The switch stays (A2):** the process ends and is started again with `--resume <session file>`, which opens the same session;
  `get_state` and `/effort` show the model and level picked last.
  **Numbering:** once the resumed process has registered, a bare NATS client subscribes to `agentstream.<session>.control` and waits up to 30 s for the first control message the relay sends there (its `watch`, about every 10 s while a page is open), then 1 s more;
  RPC `set_thinking_level` to another level then shows on the held page within 20 s with no reload, and the level set back shows too.
  **Arming:** the process ends again and is started with `--resume <session file> --model <the other model>`;
  `get_state` shows that model, and with no RPC change and no reload the held page shows it within 20 s of the registration.
  The screenshot is the held page then.
  RPC `set_model` (and `set_thinking_level`, when the level moved) puts the session back on the model and level picked last, and the reloaded header shows them.
  A held-page step that times out reloads the page, to tell a report the page missed from one never made, and fails naming its step

- `new-session-defaults`

  a new session of the same profile reports the profile's default model and `low`, through RPC and on its own live view

- `fallback`

  a pick of `rig-broken/broken-model`, then a composer prompt.
  That request fails, and the session file gains a `model-cooldown` for `rig-broken/broken-model` and a `retryRecovery` naming the first model, which serves the retry.
  The header shows the first model within 20 s of the `model-cooldown` entry, with no further user message.
  The check prints how each request of the run ended, including the retry on the fallback model

- `attribution`

  `bob` sends a switch with `X-Dispatch-User: bob`, the header's own body (`/model <id>` as a steer).
  Dispatch stores it as `bob`'s, the session answers it, and `alice`'s held-open page shows `bob` beside it in the thread

The run starts no session on a `@sjawhar/pi-envoy` released before the settings frame.
The listener refuses every Oh My Pi session on a pi-envoy below 14.1.0 (`consumerPluginMinimumVersion`, `packages/envoy/cmd/listener/session_delivery.go`), and every release it admits sends the settings frame, so no session can reach the state such a check would prove.
The page's notice for a session that sends no settings frame stays proven by `packages/dispatch/web/src/features/agent-view/conversation.test.ts` ("a replay with no settings frame asks for a restart on a newer pi-envoy") and `SessionSettings.test.tsx` ("a session that cannot switch here shows what it reports, no picker, and why").
