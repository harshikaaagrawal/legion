# claude-backend-tmux.sh

- `claude-backend-tmux.sh`

  `worker_backends` on tmux: an implementer the daemon runs on Claude Code (`legion claude-bridge -- claude -p`) registers its Claude Code transcript as its session, takes its phase, is reminded by Claude Code's own `Stop` hook when a turn of its ends with that phase still open, completes it through the `legion` MCP tool's `handoff_complete` naming the Dispatch handoff record it wrote under that session beside its pushed commit, which changes nothing under `.legion/`, and, its pane killed, relaunches with `claude --resume` into the same session id, its earlier turns unchanged on disk and in its context.
  Its Oh My Pi tester then sends the issue back from testing once with the verdict `fail`, naming one correction, for a second implementer step, whose start the daemon reads with the Claude Code implementer live, and which the implementer ends by pushing that correction to the same pull request and completing again.
  With no `docker` on `PATH` it runs Postgres on the host's `legion-testpg` and NATS with `go run` of the nats-server `packages/envoy/go.mod` pins, and with no `claude` it installs the Claude Code `/opt/legion/claude-code` pins with `npm ci` and runs that.
  Run inside a Legion role's process, as in an issue pod, it first drops the role's own environment, and `LEGION_E2E_PROOF_HUMAN_SECRET` names a broker proxy profile of the proof human's App, which the driver's own `gh` alone runs through.
  With no `LEGION_E2E_REVIEW_APP_KEY_COMMAND` it takes the proxy route, where both roles act as the implement App and every GitHub call made with a role's credential goes through the secrets broker's airlock proxy.
  Before its teardown it reads its own Claude Code step's record with `step-models-check.sh`, which judges that second step and whose `--lower-one` control must fail it.
  Devbox, from the operator's own session, or Legion issue pod

```sh
LEGION_E2E_MODEL_ROUTE=gateway LEGION_E2E_CLAUDE_KEY_FILE=<file holding an Anthropic API key> LEGION_E2E_MODEL_GATEWAY_URL=<gateway>/anthropic \
LEGION_E2E_REVIEW_APP_KEY_COMMAND='<command that prints the review App PEM private key>' \
  bash scripts/e2e/claude-backend-tmux.sh     # → "claude backend e2e: PASS", exit 0
LEGION_E2E_MODEL_ROUTE=key-file LEGION_E2E_ANTHROPIC_KEY_FILE=<0600 file> \
LEGION_E2E_REVIEW_APP_KEY_COMMAND='<command that prints the review App PEM private key>' \
  bash scripts/e2e/claude-backend-tmux.sh     # the same, for a devbox with no Hawk gateway: one key file for both halves
LEGION_E2E_MODEL_ROUTE=key-file LEGION_E2E_ANTHROPIC_KEY_FILE=<0600 file holding the gateway key> LEGION_E2E_MODEL_BASE_URL=<gateway base URL> \
LEGION_E2E_REVIEW_APP_KEY_COMMAND='<command that prints the review App PEM private key>' \
  bash scripts/e2e/claude-backend-tmux.sh     # the same through an Anthropic-compatible model gateway: no Anthropic key
LEGION_E2E_MODEL_ROUTE=key-file LEGION_E2E_ANTHROPIC_KEY_FILE=<0600 file> \
  bash scripts/e2e/claude-backend-tmux.sh     # the same on the proxy route: no review App key command, both roles the implement App
LEGION_E2E_PROOF_HUMAN_SECRET=GITHUB_APP_SJAWHAR_AGENT \
LEGION_E2E_MODEL_ROUTE=key-file LEGION_E2E_ANTHROPIC_KEY_FILE=<0600 file holding the gateway key> LEGION_E2E_MODEL_BASE_URL=<the in-cluster model gateway's base URL> \
  bash scripts/e2e/claude-backend-tmux.sh     # the same from a Legion issue pod, on the proxy route, whose gh is not the proof human
```

The key file may come from a secret store whose client puts the key in one command's environment (the form `agent-secrets <NAME> -- <command>` takes).
Name the gateway key your deployment issues for proof runs, never a vendor key:
a run on a vendor key exercises no gateway, and the preflight's alias note shows which key the endpoint saw.
The key is written 0600, never printed and never in an argv, and the subshell's `EXIT` trap removes the file however the run ends (a failure, Ctrl-C, or a deadline that kills the shell), where a plain `rm` at the end would leave it behind:

```sh
(
  key=$(mktemp)   # 0600 already
  trap 'rm -f "$key"' EXIT
  <runner> <GATEWAY_KEY_NAME> -- sh -c 'umask 077; printf %s "$<GATEWAY_KEY_NAME>" >"$1"' sh "$key" &&
    LEGION_E2E_MODEL_ROUTE=key-file LEGION_E2E_MODEL_BASE_URL=<gateway base URL> \
      LEGION_E2E_CLAUDE_KEY_FILE=$key LEGION_E2E_ANTHROPIC_KEY_FILE=$key \
      LEGION_E2E_REVIEW_APP_KEY_COMMAND='<command that prints the review App PEM private key>' \
      bash scripts/e2e/claude-backend-tmux.sh
)
```

Claude Code has no box-login route: Claude Code 2.1.309 writes `~/.claude/.credentials.json` by writing a temporary file and renaming it over the old one, without following a symlink, so a symlinked credentials file would be replaced on its first token refresh and the operator's own file would keep a refresh token that is already spent.
This script keeps its key file and gateway.

**CI does not run this script.**
It runs in two places.
On a devbox it runs from the operator's own Oh My Pi session, on either route to GitHub below, and that session's `gh` is the proof human.
In a Legion issue pod it runs on the proxy route, with `LEGION_E2E_MODEL_ROUTE=key-file`, the model gateway's key file as `LEGION_E2E_ANTHROPIC_KEY_FILE`, `LEGION_E2E_MODEL_BASE_URL` the in-cluster model gateway, `LEGION_E2E_PROOF_HUMAN_SECRET=GITHUB_APP_SJAWHAR_AGENT` and no `LEGION_E2E_REVIEW_APP_KEY_COMMAND`.
It proves `worker_backends` on the tmux runtime: a real Go daemon whose `legion.yaml` puts the implementer on Claude Code (`worker_backends:
{implementer: claude}`) drives one scratch Dispatch issue, a real Oh My Pi architect and planner take it to implementing, the implementer runs as `legion claude-bridge -- claude -p …` in its pane, and its completion moves the issue to testing, where the daemon starts an Oh My Pi tester.
That tester's verdict `fail` sends the issue back from testing once, for a second step of the same Claude Code implementer, live in its relaunched pane, which is the step the run's reading of its own step records judges.
The checks:

- `claude-implementer-registers`: the implementer's claim registers its Claude Code transcript, `<state>/claude/<claim token>/projects/<cwd>/<session id>.jsonl`, as its session file and the session id as its session;
  its `claude` runs as a child of the run's `legion claude-bridge`, started with `--session-id <that id>`.
  The parent counts as the bridge only when its executable (`/proc/<pid>/exe`) is the run's `legion` and its arguments, read whole from the NUL-delimited `/proc/<pid>/cmdline` in the shell, are `claude-bridge`, `--` and the run's `claude`, in that order, after the executable's name:
  no other word of the command line counts, the pane's system prompt (past 64 KB, with newlines) included, and no pipe can end early on it.
  A failure prints the claude's ancestry.

- `stop-hook-reminds-the-open-phase`: told to answer in one line of prose and call nothing, the implementer ends a turn with `implementing` still open, so the pane's `legion` MCP server answers Claude Code's `Stop` hook with `{"decision":"block","reason":…}` (`legion_phase_hook`, the hook entries of `packages/claude-envoy/legion/hooks/hooks.json`, the endpoint `packages/claude-envoy/src/legion-phase-hook.ts`).
  The transcript holds that reason as one `Stop
  hook feedback` user turn carrying the reminder's own wording
  — "This reminder repeats at the end of every turn", a sentence of `owedReminder` in `packages/pi-shared/src/phase-stall.ts`, the only reminder text, so a later rewording of the rest of it does not break the proof silently
  — and an assistant turn follows that feedback, so the block carried the turn on in the same session rather than ending it.
  The run moves no `LEGION_STALL_*` number:
  this first reminder of a run is the hook's own answer as the turn settles, not a timer's, and the instruction before it resets the run of reminders, so no wait here rides on those four delays.

- `claude-implementer-handoff`: told through Dispatch to make the spec's one-file change, push it, write its handoff with `dispatch handoff-write`, open a pull request from the issue branch and call the `legion` tool's `handoff_complete`, it does:
  the daemon records the completion's Dispatch handoff record, which Dispatch holds as the issue's `implement` handoff written by the implementer's claim session (its Claude Code session, `assert_handoff_record`), and its commit, which the implement App authored and committed, which is on `sjawhar/legion-smoke` and which changes nothing under `.legion/`, and the transcript holds the `mcp__legion__legion` call with a result that is not an error.
  Exactly one pull request is open on `legion/<issue>` at the completion, and the teardown closes it.
  The daemon refuses a completion of implementing with none open, unless GitHub cannot be read or a merged one is recorded (`HANDOFF_NO_PULL_REQUEST`).

- `claude-background-tasks`: the implementer's Claude Code carries no `CLAUDE_CODE_DISABLE_BACKGROUND_TASKS` and keeps `CLAUDE_CODE_DISABLE_CRON=1`, read once from `/proc/<pid>/environ` (the runtime never sets the first,
  so an operator who wants background tasks off sets it itself).
  Told to start a background `Bash` job (`run_in_background`) and a background `Task` subagent, each sleeping 90 s behind a marker of the run's own, and to end its turn at once, it does:
  the two calls are read from the transcript's tool calls rather than from its prose, the claim goes idle with the job's file still unwritten, and the daemon then has the claim working on no delivery of its own
  — the turn Claude Code starts when a background result lands, which the bridge reports as `agent_start`…`agent_end`.
  Each result is read in the turn it starts:
  the reply naming it is written past the offset the first turn ended at, so neither line can be that turn's own prose, and the bash job's file carries its marker.
  The implementer's phase is complete by here, so these turns are its own and no `Stop` hook reminder rides on them.

- `kill-resumes-the-same-claude-session`:
  its pane killed, the claim relaunches one generation on, registers the same session id and transcript path, runs `claude --resume <that id>`, and the transcript's bytes from before the kill are unchanged.
  The resumed session, asked to quote the marker its earlier instruction carried, quotes it, so the earlier turns are in its context and not only on disk.

- `claude-implementer-second-step`: the run sends the issue back from testing once, for a second implementer step, which `step-models-c-real` judges.
  The check first waits for the Oh My Pi tester the daemon started at the implementer's handoff to register, and reads the one file the pull request changes.
  Told through Dispatch to fail the change, the tester records its test handoff with the verdict `fail`, naming one correction the spec permits (a line of the run's own appended to the end of that file), and calls `handoff_complete` with that verdict and no `return_to`, changing no file itself.
  The issue returns to implementing at review round 0, since a tester's fail is no review round, the daemon records the tester's verdict `fail`, and Dispatch holds the tester's record ([`assert_handoff_record`](./lib/workflow.md#libworkflowsh)).
  The new step starts with the Claude Code implementer live, so the daemon reads its calls at that start:
  the check waits up to 120 s for the daemon log's `workflow: a step used a read of its agent's calls` line with `side` `start`, `kind` `step` and the implementer's claim token, and a run whose start read never comes fails here by name rather than at the reading.
  Once the step's task has reached the implementer's session and the turn that answers it has ended, with the claim idle and holding no task, the implementer is told to make that correction, commit it on the issue branch, push it to the same pull request, write its handoff with `dispatch handoff-write` and call `handoff_complete` again.
  It then ends its turn with a closing reply of about 800 words: the comparator refuses a step with a response ending within 2 s of either read, past the one that holds the completion call, and in an issue pod a one-line closing reply ended 1.310 s after the end read and one of about 200 words 1.989 s after it.
  The issue returns to testing at review round 0 on the completion's new Dispatch record and a new commit, which the implement App authored and committed, which is the tip of `legion/<issue>` on `sjawhar/legion-smoke`, and whose copy of the file ends with the correction's line.

- `every-launch-endpoint-checked`: every pane the daemon launched, Oh My Pi or Claude Code, was checked by the watcher before it registered.
  The watcher reads an agent's environment once, NUL-delimited;
  an environment it cannot read is not checked, never clean, and is recorded with why in the evidence's `pane-endpoints-unchecked.txt`, which this check's failure names.

- `step-models-c-real`: before the teardown the run reads its own Claude Code step's record, as an operator reads one with [`step-models-check.sh`](./step-models-check.md#step-models-checksh).
  The step it judges is the implementer's second, from `claude-implementer-second-step`: the comparator takes a step only on one read of its agent's calls at its start and one at its end, the daemon reads at a step's start only an agent whose launch is live then (`keepStartTotals`, `packages/daemon/internal/workflow/step_models.go`), and the implementer's first step started before its claim launched.
  It writes the agents file `step-models/agents.json` in the evidence directory from `legion claims list`: each claim with a session file, by claim token, with its transcript copied beside the file and named by that copy, its harness `claude` for the implementer and `omp` for every other role, and its `setModel` read from the run's own settings, never from a record.
  The Claude Code claim's is `anthropic/` and the `model` of its claim directory's `settings.json`, and an Oh My Pi claim's is the `modelRoles` default of the run's Oh My Pi profile's `config.yml`; a copy of each settings file is kept beside the agents file.
  It then runs `step-models-check.sh --issue <issue> --daemon-log <evidence>/logs/daemon.log --agents <that file>` against the run's own Dispatch, as the daemon's Go live proofs run it: a `dispatch` first on its `PATH` runs this checkout's CLI under `bun`, `DISPATCH_URL` is the scratch Dispatch and `DISPATCH_TOKEN_FILE` the run's agent token, and nothing else of the caller's environment reaches it but `PATH` and the run's mark, so no Dispatch, token or session of an operator's shell is read.
  The first output must hold the comparator's line `PASS: c-real: harness claude: …`, and the same reading with `--lower-one`, its negative control, its line `FAIL: c-real: harness claude: …`: that reading's `c-real: FAIL`, its last line but one, is the verdict over every harness, which an Oh My Pi step's fault alone would make.
  Both outputs are in the run's notes and in the evidence's `step-models-check.txt` and `step-models-check-lower-one.txt`.
  The first reading's own `c-real` verdict covers every harness of the agents file: it is noted whatever it is and fails nothing, since this run exists for `c-real`'s Claude Code half.

Inputs.
The App inputs ([`lib/github-apps.sh`](./lib/github-apps.md#libgithub-appssh)) name the role Apps and pick the route to GitHub:
`LEGION_E2E_REVIEW_APP_KEY_COMMAND`, shell text that prints the review App's PEM private key on stdout, takes the key route where it is given, set even to an empty value, which that route refuses by name, and the proxy route where it is unset (below).
`LEGION_E2E_IMPLEMENT_APP_ID` is optional on either route, and `LEGION_E2E_IMPLEMENT_APP_SECRET` and `LEGION_E2E_REVIEW_APP_ID` are optional on the key route; a run here sets none of them and takes this deployment's own.
The proxy route reads neither of those two, so it refuses a run that sets either, or the retired `LEGION_E2E_REVIEW_APP_SECRET`, by name and without printing the value.
`LEGION_E2E_MODEL_ROUTE` (required) picks the Oh My Pi agents' route, every pane on the run's Oh My Pi profile — the architect's, the planner's and, once the implementer's completion moves the issue to testing, the tester's:

- `gateway`: the Hawk model gateway, with `LEGION_E2E_MODEL_GATEWAY_URL` (required in this mode) and `hawk-token` on `PATH` ([`lib/install-model-gateway.sh`](./lib/install-model-gateway.md#libinstall-model-gatewaysh)).

- `key-file`: `LEGION_E2E_ANTHROPIC_KEY_FILE` (required in this mode unless `LEGION_E2E_CLAUDE_KEY_FILE` names the file), a 0600 file holding a plaintext key for the model endpoint, for a devbox with no Hawk gateway at all ([`lib/install-key-file-model-route.sh`](./lib/install-key-file-model-route.md#libinstall-key-file-model-routesh)).
  `hawk-token` is not required here.

`prerequisites` refuses any other value, naming it, before it writes anything.

`LEGION_E2E_CLAUDE_KEY_FILE` names a file holding the key the Claude Code implementer reaches its model with.
It is required under `gateway`; under `key-file`, left unset, it falls back to `LEGION_E2E_ANTHROPIC_KEY_FILE`, so one key file serves both halves of the run, and naming both puts the Claude Code pane on `LEGION_E2E_CLAUDE_KEY_FILE` and the Oh My Pi agents on `LEGION_E2E_ANTHROPIC_KEY_FILE`, with both paths in the run's notes.
`LEGION_E2E_MODEL_BASE_URL` (optional; an `http://` or `https://` URL with no credentials, refused by name otherwise) is the endpoint those keys are for, Anthropic's own when unset:
an Anthropic-compatible model gateway (a LiteLLM proxy, say) whose gateway key the key file holds, so the run needs no Anthropic key.
The Claude Code pane calls it under either route, as `ANTHROPIC_BASE_URL` in the run's `legion.yaml` (`runtime.tmux.pane_env`, a plain value every pane carries;
an Oh My Pi pane calls its own profile's `baseUrl`, which outranks it), and under `key-file` the Oh My Pi agents' profile names it as the `anthropic` provider's `baseUrl` (`--base-url`).
`prerequisites` refuses a run with neither key file, naming the variables, before it writes anything, and refuses a key the endpoint's `GET /v1/models` does not accept (the key goes by a 0600 header file, never an argv).
With `LEGION_E2E_MODEL_BASE_URL` named it holds that endpoint to more ([`lib/model-endpoint.sh`](./lib/model-endpoint.md#libmodel-endpointsh)):
`GET /v1/models` with no key must not answer 200, or the endpoint checks no key;
the alias its `GET /key/info` names for the key is noted (or that it names none); and the agents' key file, when it is another file, is held to the same.
The run copies the pane's key once into its work directory, 0600, and writes the implementer's claim directory (`<state>/claude/<claim token>`, which the daemon creates only when missing) before the claim exists:
a `settings.json` whose `apiKeyHelper` is a command that prints that copy, and whose `model` is `claude-sonnet-5`.
So no pane's environment carries `ANTHROPIC_API_KEY`, `ANTHROPIC_AUTH_TOKEN`, `ANTHROPIC_OAUTH_TOKEN`, `ANTHROPIC_FOUNDRY_API_KEY` or `CLAUDE_CODE_OAUTH_TOKEN`, which the watcher checks for every agent process, and the key is in no argv and no transcript.
`CLAUDE_E2E_EVIDENCE_DIR` names the evidence directory; by default it is a fresh one under `/tmp`.
`LEGION_E2E_PROOF_HUMAN_SECRET` (optional, no default) gives the run its proof human where the caller's `gh` is not it, as in a Legion issue pod (the proof human, below).

The rig is scratch Postgres, NATS, Envoy listener and native Dispatch from [`lib/rig.sh`](./lib/rig.md#librigsh), the workflow's vocabulary from [`lib/workflow.sh`](./lib/workflow.md#libworkflowsh), the transcript checks from [`lib/claude-transcript.sh`](./lib/claude-transcript.md#libclaude-transcriptsh) over the transcript's file on the devbox, `admission_cap: 1`, and the design gate off, so the architect's gate registration starts planning with no approval.
Postgres and NATS are docker containers where `docker` is on `PATH`.
Where it is not, as in a Legion issue pod, Postgres is a private cluster of the host's `legion-testpg` (with `psql`, which creates its `dispatch` database and reads the daemon's database there, where with `docker` the run reads it with `docker exec … psql`), its data directory in the run's work directory (`LEGION_TESTPG_DIR`) and its log the evidence's `logs/postgres.log`, on a loopback port the kernel picked for user `legion_e2ecc` with no password;
and NATS is `go run github.com/nats-io/nats-server/v2@<version>`, the version `go list -m` reads from `packages/envoy/go.mod`, waited for up to 300 s, since `go run` builds it first.
`prerequisites` refuses a host with neither `docker` nor `legion-testpg`, naming both.
Both DSNs the run writes (`legion.yaml`'s `postgres_dsn` and Dispatch's `DATABASE_URL`) name whichever server started, and the run's notes say which it was.
The daemon is started with the real `gh`, `jj`, `tmux` and `bun` first on its `PATH`, which every pane inherits ([`real_bin_path`](./lib/rig.md#librigsh):
the run's own `HOME` hides mise's global config from the box's shims, where a pane's `jj` shim hands the call back to itself, exit 127): each is the one `mise which` names, and where mise pins none, as in a Legion issue pod, the first on `PATH` that is the program itself, past the pod's wrapper scripts, so each must be pinned in mise or have its real binary on `PATH`.
Every Oh My Pi pane runs the build `.omp-pin` names (`omp_invocation: mise x <pin> -- omp`), which the run first installs with `mise install` when mise has none, unless `LEGION_OMP_PATH` is set, as a Legion issue pod sets it to its own Oh My Pi:
that binary outranks the invocation, so the run installs nothing, both plugin installs run that binary too ([`lib/install-plugin-profile.sh`](./lib/install-plugin-profile.md#libinstall-plugin-profilesh) `--omp-path`), and its notes name `LEGION_OMP_PATH` and the first line of its `--version`.
`LEGION_CLAUDE_PATH` is set to the `claude` on the operator's `PATH`, `LEGION_BUN_PATH` to that real `bun`, and `LEGION_CLAUDE_PLUGIN_DIR` to the run's own copy of the claude-envoy plugin, which it builds from this checkout into its work directory (`packages/claude-envoy/scripts/build.ts --out`), with `dist/envoy-channel.js` and `legion/` fresh.
That build refuses any Bun but the release the repository's `.bun-version` pins, so the `bun` first on the run's `PATH` must be that release:
`prerequisites` compares `bun --version` with the pin and refuses another by name.
On a devbox whose version manager defaults to another release, put the pinned release's own `bin` directory first on `PATH` for the run.
With no `claude` on `PATH` (and `npm` there instead), `prerequisites`, once the proof human and the smoke repository have passed it, installs the Claude Code `/opt/legion/claude-code` pins as an issue pod's own Claude launch does (`claudeCodeBlock`, `packages/daemon/internal/runtime/sandbox/plugins.go`):
it copies that directory's `package.json` and `package-lock.json` into `$work/claude-code`, runs `npm ci --ignore-scripts --omit=dev` there with a cache in the work directory, which it deletes once `npm ci` has succeeded, and its output in the evidence's `logs/claude-code-install.log`, refuses a binary whose `--version` does not name the release `package.json` pins, naming both, and runs the platform package's own `claude` (`linux-x64` on x86_64, `linux-arm64` on aarch64), which `LEGION_CLAUDE_PATH` then names.
Legion's role Apps reach GitHub by one of two routes (`read_role_apps`, `write_role_apps`).
On the key route, where `LEGION_E2E_REVIEW_APP_KEY_COMMAND` is given:
the daemon runs the implement App's `token_command`, `agent-secrets <implement App secret> … -- …` (`agent-secrets`, which `prerequisites` requires on `PATH`;
the secret name `LEGION_E2E_IMPLEMENT_APP_SECRET` gives), so that App's installation tokens come from the secrets broker's github-app secret, while the review App's key is resolved before the daemon starts:
`prerequisites` runs `LEGION_E2E_REVIEW_APP_KEY_COMMAND` once, here on the driver, in the operator's own environment, into `$work/app-key/review/key.pem` (0600, in a directory of mode 0700 that cleanup removes on every exit), and the daemon reads it through that App's `private_key_command`, a `cat` of that file, and mints and renews that App's tokens from the key itself.
The proxy route, where no key command is given, is a Legion issue pod's, whose secrets broker serves no review App:
both roles act as the implement App `legion-implementer`, and `legion.yaml`'s `github_apps` names that App's id for both roles with `one_app_for_both_roles: true`, the daemon's setting that takes one App for both roles.
Every GitHub call the run makes with a role's credential goes through the secrets broker's airlock proxy, so no process of the run holds a GitHub token or an App key, only placeholders that the proxy alone replaces.
Each role's `token_command` ([`write_github_apps --proxy`](./lib/github-apps.md#libgithub-appssh)) runs a nested `agent-secrets GITHUB_WRITE` run, or `GITHUB_READ` for a read-only request, narrowed with `--target sjawhar/legion-smoke`, and prints a release for `sjawhar` whose token is that run's placeholder, or no installation for any other account.
The driver's proof of the App runs inside an `agent-secrets GITHUB_WRITE --target sjawhar/legion-smoke` run of its own, and the daemon starts inside one such run of six hours (`start_daemon`), whose proxy address, `NO_PROXY` and trust variables the daemon and every process it starts inherit, its panes' `gh` among them.
Right before `legion start`, inside that run, the run's certificate bundle is copied to `airlock-bundle.pem` in the work directory, and `legion.yaml`'s `runtime.tmux.pane_env` names that copy as `GIT_SSL_CAINFO`, in the one block that also holds `ANTHROPIC_BASE_URL` where a model base URL is named, so each pane's `git` trusts the proxy:
the daemon hands a pane no `GIT_SSL_CAINFO` of its own environment.
The listener and Dispatch run outside any proxy run.
On either route `prerequisites` proves each App from a token of its own ([`read_app_logins`](./lib/workflow.md#libworkflowsh)) before the run's first write, and the run's notes name in one line each role's App, by its login and id, and its broker profile, and the proof human's App and profile (`note_github_route`).
The proof human is the devbox's ordinary `gh` acting as `sjawhar-agent[bot]` ([`require_proof_human`](./lib/workflow.md#libworkflowsh)), so the run starts from the operator's own Oh My Pi session.
A Legion issue pod has no such session, and its `gh` acts as the pod's own role App, so there `LEGION_E2E_PROOF_HUMAN_SECRET` names a broker proxy profile of the proof human's App, in the form `agent-secrets <NAME> --target <owner>/<repo> -- <command>` takes:
`agent-secrets` puts a placeholder, never a token, in the variable `<NAME>` and points its command's `HTTPS_PROXY` and CA variables at the broker's proxy, which puts the App's token in place of the placeholder on the smoke repository's calls alone.
The run writes a `gh` of its own into a 0700 directory of its work directory, which runs the real `gh` (the first on `PATH` that is the program itself, past the pod's `/opt/legion/bin/gh`, a wrapper that refuses `GH_TOKEN`) under `agent-secrets <NAME> --target sjawhar/legion-smoke --ttl 2h`, with `GH_TOKEN` the placeholder and a 0700 `GH_CONFIG_DIR` of its own, and puts that directory first on the driver's `PATH`:
every `gh` call of the driver and its libraries, under `timeout` too, then acts as the proof human, which `require_proof_human` holds to `sjawhar-agent[bot]` as on a devbox.
The run's notes name the profile and the real `gh`.
The daemon, the listener and Dispatch are given the `PATH` from before, so none of them, and no pane, finds that `gh`: each keeps its own credentials.
A value that is not letters, digits and underscores, at most 64 and not beginning with a digit, is refused without being printed.
Run inside a Legion role's process (`LEGION_ROLE` set), as in an issue pod, the script first drops that role's own environment, which every process the run starts would otherwise inherit:
its Oh My Pi session and profile (`PI_*`, `OMP_*`, `OMPCODE`), among them the deployment's live session store, which holds every agent's conversation, and the role's own agent directory;
its GitHub routing (`GH_CONFIG_DIR`, `GH_TOKEN`, `GH_HOST`, and `GIT_CONFIG_COUNT` with its `GIT_CONFIG_KEY_<n>` and `GIT_CONFIG_VALUE_<n>`), whose credential helper hands out the role's own App tokens;
its production Envoy and Dispatch (`ENVOY_*`, `DISPATCH_*`);
and its Legion role (`LEGION_*`), all but the run's own `LEGION_E2E_*` inputs and `LEGION_OMP_PATH`.
Everything else stays, `HOME`, `PATH`, `TMPDIR` and the broker's own `AGENT_SECRETS_*` among it, and the run's notes name each variable it dropped, never a value.
With `LEGION_ROLE` unset, as in an operator's own session, it drops nothing.
The `EXIT` trap stops every process and container, `legion-testpg`'s cluster with `legion-testpg stop` and the `go run` of nats-server with its tree before the sweep of the run's processes, copies every Oh My Pi session and Claude Code transcript into the evidence directory's `transcripts/`, closes any pull request of the run's project, and deletes the issue's branch on the smoke repository.
