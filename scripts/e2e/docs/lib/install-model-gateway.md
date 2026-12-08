# lib/install-model-gateway.sh

Routes a named OMP profile's model turns to the Hawk model gateway (middleman) on the operator's own hawk login, the route a devbox's agent sessions use when it is configured for the gateway (`~/.omp/agent/models.yml`:
`X-Api-Key: !hawk-token`), so the tmux stage proofs' panes reach Anthropic with no provider key.

```sh
export LEGION_E2E_MODEL_GATEWAY_URL=<gateway>/anthropic
key_command=$(bash scripts/e2e/lib/install-model-gateway.sh --profile legion-e2e-$$ --home "$work/omp-home" --dest "$work/model-gateway" --cache-dir "$work/model-gateway-cache")
# → $work/model-gateway/hawk-token
```

`LEGION_E2E_MODEL_GATEWAY_URL` is required:
the gateway's Anthropic endpoint, the one `hawk-token`'s default `HAWK_API_URL` mints keys for, read through [`lib/model-gateway-url.sh`](./model-gateway-url.md#libmodel-gateway-urlsh).

Each item below names a flag, then what it means.

- `--profile <name>`

  the OMP profile to route.
  Refused when OMP would read it as its default profile (empty, all whitespace, or `default`), and when its `agent/models.yml` or `agent/config.yml` already exists.

- `--home <dir>`

  the `HOME` Oh My Pi runs under for the profile, whose files then go under `<dir>/.omp/profiles/<name>/agent`:
  the run's own home from [`make_omp_home`](./omp-home.md#libomp-homesh).
  Refused when it is the caller's own `HOME`, when `HOME` is unset or empty (it could not be compared), and when `<dir>/.omp` does not exist.

- `--dest <dir>`

  where the key command and its log are written; created `0700`.
  Refused when it exists and is not an empty directory, and when its path holds a character other than letters, digits, `/`, `.`, `_` or `-`, since it is written into YAML as one `!command` word.

- `--cache-dir <dir>`

  where the key command keeps the key it minted; created `0700`.
  Refused when it exists and is not an empty directory, so a key left there is never served.
  A private directory of the run, never its evidence: the key is a live gateway credential.

It writes `<dir>/hawk-token`, the key command:
`hawk-token` (resolved on `PATH`) run under the caller's `HOME`, `DBUS_SESSION_BUS_ADDRESS` and XDG base directories (a variable the caller has unset is unset for it), for that one command.
It appends one line per invocation, one per mint, one per call that got no key and why, and `hawk-token`'s own stderr to `<dir>/hawk-token.log`, and one line per call and its outcome to `<dir>/hawk-token.calls` ([`lib/model-gateway-unserved.sh`](./model-gateway-unserved.md#libmodel-gateway-unservedsh) reads it); stdout carries the key alone.
The profile's `agent/models.yml` points the `anthropic` provider at `LEGION_E2E_MODEL_GATEWAY_URL` with `apiKey` and `X-Api-Key` both `!exec <dir>/hawk-token` (Oh My Pi runs a `!command` through `/bin/sh -c`, and `exec` makes the key command the process it started, so the call's clock starts when Oh My Pi started it), and its `agent/config.yml` pins every model role, the roles Legion's task agents name included, to `anthropic/claude-opus-4-8`, sets `enabledModels: [anthropic/*]`, disables `amazon-bedrock`, `bedrock-mantle`, `google`, `ollama`, `llama.cpp` and `lm-studio`, and sets `startup.setupWizard: false`, so Oh My Pi opens no setup wizard in the fresh profile, whatever setup version its build counts to.
Stdout is the key command's path.

A pane cannot run `hawk-token` itself, which is why the command, and only it, gets the operator's environment.
Measured in a Go pane at `f1749048` whose profile named `!hawk-token` directly, by running `hawk-token` under that OMP process's exact environment: it fails on mise (`No version is
set for shim: uv`), because the pane's `XDG_CONFIG_HOME` is the daemon's own (LEGION-206 P1) and mise's global config is not there;
with the operator's XDG directories it fails on the login (`no
usable hawk login`), because the pane carries no `DBUS_SESSION_BUS_ADDRESS`, the only address the keyring client reads (`jeepney/bus.py`, `find_session_bus`); with both it mints.
A pane's `HOME` is the run's own ([`lib/omp-home.sh`](./omp-home.md#libomp-homesh)), where neither mise's global config nor the hawk login is, so the command gets the operator's `HOME` too.
Panes run as the operator's uid and can reach `/run/user/<uid>/bus` anyway, so the command gains nothing a pane lacks, and every pane's environment stays as it is.

Oh My Pi falls back from a failing provider without a word, so the profile leaves it nowhere to fall.
In that same pane, OMP logged `model-config: !command value resolution failed` and answered from `amazon-bedrock/us.anthropic.claude-opus-4-8` on the devbox's instance role, and an earlier retro's scout subagent ran on Bedrock's `openai.gpt-oss-120b`.
`enabledModels` holds each session's own model to `anthropic`: a pane whose key command fails refuses to start (`No model
available matching enabledModels (anthropic/*) with usable credentials`), and the claim fails its launch budget.
Subagents and retries choose from every enabled provider rather than that list (OMP's `resolveModelOverride` reads `getAvailable()`), so every provider a pane can use without the gateway is disabled:
in a pane's environment with `GEMINI_API_KEY` set, `omp models` lists `amazon-bedrock`, `bedrock-mantle`, `google` and `anthropic` when the file sets only the default role, and `anthropic` alone with the file as written;
the three local servers are ones OMP uses with no key.
Every role is the one model because the gateway answers `claude-haiku-4-5`, the model OMP gave that scout once Bedrock failed it, with `404 model not found`.

Its first mint is the preflight, before any pane exists.
It exits 1 naming the cause when `hawk-token`, `flock` or `timeout` is not on `PATH`, when `DBUS_SESSION_BUS_ADDRESS` is unset, when `lib/model-gateway-url.sh` refuses `LEGION_E2E_MODEL_GATEWAY_URL`, when the keyring is locked (`the operator's keyring is locked, so hawk-token cannot read the hawk login: unlock it (the
unlock-keyring skill) and rerun`), when the key command gets no key (quoting its own reason:
the outcome and `hawk-token`'s last stderr line), and when `hawk-token` prints anything but one JWT; an argument refusal exits 2.
The installer runs that one call with `--preflight`, which exempts it from the key command's deadline (below):
on a machine where `hawk-token` has never run, its first-run build takes about a minute in the foreground, and it happens here rather than inside a pane's ten-second `!command`.
The key is never printed.

The key command mints once and keeps the key in `<cache-dir>/hawk-token.key` (`0600`) until 300 seconds before its JWT `exp`, or for 300 seconds when the key has none.
Each `hawk-token` run reads the hawk login from the keyring over the session bus, and the devbox's keyring daemon died serving such a read at 09:33Z on 2026-09-24, relocking the keyring mid-run.
A run invoked the command 29 times, once per pane launch plus the preflight, and each was a mint before the cache.
Every call inside the window gets the kept key.
A key the gateway refuses before then is not re-minted: the proof's model turns fail, loudly, which is right for a proof.
(A call's parent is a helper the Oh My Pi process starts for each call, on 18.2.9 a child of the agent's own `omp`, so the record names the agent by the Legion pane's role and generation instead.)

One call mints at a time: a wave of agents that starts as the kept key expires calls the command at once, and concurrent mints on a loaded devbox run past `hawk-token`'s 9000 ms budget.
A call that finds no kept key takes an `flock` on `<cache-dir>/hawk-token.key.lock`, looks at the cache again, and mints only when the key is still missing;
every other call waits on the lock and serves the key the holder kept.
The mint runs with the lock's descriptor closed, since `hawk-token` can start a detached refresh that would otherwise hold the lock for minutes.

Oh My Pi kills a `!command` 10 s after it starts it, so every call but the preflight gives up at 9500 ms of a clock that starts with its own process (under load bash can take half a second to reach its first line), whether it is waiting on the lock or minting under `timeout`, and logs why.
A waiter that takes the lock with under 2000 ms left starts no mint:
the fastest mint measured on the devbox took 2006 ms, and each attempt is another keyring read.
A waiter's wait is bounded by one mint, since it started no earlier than the call it waits on, so a wave served by a mint that succeeds is served inside every caller's ten seconds.

Every agent's call appends one tab-separated line to `<dir>/hawk-token.calls`, and to the caller's `MODEL_GATEWAY_CALLS_FILE` when its environment names one:
the time, the caller's pid, the directory Oh My Pi ran it in, the agent, the outcome, and a detail.
The fields, and the values the agent and outcome take, are stated once, in the header of [`lib/model-gateway-unserved.sh`](./model-gateway-unserved.md#libmodel-gateway-unservedsh), the file that reads them.
The installer's preflight is no agent's and is left out;
a call that gets no key also says why on stderr, which is where the installer reads the preflight's reason.
The key command tells a spent budget from a refused login only by `hawk-token`'s own sentence (`in <spent> ms of a <budget> ms
budget`, spent at least the budget), since the wrapper exits 1 either way;
a `hawk-token` that words it otherwise has a spent budget recorded as `failed`, never as a starve.
A harness that gives each agent its own file can judge one run from that run's directory alone.

The script creates the profile's two files, `<dir>` and `<cache-dir>`, and removes none of them; the caller does, with its work directory and `<cache-dir>`.
