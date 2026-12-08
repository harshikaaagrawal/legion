#!/usr/bin/env bash
# INFRA-195's local-stack proof: Dispatch's live view shows an Oh My Pi session's current model and
# thinking level and switches them, on a real session. Oh My Pi runs in `--mode rpc`, as a Legion
# pane runs it, with this checkout's Envoy plugin in an isolated agent directory
# (PI_CODING_AGENT_DIR) under the run's own HOME; it registers with a real Envoy listener and a real
# nats-server, and a real Dispatch built from the checkout, with NATS on and its trusted identity
# header, serves the SPA this checkout builds. One held-open Chromium page, signed in by that header,
# reads and drives the header. Every value the page shows is compared with oracles that do not read
# the page: the session's own RPC answers (get_state, get_available_models, the command output of
# an `/effort` prompt), its session file, and Dispatch's stored messages. The listener names
# Dispatch's principal and Dispatch presents its identity there (lib/dispatch-identity.sh), as a
# deployment gives it one, so the send route takes the source dispatch from Dispatch alone: the
# check forged-switch-changes-nothing sends its forged frame with the listener token, requires the
# 403 naming source, and puts the same frame on the session's agent subject with a bare bus client.
#
# The run starts no session on a pi-envoy released before the settings frame: the listener
# refuses every Oh My Pi session on a pi-envoy below 14.1.0 (consumerPluginMinimumVersion,
# packages/envoy/cmd/listener/session_delivery.go), and every release it admits sends the settings
# frame, so no session can reach the state such a check would prove. The page's notice for a
# session that sends no settings frame stays proven by
# packages/dispatch/web/src/features/agent-view/conversation.test.ts ("a replay with no settings
# frame asks for a restart on a newer pi-envoy") and SessionSettings.test.tsx ("a session that
# cannot switch here shows what it reports, no picker, and why").
#
# This script is setup and cleanup only. The checks are lib/dispatch-session-settings.ts's: each
# prints `== <name>`, what it observed and `ok <name>`, and the first that fails ends the run
# non-zero naming it. Run it from a checkout on a Linux host with go, bun, jq, curl, psql, python3
# and perl (the driver starts each Oh My Pi through it), no docker, tmux or root needed, as
#
#   LEGION_TEST_PG_DSN=postgres://<user>@127.0.0.1:<port>/<database>?sslmode=disable \
#     ANTHROPIC_API_KEY=… OPENAI_API_KEY=… bash scripts/e2e/dispatch-session-settings.sh
#
# or through a model gateway, with the gateway's key in the provider's key variable, as
#
#   LEGION_TEST_PG_DSN=… ANTHROPIC_API_KEY=<gateway key> SESSION_SETTINGS_ANTHROPIC_BASE_URL=<gateway> \
#     SESSION_SETTINGS_MODELS="anthropic/<id> anthropic/<id>" bash scripts/e2e/dispatch-session-settings.sh
#
# Inputs, each refused when missing, naming it:
#   LEGION_TEST_PG_DSN          a loopback PostgreSQL with pgvector, as child-adoption.sh takes it;
#                               the run creates a database of its own in it and drops it on any exit
#   LEGION_E2E_NATS_BIN         a nats-server; default the pinned v2.15.1, installed once with
#                               `go install` into /legion/scratch/bin on an issue pod's volume, else
#                               into the run's own directory
#   LEGION_TEST_OMP             the Oh My Pi binary; default the `omp` on PATH, else the worker
#                               image's /opt/omp/bin/omp
#   SESSION_SETTINGS_MODELS     two `provider/id` values the caller's keys serve (default
#                               "anthropic/claude-haiku-5-5 openai/gpt-5-nano"); the first is the
#                               profile's default model and the fallback target
#   SESSION_SETTINGS_CHROMIUM   the Chromium Playwright launches (default /usr/bin/chromium)
#   ANTHROPIC_API_KEY, OPENAI_API_KEY   the caller's own provider keys, required for a model of that
#                               provider; taken out of the environment before the run starts
#                               anything and given back to the driver alone, which passes them to
#                               Oh My Pi and to nothing else; never printed
#   SESSION_SETTINGS_ANTHROPIC_BASE_URL, SESSION_SETTINGS_OPENAI_BASE_URL   optional: each one set
#                               is the baseUrl the run's models.yml gives its provider (anthropic,
#                               openai), such as a model gateway's; an http:// or https:// URL of
#                               letters, digits and :/._~- alone (model_base_url_refusal,
#                               lib/model-endpoint.sh). Taken out of the environment with the keys
#                               and never printed: the note says only whether each is set, and the
#                               evidence's copy of models.yml names the input in place of its URL
#   SESSION_SETTINGS_EVIDENCE_DIR   default a fresh directory under TMPDIR; kept and printed: the
#                               transcript, every service's log, each Oh My Pi's stderr and log, the
#                               session files, and one screenshot per check
#
# Everything the run starts is its own and goes on any exit, by the exact pid it was started as: the
# nats-server, the listener, Dispatch, the process holding the broken provider's port closed, and
# every Oh My Pi the driver started (it records each pid in $work/omp.pids). Its database is dropped
# and its work directory, under TMPDIR, removed. No DISPATCH_*, ENVOY_*, NATS_*, OMP*, PI_*,
# PGHOSTADDR, PGSERVICE or PGSERVICEFILE variable of the caller's shell reaches any process of
# the run: the rig talks only to its own loopback stack.
set -euo pipefail
# PGHOSTADDR, PGSERVICE and PGSERVICEFILE go with the rest: require_loopback_dsn in
# scripts/e2e/lib/loopback-dsn.sh says why a caller of the loopback guard clears the three.
for variable in $(compgen -e); do
  case $variable in
    DISPATCH_* | ENVOY_* | NATS_* | OMP* | PI_* | PGHOSTADDR | PGSERVICE | PGSERVICEFILE) unset "$variable" ;;
  esac
done

# The provider keys leave the environment before anything starts, so no process of the run inherits
# them; the driver alone gets them back, and hands them to each Oh My Pi it starts and to nothing
# else.
anthropic_key=${ANTHROPIC_API_KEY:-}
openai_key=${OPENAI_API_KEY:-}
unset ANTHROPIC_API_KEY OPENAI_API_KEY
# The base URLs leave it too: Oh My Pi reads each from the run's models.yml alone, and no line of
# the run prints one. (anthropic_base_url is lib/model-endpoint.sh's, Anthropic's own endpoint.)
anthropic_url=${SESSION_SETTINGS_ANTHROPIC_BASE_URL:-}
openai_url=${SESSION_SETTINGS_OPENAI_BASE_URL:-}
unset SESSION_SETTINGS_ANTHROPIC_BASE_URL SESSION_SETTINGS_OPENAI_BASE_URL

# The nats-server the run installs when the caller names none: v2.15.1, the version
# packages/envoy/go.mod pins and the VM hub runs, as child-adoption.sh installs it. The Envoy
# listener refuses a nats-server below v2.11.12, v2.12.4 or v2.14.0 (packages/envoy/natsversion).
nats_version=v2.15.1

root=$(cd "$(dirname "$0")/../.." && pwd)
started=$SECONDS
evidence=${SESSION_SETTINGS_EVIDENCE_DIR:-$(mktemp -d "${TMPDIR:-/tmp}/legion-e2e-session-settings-evidence.XXXXXXXX")}
mkdir -p "$evidence/logs" "$evidence/checks"
# shellcheck source-path=SCRIPTDIR source=lib/transcript.sh
. "$root/scripts/e2e/lib/transcript.sh"
transcript_to "$evidence/transcript.log"

work=$(mktemp -d "${TMPDIR:-/tmp}/legion-e2e-session-settings.$$.XXXXXXXX")
# Every program the run execs from here on carries its mark (run_marks, lib/process-tree.sh): the
# driver hands it to each Oh My Pi it starts, and the listener's and Dispatch's `env -i` starts name
# it. A fork of this shell that execs nothing carries none and is stopped by its pid (run_marks'
# comment there). The transcript's tee, started above, carries none.
export LEGION_E2E_RUN=$work
driver=$root/scripts/e2e/lib/dispatch-session-settings.ts
check=setup
timeout_hook=
nats_pid=
listener_pid=
dispatch_pid=
holder_pid=
# The run has its database's name from `setup`, before it creates it, so the drop below reads
# database_created, which the `create database` sets, and never names a database that is not there.
database=
database_created=

note() { echo "   $*"; }
fail() { echo "FAIL $check: $*" >&2; exit 1; }
# shellcheck source-path=SCRIPTDIR source=lib/rig.sh
. "$root/scripts/e2e/lib/rig.sh"
# shellcheck source-path=SCRIPTDIR source=lib/run-verdict.sh
. "$root/scripts/e2e/lib/run-verdict.sh"
# shellcheck source-path=SCRIPTDIR source=lib/dispatch-identity.sh
. "$root/scripts/e2e/lib/dispatch-identity.sh"
# shellcheck source-path=SCRIPTDIR source=lib/omp-home.sh
. "$root/scripts/e2e/lib/omp-home.sh"
# shellcheck source-path=SCRIPTDIR source=lib/model-endpoint.sh
. "$root/scripts/e2e/lib/model-endpoint.sh"

# stop_omp PID ends one Oh My Pi the driver started, and only while it still carries the run's mark
# (names_dir and run_marks, lib/process-tree.sh), so a pid the kernel gave to another process since
# is never signalled: a shell that works under this run's work directory names it on its command
# line and carries no mark. It is continued first: a check stops one with SIGSTOP, and a stopped
# process keeps a TERM pending.
stop_omp() {
  names_dir "$work" "${run_marks[@]}" "$1" || return 0
  signalable "$1" || return 0
  kill -CONT "$1" 2>/dev/null || true
  stop_pid "$1"
}

# cleanup stops what the run started, drops its database, and prints its last line through
# lib/run-verdict.sh: PASS only for a run that reached run_end, the script's last statement.
# stop_pid stops each process with SIGSTOP before it ends it (lib/process-tree.sh), and a check
# stops the main Oh My Pi so too. gVisor hangs up an orphaned process group that holds a stopped
# member when another member exits (lib/own-group.ts), and the group of every command an issue
# pod's bash tool runs is orphaned. So each process the run stops leads a process group of its
# own, whose stops reach nothing of the caller's: this script starts each service through
# start_process (lib/rig.sh), and the driver each Oh My Pi through ownGroup (lib/own-group.ts).
# The cleanup ignores SIGHUP first, so a second signal, a hangup, does not cut it short.
cleanup() {
  local status=$? pid start
  trap '' HUP
  set +e
  # Each line is a pid and its start, which the driver read as it started it (session-settings-omp.ts).
  if [ -f "$work/omp.pids" ]; then
    while read -r pid start; do
      [ -z "$start" ] || started_at[$pid]=$start
      stop_omp "$pid"
    done <"$work/omp.pids"
  fi
  stop_pid "$dispatch_pid"
  stop_pid "$listener_pid"
  stop_pid "$dispatch_identity_issuer_pid"
  stop_pid "$holder_pid"
  stop_pid "$nats_pid"
  if [ -n "$database_created" ]; then
    psql_env LEGION_TEST_PG_DSN -X -q -v ON_ERROR_STOP=1 -c "drop database if exists \"$database\" with (force)" >/dev/null ||
      echo "could not drop database $database; drop it by hand" >&2
  fi
  rm -rf "$work"
  run_verdict "$status" \
    "dispatch session settings e2e: PASS in $((SECONDS - started))s (evidence: $evidence)" \
    "dispatch session settings e2e: FAIL at $check after $((SECONDS - started))s (evidence: $evidence)"
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

# ---- inputs ------------------------------------------------------------------------------------------
echo "== setup"
[ -n "${LEGION_TEST_PG_DSN:+set}" ] ||
  fail "LEGION_TEST_PG_DSN is required: a loopback PostgreSQL with pgvector (postgres://<user>@127.0.0.1:<port>/<database>?sslmode=disable) the run creates its own database in. This script starts no database; docs/solutions/testing/the-real-dispatch-stack-runs-inside-a-legion-pod-with-no-postgres-no-docker-and-no-root-INFRA-42.md starts one without root."
for tool in go bun jq curl psql tar python3 perl; do
  command -v "$tool" >/dev/null || fail "$tool is required and is not on PATH"
done
# The database's name is only this shell's pid and random bytes, so the run has it here, and the
# one read of the DSN runs in this step, before the builds, the services and the `create
# database` further down: the rewrite refuses every DSN the loopback guard refuses, and a DSN
# whose values the connection string cannot carry as well. Its answer is the connection string
# the run keeps, and its refusal is the line this script fails with.
database=legion_e2e_session_settings_$$_$(od -An -N3 -tx1 /dev/urandom | tr -d ' \n')
database_url=''
run_database_url_env database_url LEGION_TEST_PG_DSN "$database" "the run creates and drops a database there" || fail "$database_url"
omp=${LEGION_TEST_OMP:-$(command -v omp || true)}
if [ -z "$omp" ] && [ -x /opt/omp/bin/omp ]; then omp=/opt/omp/bin/omp; fi
[ -n "$omp" ] || fail "LEGION_TEST_OMP is required: no omp is on PATH and the worker image's /opt/omp/bin/omp is absent"
[ -x "$omp" ] || fail "LEGION_TEST_OMP names $omp, which is not an executable file"
read -r -a models <<<"${SESSION_SETTINGS_MODELS:-anthropic/claude-haiku-5-5 openai/gpt-5-nano}"
[ "${#models[@]}" -eq 2 ] && [ "${models[0]}" != "${models[1]}" ] ||
  fail "SESSION_SETTINGS_MODELS must name two different provider/id models, not '${SESSION_SETTINGS_MODELS:-}'"
for model in "${models[@]}"; do
  [[ $model =~ ^[A-Za-z0-9._-]+/[^[:space:]]+$ ]] || fail "SESSION_SETTINGS_MODELS holds '$model', which is not provider/id"
  case ${model%%/*} in
    anthropic) [ -n "$anthropic_key" ] || fail "ANTHROPIC_API_KEY is required for $model (SESSION_SETTINGS_MODELS)" ;;
    openai) [ -n "$openai_key" ] || fail "OPENAI_API_KEY is required for $model (SESSION_SETTINGS_MODELS)" ;;
  esac
done
# Each base URL is refused naming its input and never quoting it (model_base_url_refusal), so what
# models.yml gives the provider is one plain YAML scalar.
refusal=${anthropic_url:+$(model_base_url_refusal "$anthropic_url")}
[ -z "$refusal" ] || fail "SESSION_SETTINGS_ANTHROPIC_BASE_URL $refusal"
refusal=${openai_url:+$(model_base_url_refusal "$openai_url")}
[ -z "$refusal" ] || fail "SESSION_SETTINGS_OPENAI_BASE_URL $refusal"
chromium=${SESSION_SETTINGS_CHROMIUM:-/usr/bin/chromium}
[ -x "$chromium" ] || fail "SESSION_SETTINGS_CHROMIUM names $chromium, which is not an executable file; name the Chromium Playwright launches"
nats_bin=${LEGION_E2E_NATS_BIN:-}
if [ -z "$nats_bin" ]; then
  nats_gobin=$work/bin
  if [ -d /legion/scratch ]; then nats_gobin=/legion/scratch/bin; fi
  nats_bin=$nats_gobin/nats-server
  if ! { [ -x "$nats_bin" ] && "$nats_bin" --version | grep -qF "$nats_version"; }; then
    note "LEGION_E2E_NATS_BIN names none; installing nats-server $nats_version into $nats_gobin"
    # The toolchain's own go, under its own GOROOT. mise's go shim replaces a caller's GOBIN when
    # go.set_gobin is true, and, on mise before 2026.9.0, in any shell `mise activate` set up.
    # Separately, an activated shell exports mise's Go's GOROOT, whose compiler a newer toolchain's
    # go refuses.
    nats_goroot=$(go env GOROOT) &&
      GOBIN=$nats_gobin GOROOT=$nats_goroot "$nats_goroot/bin/go" install "github.com/nats-io/nats-server/v2@$nats_version" ||
      fail "could not install nats-server $nats_version; name a binary in LEGION_E2E_NATS_BIN instead"
  fi
fi
[ -x "$nats_bin" ] || fail "LEGION_E2E_NATS_BIN names $nats_bin, which is not an executable file"
note "Oh My Pi $omp ($("$omp" --version 2>/dev/null | head -1)); nats-server $("$nats_bin" --version); Chromium $chromium"
note "models ${models[0]} (the profile's default) and ${models[1]}; LEGION_TEST_PG_DSN set (not printed)"
note "keys: ANTHROPIC_API_KEY ${#anthropic_key} chars, OPENAI_API_KEY ${#openai_key} chars (passed to Oh My Pi only)"
anthropic_url_note='unset' openai_url_note='unset'
[ -z "$anthropic_url" ] || anthropic_url_note='set'
[ -z "$openai_url" ] || openai_url_note='set'
note "base URLs: SESSION_SETTINGS_ANTHROPIC_BASE_URL $anthropic_url_note, SESSION_SETTINGS_OPENAI_BASE_URL $openai_url_note (a set one is its provider's baseUrl in models.yml; neither is printed)"

# ---- builds ------------------------------------------------------------------------------------------
(cd "$root" && bun install --frozen-lockfile >"$evidence/logs/bun-install.log" 2>&1) || fail "bun install failed; see $evidence/logs/bun-install.log"
(cd "$root/packages/contracts" && bun run build >"$evidence/logs/build-contracts.log" 2>&1) || fail "@legion/contracts did not build; see $evidence/logs/build-contracts.log"
(cd "$root/packages/envoy" && go build -o "$work/envoy-listener" ./cmd/listener && go build -o "$work/dispatch" ./cmd/dispatch) >"$evidence/logs/build-go.log" 2>&1 ||
  fail "the listener or Dispatch did not build; see $evidence/logs/build-go.log"
(cd "$root/packages/dispatch" && bun run build:web >"$evidence/logs/build-web.log" 2>&1) || fail "the SPA did not build; see $evidence/logs/build-web.log"
# This checkout's pi-envoy, packed as the release packs it (lib/pack-plugin.sh builds its dist) and
# unpacked as the worker image unpacks it, so `--extension` loads what a Legion pane loads.
tarball=$(bash "$root/scripts/e2e/lib/pack-plugin.sh" pi-envoy "$work/pack" 2>"$evidence/logs/pack-pi-envoy.log") ||
  fail "pi-envoy did not pack; see $evidence/logs/pack-pi-envoy.log"
mkdir -p "$work/pi-envoy"
tar xzf "$tarball" -C "$work/pi-envoy" --strip-components=1
note "pi-envoy $(jq -r .version "$work/pi-envoy/package.json") from this checkout"

# ---- services ----------------------------------------------------------------------------------------
# start_process (lib/rig.sh) appends to the service's log, so the nats-server's is emptied first: an
# evidence directory an earlier run used would show that run's ready line and port.
mkdir -p "$work/nats-store"
: >"$evidence/logs/nats.log"
start_process nats "$nats_bin" -js -a 127.0.0.1 -p -1 -sd "$work/nats-store"
until_true 60 "the nats-server to be ready" grep -q 'Server is ready' "$evidence/logs/nats.log"
nats_url="nats://127.0.0.1:$(awk -F: '/Listening for client connections on/ {print $NF; exit}' "$evidence/logs/nats.log")"

psql_env LEGION_TEST_PG_DSN -X -q -v ON_ERROR_STOP=1 -c "create database \"$database\"" >/dev/null || fail "could not create database $database in LEGION_TEST_PG_DSN"
database_created=1

(umask 077 &&
  od -An -N24 -tx1 /dev/urandom | tr -d ' \n' >"$work/envoy-token" &&
  od -An -N24 -tx1 /dev/urandom | tr -d ' \n' >"$work/dispatch-token" &&
  printf 'Authorization: Bearer %s\n' "$(cat "$work/envoy-token")" >"$work/envoy-auth-header")
listener() { curl -fsS -H "@$work/envoy-auth-header" "$@"; }
# Neither service inherits this shell: a HOME or XDG directory
# holding legion/envoy.json would hand Dispatch a production configuration. Dispatch has an identity
# of its own at the listener (lib/dispatch-identity.sh), as a deployment gives it. Each serves on a
# port the kernel chose, held from that choice until it serves on it (lib/rig.sh's start_held), so
# no other process can take the port in between; `env -i` clears the descriptor's variable the
# helper sets, so each names its own: the helper hands the socket over as descriptor 3. start_held
# assigns each port once it is held.
envoy_port="" dispatch_port=""
dispatch_identity_start
start_held listener envoy_port ENVOY_LISTEN_FD -- \
  env -i PATH="$PATH" HOME=/nonexistent LEGION_E2E_RUN="$work" ENVOY_LISTEN_FD=3 ENVOY_API_TOKEN="$(cat "$work/envoy-token")" PORT='{port}' \
  ENVOY_LISTEN_HOST=127.0.0.1 ENVOY_MACHINE_ID="legion-e2e-session-settings-$$" NATS_URLS="$nats_url" \
  "${dispatch_identity_listener_env[@]}" "$work/envoy-listener"
until_true 60 "the Envoy listener" listener "http://127.0.0.1:$envoy_port/v1/sessions"
# Its DATABASE_URL is the connection string run_database_url_env rebuilt, which carries the DSN's
# password, so xtrace is off while the start line is expanded and put back as it was after it: a
# run under `bash -x` traces no part of it. The port is `{port}`, which held-port.py puts in, so
# no expansion here needs one either.
case $- in *x*) dispatch_start_traced=1 ;; *) dispatch_start_traced=0 ;; esac
set +x
start_held dispatch dispatch_port DISPATCH_LISTEN_FD -- \
  env -i PATH="$PATH" HOME=/nonexistent LEGION_E2E_RUN="$work" XDG_CONFIG_HOME=/nonexistent XDG_DATA_HOME=/nonexistent \
  DATABASE_URL="$database_url" DISPATCH_AGENT_TOKEN="$(cat "$work/dispatch-token")" DISPATCH_LISTEN_FD=3 \
  DISPATCH_IDENTITY=header:X-Dispatch-User DISPATCH_IDENTITY_HEADER_TRUSTED=1 DISPATCH_LISTEN_HOST=127.0.0.1 DISPATCH_PORT='{port}' \
  DISPATCH_SERVER_URL='http://127.0.0.1:{port}' DISPATCH_SIGNING_KEY="$(od -An -N32 -tx1 /dev/urandom | tr -d ' \n')" \
  DISPATCH_WEB_DIST="$root/packages/dispatch/web/dist" ENVOY_URL="http://127.0.0.1:$envoy_port" \
  ENVOY_TOKEN="$(cat "$work/envoy-token")" NATS_URLS="$nats_url" "${dispatch_identity_dispatch_env[@]}" \
  "$work/dispatch"
((dispatch_start_traced == 0)) || set -x
until_true 120 "Dispatch to serve, with NATS" sh -c "curl -fsS http://127.0.0.1:$dispatch_port/healthz | jq -e '.ok and .nats'"

# The broken provider's port: bound and never listened on, by a process of the run's own, so every
# connection to it is refused for the whole run and nothing else can take it. start_process sends
# the process's output to its log, so it writes the port into the file it is given and closes that
# file before it sleeps.
start_process holder python3 -c 'import socket, sys, time
s = socket.socket()
s.bind(("127.0.0.1", 0))
with open(sys.argv[1], "w") as port:
    print(s.getsockname()[1], file=port)
time.sleep(1e9)' "$work/broken-port"
until_true 30 "the broken provider's port to be held" test -s "$work/broken-port"
broken_port=$(cat "$work/broken-port")

# ---- the Oh My Pi profile ----------------------------------------------------------------------------
# HOME is the run's own, with .omp/natives linked to the caller's native-module cache
# (omp_natives_dir, lib/omp-home.sh), so nothing is downloaded and nothing of the caller's ~/.omp is
# written. The agent directory holds the profile every session of the run shares.
natives=$(omp_natives_dir)
mkdir -p "$natives" "$work/home/.omp" "$work/agent" "$work/session" "$work/tmp"
ln -sfT "$natives" "$work/home/.omp/natives"
# rig-broken answers nothing: its one model is the fallback check's, and retry.fallbackChains (the
# key the fork's session/retry-fallback-chains.ts reads) sends a failed request on it to the first
# model. Every role is the first model, so no side request (a title, a summary) reaches another.
# models_yml ANTHROPIC OPENAI prints the profile's models.yml: rig-broken, and for each of ANTHROPIC
# and OPENAI that is not empty, that provider's baseUrl, which overrides the provider's own
# endpoint for its catalog models. The run writes it once with the base URLs and once, for the
# evidence, with the inputs' names in their place, so no URL reaches the evidence.
models_yml() {
  cat <<EOF
providers:
  rig-broken:
    baseUrl: http://127.0.0.1:$broken_port/v1
    api: openai-completions
    apiKey: rig-broken-literal-key
    models:
      - id: broken-model
        name: Rig broken model
EOF
  [ -z "$1" ] || printf '  anthropic:\n    baseUrl: %s\n' "$1"
  [ -z "$2" ] || printf '  openai:\n    baseUrl: %s\n' "$2"
}
models_yml "$anthropic_url" "$openai_url" >"$work/agent/models.yml"
{
  echo "defaultThinkingLevel: low"
  echo "modelRoles:"
  for role in default smol slow vision plan commit tiny task advisor review oracle deep; do
    echo "  $role: ${models[0]}"
  done
  echo "retry:"
  echo "  fallbackChains:"
  echo "    rig-broken/broken-model:"
  echo "      - ${models[0]}"
} >"$work/agent/config.yml"
models_yml "${anthropic_url:+SESSION_SETTINGS_ANTHROPIC_BASE_URL}" "${openai_url:+SESSION_SETTINGS_OPENAI_BASE_URL}" \
  >"$evidence/logs/models.yml"
cp "$work/agent/config.yml" "$evidence/logs/"

jq -n --arg work "$work" --arg evidence "$evidence" --arg omp "$omp" --arg chromium "$chromium" \
  --arg dispatch "http://127.0.0.1:$dispatch_port" --arg envoy "http://127.0.0.1:$envoy_port" --arg nats "$nats_url" \
  --arg a "${models[0]}" --arg b "${models[1]}" --arg plugin "$work/pi-envoy" '{
    work: $work, evidence: $evidence, omp: $omp, chromium: $chromium, dispatchUrl: $dispatch,
    envoyUrl: $envoy, natsUrl: $nats, models: [$a, $b], plugin: $plugin,
    home: ($work + "/home"), agentDir: ($work + "/agent"), sessionCwd: ($work + "/session"),
    tmp: ($work + "/tmp"), envoyTokenFile: ($work + "/envoy-token"),
    dispatchTokenFile: ($work + "/dispatch-token"), pidFile: ($work + "/omp.pids"),
    defaultLevel: "low", unkeyedModel: "google/gemini-2.5-flash"
  }' >"$work/rig.json"
note "NATS $nats_url, listener port $envoy_port, Dispatch port $dispatch_port, database $database, broken provider port $broken_port"
note "setup took $((SECONDS - started))s"

# ---- the checks --------------------------------------------------------------------------------------
check=checks
ANTHROPIC_API_KEY=$anthropic_key OPENAI_API_KEY=$openai_key bun "$driver" run "$work/rig.json" ||
  fail "the driver failed (the failing check is named above)"
run_end
