#!/usr/bin/env bash
# The Claude Code backend's live proof on tmux. A real Go daemon whose legion.yaml puts the
# implementer on Claude Code (`worker_backends: {implementer: claude}`) drives one scratch Dispatch
# issue: a real Oh My Pi architect and planner take it to implementing, the implementer then runs
# as `legion claude-bridge -- claude -p …` in its pane, and its completion moves the issue to
# testing, where the daemon starts an Oh My Pi tester. The proof holds that the Claude Code
# implementer registers its transcript as its session and takes its phase, is reminded by Claude
# Code's own `Stop` hook when a turn of its ends with that phase still open, completes the phase
# through the `legion` MCP tool's handoff_complete naming the Dispatch handoff record it wrote with
# `dispatch handoff-write` under that session, beside its pushed code commit, which carries no
# `.legion/` path, and, once its pane is killed, comes back with `--resume` into the same Claude
# Code session, its transcript's earlier turns intact and in its context. The run then sends the
# issue back from testing once (claude-implementer-second-step): the Oh My Pi tester's verdict fail
# names one correction and returns the issue to implementing for a second implementer step, which
# starts with the Claude Code implementer live in its relaunched pane, so the daemon reads its calls
# at that step's start (it read none at the first step's, which began before the claim launched);
# the implementer ends that step by pushing the correction to the same pull request and completing
# its phase again. Before its teardown the run reads its own Claude Code step's record
# (step-models-c-real), which judges that second step: scripts/e2e/step-models-check.sh, against the
# run's own Dispatch, with the daemon's log and an agents file the run writes from its claims,
# transcripts and settings, prints `PASS: c-real: harness claude: …`, and the same reading with
# --lower-one, its negative control, prints `FAIL: c-real: harness claude: …`; the notes and the
# evidence directory hold both outputs.
#
# It runs in two places. On a devbox, from the operator's own Oh My Pi session, on either GitHub
# route below, with that session's gh as the proof human. In a Legion issue pod, on the proxy route,
# with LEGION_E2E_MODEL_ROUTE=key-file, the model gateway's key file as
# LEGION_E2E_ANTHROPIC_KEY_FILE, LEGION_E2E_MODEL_BASE_URL the in-cluster model gateway,
# LEGION_E2E_PROOF_HUMAN_SECRET=GITHUB_APP_SJAWHAR_AGENT and no LEGION_E2E_REVIEW_APP_KEY_COMMAND.
#
# Run it as `LEGION_E2E_MODEL_ROUTE=<gateway|key-file> … bash scripts/e2e/claude-backend-tmux.sh`.
# LEGION_E2E_MODEL_ROUTE is required (the run takes no default for it) and picks how the Oh My Pi
# agents (the architect, the planner and, once the implementer's completion moves the issue to
# testing, the tester: every pane on the run's Oh My Pi profile) reach their model:
#   - `gateway`: the Hawk model gateway, with
#     LEGION_E2E_MODEL_GATEWAY_URL (required in this mode; lib/install-model-gateway.sh) and
#     hawk-token on PATH; LEGION_E2E_CLAUDE_KEY_FILE names the Claude Code pane's own key file.
#   - `key-file`: the model endpoint LEGION_E2E_MODEL_BASE_URL names (Anthropic's own when unset),
#     keyed by a 0600 file read fresh on every call (lib/install-key-file-model-route.sh), for a
#     devbox with no Hawk gateway. The file is LEGION_E2E_ANTHROPIC_KEY_FILE, and
#     LEGION_E2E_CLAUDE_KEY_FILE unset falls back to it, so one key file serves both halves of the
#     run; naming both puts the Claude Code pane on LEGION_E2E_CLAUDE_KEY_FILE and the Oh My Pi
#     agents on LEGION_E2E_ANTHROPIC_KEY_FILE, and the notes name both paths.
# LEGION_E2E_MODEL_BASE_URL (optional; an http:// or https:// URL with no credentials in it) is the
# endpoint the key files' keys are for, unset for Anthropic's own: an Anthropic-compatible model
# gateway (a LiteLLM proxy, say) whose gateway key the key file holds, so no Anthropic key is
# needed. The Claude Code pane calls it under either route, as ANTHROPIC_BASE_URL in legion.yaml's
# runtime.tmux.pane_env; under `key-file` the Oh My Pi agents' profile names it as anthropic's
# baseUrl too (lib/install-key-file-model-route.sh --base-url).
# The Claude Code pane's key file holds the key the Claude Code implementer reaches its model with,
# and the endpoint's own `GET /v1/models` must accept it before any pane starts. With
# LEGION_E2E_MODEL_BASE_URL named, the preflight (lib/model-endpoint.sh) also holds the endpoint to
# refusing that call with no key, notes the alias its `GET /key/info` names for the key, and
# holds the agents' key file to the same when it is another file. The run copies the pane's key
# once into its work directory (0600), and the implementer's claim directory names a key command
# that prints that copy (Claude Code's apiKeyHelper), so the key reaches no pane's environment, no
# argv and no transcript.
# The rig is a scratch Legion deployment of the run's own, with no GitHub ingress bridge: scratch
# Postgres, NATS, Envoy listener and Dispatch, Legion's role Apps (lib/github-apps.sh, on one of the
# two routes below; either App is proved once to lib/app-logins.ts, which reads its bot login and
# refuses a credential that is not its id's App's, before the run writes anything and never in
# this shell), and the smoke repository
# sjawhar/legion-smoke, where the implementer pushes a branch and opens a pull request from it,
# which the teardown closes. The roles reach GitHub by one of two routes (read_role_apps):
#   - the key route, where LEGION_E2E_REVIEW_APP_KEY_COMMAND is given: two Apps, the implement App's
#     id and the name of the secrets broker github-app secret `agent-secrets` releases its
#     installation tokens from, and the review App's id, this deployment's own unless
#     LEGION_E2E_IMPLEMENT_APP_ID, LEGION_E2E_IMPLEMENT_APP_SECRET and LEGION_E2E_REVIEW_APP_ID name
#     another deployment's. The key command is shell text that prints the review App's PEM private
#     key on stdout, which prerequisites runs once, here on the driver, in the operator's own
#     environment — so it may read their HOME and their own configuration — into
#     $work/app-key/review/key.pem, 0600 and removed on every exit: the daemon never runs that
#     command, reads the key from that file through a `cat` private_key_command, and mints and
#     renews that App's tokens from the key itself.
#   - the proxy route, where none is given, as in a Legion issue pod, whose broker serves no review
#     App: both roles act as the implement App (`one_app_for_both_roles: true` in legion.yaml), and
#     every GitHub call made with a role's credential goes through the secrets broker's airlock
#     proxy, so no process of the run holds a GitHub token or an App key, only placeholders the
#     proxy alone replaces. Each role's token_command prints the placeholder of a nested
#     `agent-secrets GITHUB_WRITE` run, or GITHUB_READ for a read-only request, narrowed to the smoke
#     repository (lib/github-apps.sh, write_github_apps --proxy); the driver's proof of the App runs
#     inside a proxy run of its own; the daemon starts inside one run of
#     `agent-secrets GITHUB_WRITE --target <smoke repository>`, whose proxy and trust variables it
#     and every process it starts inherit (start_daemon); and each pane's git trusts the airlock's
#     certificate bundle through GIT_SSL_CAINFO in legion.yaml's runtime.tmux.pane_env, a copy of
#     that run's bundle at a fixed path of the work directory. LEGION_E2E_IMPLEMENT_APP_SECRET,
#     LEGION_E2E_REVIEW_APP_ID and the retired LEGION_E2E_REVIEW_APP_SECRET are the key route's
#     alone, and a run of the proxy route that sets one is refused by name.
# The run's notes name the App and the broker profile of each role and of the proof human
# (note_github_route).
# Postgres and NATS are docker containers where docker is on PATH. Where it is not, as in a Legion
# issue pod, Postgres is a private cluster of the pod's legion-testpg in the run's work directory,
# on a loopback port the kernel picked, for the user legion_e2ecc with no password, and NATS is a
# `go run` of the nats-server release packages/envoy/go.mod pins (start_postgres, start_nats); the
# teardown stops each of them (stop_rig_services). A host with neither docker nor legion-testpg is
# refused. Where claude is not on PATH, the run installs the Claude Code /opt/legion/claude-code
# pins, with `npm ci` from that directory's lockfile into its own work directory, as an issue pod's
# own Claude launch installs it, and runs that binary (resolve_claude_code). Where mise pins no gh,
# jj, tmux or bun, as in such a pod, the daemon's PATH starts with the first of each on PATH that
# is the program itself, past the pod's wrapper scripts (lib/rig.sh, real_bin_path). With
# LEGION_OMP_PATH set, as a pod sets it to its own Oh My Pi, every Oh My Pi pane and both plugin
# installs (lib/install-plugin-profile.sh --omp-path) run that binary, and the run installs no build
# of .omp-pin (resolve_omp).
# Run inside a Legion role's process, as in an issue pod (LEGION_ROLE is set), the script first drops
# that role's own environment, which every process the run starts would inherit: its Oh My Pi
# session and profile, among them the deployment's live session store and the role's own agent
# directory; its GitHub routing, which hands out the role's own App tokens; its production Envoy and
# Dispatch; and its Legion role, all but the run's own LEGION_E2E_* inputs and LEGION_OMP_PATH
# (drop_role_environment). The notes name what it dropped. No operator's session is there to make
# the proof human, so LEGION_E2E_PROOF_HUMAN_SECRET (optional, no default) names a broker proxy
# profile of the proof human's App, which the driver's own gh alone runs through, narrowed to the
# smoke repository; the daemon, its panes, the listener and Dispatch run on the PATH from before
# (route_proof_human_gh).
set -Eeuo pipefail

# drop_role_environment takes a Legion role's own environment out of this shell before anything else
# runs, when LEGION_ROLE says the script runs inside a role's process, as in an issue pod: every
# process the run starts inherits this shell's environment, the daemon and its panes among them. It
# drops the role's Oh My Pi session and profile (PI_*, OMP_*, OMPCODE), whose session store
# (OMP_SESSION_SQL_DSN_FILE) holds every agent's conversation of the deployment and whose agent
# directory (PI_CODING_AGENT_DIR) is the role's live one; its production Envoy and Dispatch (ENVOY_*,
# DISPATCH_*); its GitHub routing (GH_CONFIG_DIR, GH_TOKEN, GH_HOST, and GIT_CONFIG_COUNT with its
# GIT_CONFIG_KEY_<n> and GIT_CONFIG_VALUE_<n>), whose credential helper hands out the role's own
# App tokens; and its Legion role (LEGION_*), all but the run's own
# inputs (LEGION_E2E_*, LEGION_OMP_PATH). Everything else stays: HOME, PATH, TMPDIR, the XDG and mise
# directories, the secrets broker's client (AGENT_SECRETS_*), which the run's agent-secrets calls
# need, proxies and CA files, and the Go and Bun caches. role_environment_dropped holds the names it
# dropped, which prerequisites notes, never their values; the names are read from the exported
# environment, so a variable a later release of the role adds goes too. With LEGION_ROLE unset, as
# in an operator's own session on a devbox, it drops nothing: the devbox's proof human is that
# session's gh (require_proof_human).
drop_role_environment() {
  local name
  role_environment_dropped=()
  [ -n "${LEGION_ROLE+set}" ] || return 0
  for name in $(compgen -e); do
    case $name in
      LEGION_E2E_* | LEGION_OMP_PATH) ;;
      PI_* | OMP_* | OMPCODE | ENVOY_* | DISPATCH_* | LEGION_*) role_environment_dropped+=("$name") ;;
      GH_CONFIG_DIR | GH_TOKEN | GH_HOST | GIT_CONFIG_COUNT | GIT_CONFIG_KEY_* | GIT_CONFIG_VALUE_*) role_environment_dropped+=("$name") ;;
    esac
  done
  unset "${role_environment_dropped[@]}"
}
# The Legion issue a role runs the script for, read before drop_role_environment drops LEGION_ISSUE:
# the reason the proof human's broker calls give names it (route_proof_human_gh).
role_issue=${LEGION_ISSUE:-}
drop_role_environment

root=$(cd "$(dirname "$0")/../.." && pwd)
work=$(mktemp -d "${TMPDIR:-/tmp}/legion-e2ecc.$$.XXXXXXXX")
evidence=${CLAUDE_E2E_EVIDENCE_DIR:-$(mktemp -d "${TMPDIR:-/tmp}/legion-e2ecc-evidence.XXXXXXXX")}
if ! reason=$(bash "$root/scripts/e2e/lib/model-gateway-unserved.sh" --fresh "$evidence"); then
  echo "FAIL setup: $reason" >&2
  rmdir "$work"
  exit 1
fi
mkdir -p "$evidence/logs" "$evidence/transcripts"
# shellcheck source-path=SCRIPTDIR source=lib/transcript.sh
. "$root/scripts/e2e/lib/transcript.sh"
transcript_to "$evidence/transcript.log"
# Every program the run execs from here on carries its mark, and the sweep in cleanup ends what
# carries it and nothing else (marked_processes, lib/process-tree.sh); a fork of this shell that
# execs nothing, such as the pane_watcher, carries none and is stopped by its pid (run_marks'
# comment there). The transcript's tee, started above, carries none, so it outlives the sweep and
# writes the run's last line.
export LEGION_E2E_RUN=$work
ok=
check=setup
TZ=UTC printf -v check_started '%(%FT%TZ)T' -1 # when the current check began (lib/model-gateway-unserved.sh)
project="CC$(( ($$ + $(date +%s)) % 100000000 ))"
project=${project:0:10}
ptoken=${project,,}
profile="legion-e2ecc-$$-$(date +%s)"
state="$work/state"
omp_home="$work/omp-home"
profile_agent="$omp_home/.omp/profiles/$profile/agent"
repo="sjawhar/legion-smoke"
claude_model=claude-sonnet-5
pg_container="legion-e2ecc-pg-$$"
nats_container="legion-e2ecc-nats-$$"
pg_url=
testpg_dir=
nats_pid=
rig_postgres=
rig_nats=
# The directory whose package.json and package-lock.json pin the Claude Code a run with no claude on
# PATH installs (resolve_claude_code): the worker image's, which an issue pod's own Claude launch
# installs from too.
claude_code_pin=/opt/legion/claude-code
daemon_pid=
dispatch_pid=
listener_pid=
daemon_keeper_pid=
watcher_pid=
port_daemon=
port_listener=
port_dispatch=
port_pg=
port_nats=
dispatch_base=
dispatch_actor=
proof_human_user=smoke
# rig_path is the PATH the daemon, the listener and Dispatch are given: this shell's, before
# route_proof_human_gh puts the driver's proof-human gh first on it. proof_human_bin is that gh's
# directory, empty where route_proof_human_gh writes none.
rig_path=$PATH
proof_human_bin=
# github_route is how the run's roles reach GitHub, `key` or `proxy`, which read_role_apps chooses;
# airlock_bundle is where start_daemon copies the proxy run's certificate bundle on the proxy route,
# a fixed path that legion.yaml's pane_env names before that run exists.
github_route=
airlock_bundle="$work/airlock-bundle.pem"
issue=
pr_number=
smoke_file=
stall_offset=
timeout_hook=

begin() { check=$1; TZ=UTC printf -v check_started '%(%FT%TZ)T' -1; printf '== %s\n' "$check"; }
note() { printf '   %s\n' "$*"; }
pass() { printf 'ok %s\n' "$check"; }
fail() { printf 'FAIL %s: %s\n' "$check" "$*" >&2; exit 1; }
# shellcheck source-path=SCRIPTDIR source=lib/rig.sh
. "$root/scripts/e2e/lib/rig.sh"
# shellcheck source-path=SCRIPTDIR source=lib/dispatch-identity.sh
. "$root/scripts/e2e/lib/dispatch-identity.sh"
# shellcheck source-path=SCRIPTDIR source=lib/omp-home.sh
. "$root/scripts/e2e/lib/omp-home.sh"
# shellcheck source-path=SCRIPTDIR source=lib/workflow.sh
. "$root/scripts/e2e/lib/workflow.sh"
# shellcheck source-path=SCRIPTDIR source=lib/leftovers.sh
. "$root/scripts/e2e/lib/leftovers.sh"
# shellcheck source-path=SCRIPTDIR source=lib/claude-transcript.sh
. "$root/scripts/e2e/lib/claude-transcript.sh"
# shellcheck source-path=SCRIPTDIR source=lib/model-endpoint.sh
. "$root/scripts/e2e/lib/model-endpoint.sh"
# Nothing the run starts inherits the operator's production Dispatch bearer.
unset DISPATCH_TOKEN

# collect_transcripts copies every Oh My Pi session of the run's profile and every Claude Code
# transcript under the claims' own Claude Code directories into the evidence directory.
collect_transcripts() {
  local f
  [ ! -d "$profile_agent/sessions" ] || cp -a "$profile_agent/sessions/." "$evidence/transcripts/" 2>/dev/null || true
  for f in "$state"/claude/*/projects/*/*.jsonl; do
    [ -e "$f" ] || continue
    mkdir -p "$evidence/transcripts/claude"
    cp -a "$f" "$evidence/transcripts/claude/" 2>/dev/null || true
  done
}

remove_run_branch() {
  [ -n "$proof_human" ] && [ -n "$issue" ] || return 0
  close_run_pull_requests >&2 || printf "some of this run's pull requests may still be open on %s (above)\n" "$repo" >&2
  [ "$(smoke_branch_state "legion/$issue" 2>/dev/null)" = present ] || return 0
  if timeout 60 gh api -X DELETE "repos/$repo/git/refs/heads/legion/$issue" >/dev/null 2>&1; then
    printf 'deleted %s branch legion/%s\n' "$repo" "$issue" >&2
  else
    printf 'could not delete %s branch legion/%s\n' "$repo" "$issue" >&2
  fi
}

cleanup() {
  local status=$? p
  set +e
  # Teardown is best effort: a failing command here is a warning about the teardown, never a check's
  # FAIL line, and the run's exit status stays the one the checks set.
  trap 'printf "cleanup warning: line %s exited %s\n" "$LINENO" "$?" >&2' ERR
  # First, before anything slower (stopping panes, docker, the gh calls in remove_run_branch) can
  # hang or be ended by a second signal: the key copies and their header files, and the key-file
  # route's own key command, which bakes in --key-file's resolved path. None may survive this
  # script on any exit, so none is conditioned on how the rest of cleanup goes. Stages 2 and 3 do
  # the same.
  rm -f "$work/claude-model-key" "$work/claude-key-header" "$work/agent-model-key" "$work/agent-key-header"
  rm -rf "$work/model-gateway-key" || true
  # The review App's private key goes with them, and for the same reason: prerequisites resolved
  # the operator's key command into $work/app-key for the daemon to read, and $work itself is kept
  # when a run fails.
  rm -rf "$work/app-key" || true
  stop_tree "$watcher_pid"
  stop_pid "$daemon_pid"
  stop_pid "$dispatch_pid"
  stop_pid "$listener_pid"
  stop_pid "$dispatch_identity_issuer_pid"
  stop_pid "$daemon_keeper_pid"
  TMUX_TMPDIR="$work/tmux" tmux -L "legion-$ptoken" kill-server >/dev/null 2>&1 || true
  # Before the sweep: legion-testpg's server carries the run's mark, and the sweep's SIGKILL would
  # end it with no shutdown of its cluster.
  stop_rig_services
  stop_marked_processes "$work" || true
  collect_transcripts
  remove_run_branch
  rm -rf "$work/model-gateway-cache" || true
  if [ -n "${ok:-}" ]; then
    rm -rf "$work" || true
  else
    printf "the run's scratch workspace is %s\n" "$work" >&2
  fi
  printf "the run's evidence is %s\n" "$evidence" >&2
  [ -n "${ok:-}" ] || [[ $status =~ ^(129|130|143)$ ]] || [ ! -d "$evidence/model-gateway" ] ||
    bash "$root/scripts/e2e/lib/model-gateway-unserved.sh" --notes "$evidence/model-gateway" "$check_started" "$check" >&2 || true
  # The review App's private key must be gone, whatever else the teardown did: the lib's own check
  # of the directory the removals above were to take (lib/github-apps.sh, app_key_left).
  app_key_left "$work/app-key" || exit 1
  return 0
}
trap cleanup EXIT
trap 'printf "FAIL %s: line %s exited %s: %s\n" "$check" "$LINENO" "$?" "$BASH_COMMAND" >&2' ERR
trap 'exit 129' HUP
trap 'exit 130' INT
trap 'exit 143' TERM

# ---- the rig's Postgres and NATS, and the Claude Code and Oh My Pi it runs -----------------------
# start_postgres and start_nats start the rig's Postgres and NATS, stop_rig_services stops them, and
# db_value reads the daemon's database; each picks its way by whether docker is on PATH. With docker
# they are containers. With none, as in a Legion issue pod, Postgres is a private cluster of the
# pod's legion-testpg in $work and NATS a `go run` of nats-server. Either way start_postgres sets
# pg_url, from which write_legion_config and start_dispatch build their DSNs.
start_postgres() {
  if command -v docker >/dev/null; then
    docker run -d --name "$pg_container" --cpus 2 --memory 2g --mount type=tmpfs,destination=/var/lib/postgresql \
      -e POSTGRES_USER=legion -e POSTGRES_PASSWORD="$(cat "$work/postgres-password")" -e POSTGRES_DB=dispatch \
      -p "127.0.0.1::5432" ghcr.io/cybermonklabs/legion/ci@sha256:f3132e7720936689d36686dec48fda7c61e39e159391d729b5f3bd314caba3e2 >/dev/null
    port_pg=$(docker port "$pg_container" 5432/tcp | sed -n '1s/.*://p')
    [ -n "$port_pg" ] || fail "docker assigned Postgres no host port"
    until_true 60 "Postgres to accept TCP connections" docker exec "$pg_container" pg_isready -h 127.0.0.1 -p 5432 -U legion -d dispatch
    docker exec "$pg_container" createdb -U legion legion
    pg_url="postgres://legion:$(cat "$work/postgres-password")@127.0.0.1:$port_pg"
    rig_postgres="container $pg_container"
    return 0
  fi
  # legion-testpg serves exactly the port its DSN names and takes no socket the run could hold, so
  # this port alone is picked free and let go of (lib/rig.sh's start_held says why every other one is
  # held), right before the server binds it. The cluster's superuser is the OS user, which its
  # pg_hba.conf rejects over TCP, so the DSN names a user of its own; and it carries no password,
  # since legion-testpg refuses a DSN with one. The data directory is the run's, never the pod's
  # (the default with LEGION_TESTPG_DIR unset), so the teardown stops this cluster and no other.
  testpg_dir=$work/testpg
  port_pg=$(python3 -c 'import socket; s = socket.socket(); s.bind(("127.0.0.1", 0)); print(s.getsockname()[1])') ||
    fail "python3 could not pick a loopback port for legion-testpg's cluster"
  pg_url="postgres://legion_e2ecc@127.0.0.1:$port_pg"
  # shellcheck disable=SC2094 # legion-testpg writes this log in place; nothing here reads it
  LEGION_TESTPG_DIR="$testpg_dir" LEGION_TESTPG_LOG="$evidence/logs/postgres.log" LEGION_TEST_PG_DSN="$pg_url/legion?sslmode=disable" \
    legion-testpg ensure >>"$evidence/logs/postgres.log" 2>&1 ||
    fail "legion-testpg could not serve the run's Postgres from $testpg_dir; see $evidence/logs/postgres.log"
  psql -X -w -tAq "$pg_url/legion?sslmode=disable" -c 'create database dispatch' >>"$evidence/logs/postgres.log" 2>&1 ||
    fail "could not create the dispatch database on legion-testpg's cluster; see $evidence/logs/postgres.log"
  rig_postgres="legion-testpg's cluster in $testpg_dir as legion_e2ecc"
}

start_nats() {
  local nats_version
  if command -v docker >/dev/null; then
    # shellcheck source-path=SCRIPTDIR source=lib/nats-image.sh
    . "$root/scripts/e2e/lib/nats-image.sh"
    docker run -d --name "$nats_container" --cpus 1 --memory 512m -p "127.0.0.1::4222" "$nats_image" -js >/dev/null
    port_nats=$(docker port "$nats_container" 4222/tcp | sed -n '1s/.*://p')
    [ -n "$port_nats" ] || fail "docker assigned NATS no host port"
    until_true 60 "NATS to be ready" sh -c "docker logs '$nats_container' 2>&1 | grep -q 'Server is ready'"
    rig_nats="container $nats_container ($nats_image)"
    return 0
  fi
  # The release packages/envoy/go.mod pins, which Envoy and Dispatch are built and tested against
  # and which lib/nats-image.sh's image carries. go run builds it first, which from a cold module
  # cache took 39 s, so its wait is five times the container's. Its port is the kernel's own pick
  # (-p -1), read back from the line the server logs once it listens (lib/rig.sh's report_port).
  # GOTMPDIR keeps go run's build in $work: the teardown ends go with SIGKILL (stop_tree), which
  # leaves that build where go put it.
  nats_version=$(go -C "$root/packages/envoy" list -m -f '{{.Version}}' github.com/nats-io/nats-server/v2) ||
    fail "go list could not read the nats-server version packages/envoy/go.mod pins"
  [ -n "$nats_version" ] || fail "go list read no nats-server version from packages/envoy/go.mod"
  mkdir -p "$work/nats-store" "$work/go-tmp"
  GOTMPDIR="$work/go-tmp" start_process nats go run "github.com/nats-io/nats-server/v2@$nats_version" -js -a 127.0.0.1 -p -1 -sd "$work/nats-store"
  await_start nats "$nats_pid" 300 "NATS (go run of nats-server $nats_version) to be ready" grep -q 'Server is ready' "$evidence/logs/nats.log"
  port_nats=$(report_port "$evidence/logs/nats.log" 'Listening for client connections on [^ ]*:') ||
    fail "the nats-server logged no client port; see $evidence/logs/nats.log"
  rig_nats="go run of nats-server $nats_version"
}

stop_rig_services() {
  if command -v docker >/dev/null; then
    docker rm -f -v "$pg_container" "$nats_container" >/dev/null 2>&1 || true
    return 0
  fi
  # Only with the run's own directory named: with LEGION_TESTPG_DIR unset, legion-testpg stops the
  # pod's own server. The stop is pg_ctl's fast one, waited for.
  if [ -n "$testpg_dir" ]; then
    LEGION_TESTPG_DIR="$testpg_dir" legion-testpg stop >>"$evidence/logs/postgres.log" 2>&1 ||
      printf "legion-testpg could not stop the run's Postgres in %s; see %s\n" "$testpg_dir" "$evidence/logs/postgres.log" >&2
  fi
  stop_tree "$nats_pid" || true
}

# db_value SQL prints what SQL reads from the daemon's database, one bare value a line, in place of
# lib/workflow.sh's, which reads it inside the Postgres container alone. It picks its way by whether
# docker is on PATH, as start_postgres does: with docker it is that same `docker exec … psql`, since
# a host with docker need not have psql; with none it is psql on legion-testpg's cluster, through
# the DSN start_postgres built, as start_postgres runs it.
db_value() {
  if command -v docker >/dev/null; then
    docker exec "$pg_container" psql -U legion -d legion -tAc "$1"
  else
    psql -X -w -tAq "$pg_url/legion?sslmode=disable" -c "$1"
  fi
}

# resolve_claude_code sets claude_bin, the Claude Code the run runs: the claude on PATH, and with
# none, as in a Legion issue pod, the release $claude_code_pin pins, installed into $work as an
# issue pod's own Claude launch installs it (claudeCodeBlock and claudeCodeCheckScript,
# packages/daemon/internal/runtime/sandbox/plugins.go). The pin's package.json and
# package-lock.json are copied in and `npm ci` runs no scripts, the lockfile's integrity hashes
# verifying every tarball, with a cache in $work that is deleted once it succeeds, since nothing
# reads it after; the binary is the platform package's own executable, never
# node_modules/.bin/claude, a placeholder only the skipped postinstall replaces; and its --version
# must name the release package.json pins.
resolve_claude_code() {
  local dir=$work/claude-code platform want printed got
  if command -v claude >/dev/null; then
    claude_bin=$(command -v claude)
    return 0
  fi
  case $(uname -m) in
    x86_64) platform=linux-x64 ;;
    aarch64) platform=linux-arm64 ;;
    *) fail "no claude is on PATH, and Claude Code has no Linux package for this machine, $(uname -m): the run installs linux-x64 on x86_64 and linux-arm64 on aarch64" ;;
  esac
  want=$(jq -er '.dependencies["@anthropic-ai/claude-code"] | strings' "$claude_code_pin/package.json") ||
    fail "no claude is on PATH, and $claude_code_pin/package.json pins no @anthropic-ai/claude-code to install"
  mkdir -p "$dir" "$work/npm-cache"
  cp -- "$claude_code_pin/package.json" "$claude_code_pin/package-lock.json" "$dir/" ||
    fail "could not copy $claude_code_pin/package.json and package-lock.json into $dir"
  (cd "$dir" && npm ci --ignore-scripts --omit=dev --no-audit --no-fund --cache "$work/npm-cache") >"$evidence/logs/claude-code-install.log" 2>&1 ||
    fail "npm ci of the Claude Code $claude_code_pin/package-lock.json pins into $dir failed; see $evidence/logs/claude-code-install.log"
  rm -rf -- "$work/npm-cache"
  claude_bin=$dir/node_modules/@anthropic-ai/claude-code-$platform/claude
  printed=$("$claude_bin" --version 2>&1) || fail "the installed Claude Code $claude_bin --version failed: $printed"
  read -r got _ <<<"$printed"
  [ "$got" = "$want" ] ||
    fail "the installed Claude Code $claude_bin --version printed '$printed', and $claude_code_pin/package.json pins $want"
}

# resolve_omp readies the Oh My Pi every Oh My Pi pane runs. The daemon starts from this shell's
# environment, where a set LEGION_OMP_PATH outranks legion.yaml's `mise x $pin -- omp`
# (ResolveInvocation, packages/daemon/internal/omplaunch), so with it set the run installs nothing
# and notes that binary and the first line of its --version: a Legion issue pod sets it to the
# pod's own Oh My Pi and has no build of $pin installed, so an install there downloads a second
# copy no pane runs, or fails the run where the download does. With it unset or empty, mise
# installs $pin's build when it has none.
resolve_omp() {
  local version
  if [ -n "${LEGION_OMP_PATH:-}" ]; then
    version=$("$LEGION_OMP_PATH" --version) || fail "LEGION_OMP_PATH=$LEGION_OMP_PATH: its --version failed"
    note "Oh My Pi: LEGION_OMP_PATH=$LEGION_OMP_PATH (${version%%$'\n'*}), in place of $pin, which the run does not install"
    return 0
  fi
  mise where "$pin" >/dev/null 2>&1 || mise install "$pin" >&2
}

# ---- the proof human's gh ------------------------------------------------------------------------
# single_quoted VALUE prints VALUE as one single-quoted word of a POSIX shell, each ' in it as '\''.
single_quoted() { local q="'"; printf "'%s'" "${1//$q/$q\\$q$q}"; }

# route_proof_human_gh makes the driver's own gh the proof human where the caller's is not, as in a
# Legion issue pod: there gh acts as the pod's own role App, and no operator session routes it to
# the proof human's App. LEGION_E2E_PROOF_HUMAN_SECRET names a broker proxy profile of that App,
# for agent-secrets' `NAME --target owner/repo -- command` form: agent-secrets puts a placeholder,
# never a token, in the variable named NAME and points its command's HTTPS_PROXY and CA variables at
# the broker's proxy, which puts the App's token in place of the placeholder on calls for $repo
# alone. The function writes a 0700 directory under $work holding an executable gh that runs the
# real gh (first_native, past a pod's /opt/legion/bin/gh, a wrapper script that refuses GH_TOKEN)
# under that form, with GH_TOKEN the placeholder and a 0700 GH_CONFIG_DIR of its own under $work,
# and puts the directory first on this shell's PATH: every gh the driver and its libraries run,
# under timeout too, is then the proof human, and require_proof_human, unchanged, holds it to that.
# Every process under agent-secrets carries the proxy, and the daemon, its panes, the listener and
# Dispatch keep credentials of their own, so none of them may find this gh: rig_path keeps the PATH
# from before, which start_daemon, start_listener and start_dispatch give their service. Each value
# the gh bakes in is single-quoted, and a profile name the check below refuses is never printed: a
# value pasted into the wrong variable may be a secret. With the variable unset or empty the
# driver's gh is the caller's, as on a devbox, where it is the operator's own session's.
route_proof_human_gh() {
  local name=${LEGION_E2E_PROOF_HUMAN_SECRET:-} dir=$work/proof-human agent_secrets real_gh reason run_gh
  [ -n "$name" ] || return 0
  # The profile's name is the variable agent-secrets sets and the gh below reads as "$NAME", so it
  # is a shell variable's name: a leading digit would read a positional parameter instead.
  [[ $name =~ ^[A-Za-z_][A-Za-z0-9_]{0,63}$ ]] ||
    fail "LEGION_E2E_PROOF_HUMAN_SECRET is no broker proxy profile name (its value is not printed): name one of letters, digits and underscores, at most 64, not beginning with a digit"
  agent_secrets=$(command -v agent-secrets) ||
    fail "LEGION_E2E_PROOF_HUMAN_SECRET is set, and agent-secrets, the secrets broker's client the driver's gh runs under, is not on PATH"
  real_gh=$(first_native gh) || fail "LEGION_E2E_PROOF_HUMAN_SECRET is set, and the driver's gh has no real gh to run: $real_gh"
  [[ $real_gh != *"'"* ]] || fail "the real gh $real_gh has a single quote in its path, which the driver's gh does not take"
  reason="${role_issue:+$role_issue: }the Claude Code test deployment (scripts/e2e/claude-backend-tmux.sh) acts as its proof human $proof_human_login on $repo"
  run_gh="GH_CONFIG_DIR=$(single_quoted "$dir/gh-config") GH_TOKEN=\"\$$name\" exec $(single_quoted "$real_gh") \"\$@\""
  (umask 077 && mkdir -p "$dir/bin" "$dir/gh-config")
  printf '#!/bin/sh\nexec %s %s --target %s --ttl 2h --reason %s -- sh -c %s sh "$@"\n' "$(single_quoted "$agent_secrets")" \
    "$(single_quoted "$name")" "$(single_quoted "$repo")" "$(single_quoted "$reason")" "$(single_quoted "$run_gh")" >"$dir/bin/gh"
  chmod 0700 "$dir" "$dir/bin" "$dir/gh-config" "$dir/bin/gh"
  proof_human_bin=$dir/bin
  PATH=$proof_human_bin:$PATH
  note "the driver's gh acts through the broker proxy profile $name (LEGION_E2E_PROOF_HUMAN_SECRET), narrowed to $repo, and runs the real gh $real_gh: $proof_human_bin/gh, on the driver's PATH alone"
}

# ---- Legion's role Apps: the key route and the proxy route ---------------------------------------
# read_role_apps chooses how the run's roles reach GitHub (github_route) and reads that route's App
# inputs with lib/github-apps.sh's require_app_inputs. With LEGION_E2E_REVIEW_APP_KEY_COMMAND set it
# takes the key route and reads both roles: a key command set to an empty value is the key route's,
# which refuses it by name, since an empty input is a command that printed nothing and not a
# choice. With it unset it takes the proxy route and reads the implement role alone, since
# both roles act as that App there. An input that only the key route reads is refused by name on the
# proxy route, its value unprinted, rather than read by nothing: LEGION_E2E_REVIEW_APP_ID names a
# second App, LEGION_E2E_IMPLEMENT_APP_SECRET a broker secret no token command of the route asks
# for, and LEGION_E2E_REVIEW_APP_SECRET is retired.
read_role_apps() {
  local name
  if [ -n "${LEGION_E2E_REVIEW_APP_KEY_COMMAND+set}" ]; then
    github_route=key
    require_app_inputs implement review
    return 0
  fi
  github_route=proxy
  for name in LEGION_E2E_REVIEW_APP_ID LEGION_E2E_IMPLEMENT_APP_SECRET LEGION_E2E_REVIEW_APP_SECRET; do
    [ -z "${!name+set}" ] ||
      fail "$name is set, and with no LEGION_E2E_REVIEW_APP_KEY_COMMAND the run takes the proxy route, where both roles act as the implement App through the broker profiles $app_proxy_write_profile and $app_proxy_read_profile and nothing reads $name: unset it, or give the key command for the key route (its value is not printed)"
  done
  require_app_inputs implement
}

# write_role_apps writes $work/github-apps.yaml, the github_apps block of the route read_role_apps
# chose (lib/github-apps.sh, write_github_apps): on the key route the two Apps, the review App's key
# resolved here into $work/app-key, which cleanup removes; on the proxy route both roles as the
# implement App, each with a token command whose placeholder is narrowed to $repo, and
# one_app_for_both_roles, which also has check_github_apps prove the App inside a proxy run.
write_role_apps() {
  case $github_route in
    key) write_github_apps --key-dir "$work/app-key" implement review ;;
    proxy) write_github_apps --proxy "$repo" implement review ;;
    *) fail "write_role_apps: read_role_apps has chosen no GitHub route" ;;
  esac
}

# note_github_route notes, in one line, the App and the credential of each role and of the proof
# human, once read_app_logins has read the Apps' logins from GitHub and require_proof_human the
# proof human's: on the proxy route the implement App for both roles, through the broker profiles
# of a write and of a read-only request, each narrowed to $repo; on the key route each role's own
# App, the implement App through the broker's release of its github-app secret and the review App
# through its key; and the proof human through the broker proxy profile LEGION_E2E_PROOF_HUMAN_SECRET
# names, narrowed to $repo (route_proof_human_gh), or through the operator's own session's gh.
note_github_route() {
  local roles human="through the operator's own session's gh"
  [ -z "$proof_human_bin" ] ||
    human="through the broker proxy profile $LEGION_E2E_PROOF_HUMAN_SECRET (LEGION_E2E_PROOF_HUMAN_SECRET), narrowed to $repo"
  case $github_route in
    proxy) roles="the implement and the review role both act as $implement_app_login (app id $implement_app_id) through the secrets broker's airlock proxy, a write with the placeholder of the profile $app_proxy_write_profile and a read-only request with that of $app_proxy_read_profile, each narrowed to $repo" ;;
    *) roles="the implement role acts as $implement_app_login (app id $implement_app_id) through the broker's release of its github-app secret $implement_app_secret (${implement_app_secret}_READ for a read-only request), the review role as $review_app_login (app id $review_app_id) through its private key from LEGION_E2E_REVIEW_APP_KEY_COMMAND" ;;
  esac
  note "GitHub, on the $github_route route: $roles; the proof human $proof_human acts $human"
}

# ---- the scratch services ------------------------------------------------------------------------
# Each serves on a port the kernel chose, held from that choice until it serves on it (lib/rig.sh's
# start_held); the daemon's by a keeper, so legion.yaml can name it before the daemon starts. Each
# runs on rig_path, set by its env, so no service, and no pane of the daemon's, finds the driver's
# proof-human gh (route_proof_human_gh).
start_listener() {
  local token
  token=$(cat "$work/envoy-token")
  ENVOY_API_TOKEN="$token" ENVOY_LISTEN_HOST=127.0.0.1 \
    ENVOY_MACHINE_ID="legion-e2ecc-$$" NATS_URLS="nats://127.0.0.1:$port_nats" \
    start_held listener port_listener ENVOY_LISTEN_FD --env 'PORT={port}' -- \
    env -u NATS_NKEY_SEED -u NATS_NKEY_SEED_FILE -u GH_PUBLIC_REPO_PAT "${app_key_unsets[@]}" \
    PATH="$rig_path" "${dispatch_identity_listener_env[@]}" "$work/envoy-listener"
  await_start listener "$listener_pid" 60 "the Envoy listener to answer /v1/sessions" \
    curl -fsS -H "@$work/envoy-auth-header" "http://127.0.0.1:$port_listener/v1/sessions"
}

start_dispatch() {
  local dispatch_token envoy_token
  dispatch_token=$(cat "$work/dispatch-token")
  envoy_token=$(cat "$work/envoy-token")
  mkdir -p "$work/dispatch-home"
  chmod 0700 "$work/dispatch-home"
  # HOME and XDG_CONFIG_HOME are the scratch home, so the server reads no envoy.json of the
  # operator's. They are the server's alone, set by its env, not the held-port helper's that runs it.
  DATABASE_URL="$pg_url/dispatch?sslmode=disable" \
    DISPATCH_AGENT_TOKEN="$dispatch_token" ENVOY_TOKEN="$envoy_token" \
    DISPATCH_IDENTITY=header:X-Dispatch-User DISPATCH_IDENTITY_HEADER_TRUSTED=1 \
    DISPATCH_LISTEN_HOST=127.0.0.1 NATS_URLS="nats://127.0.0.1:$port_nats" \
    ENVOY_URL="http://127.0.0.1:$port_listener" \
    start_held dispatch port_dispatch DISPATCH_LISTEN_FD \
    --env 'DISPATCH_PORT={port}' --env 'DISPATCH_SERVER_URL=http://127.0.0.1:{port}' -- \
    env -u NATS_NKEY_SEED -u NATS_NKEY_SEED_FILE -u GH_PUBLIC_REPO_PAT "${app_key_unsets[@]}" \
    HOME="$work/dispatch-home" XDG_CONFIG_HOME="$work/dispatch-home/.config" PATH="$rig_path" "${dispatch_identity_dispatch_env[@]}" \
    "$work/envoy-dispatch"
  await_start dispatch "$dispatch_pid" 60 "the scratch Dispatch server" \
    curl -fsS "http://127.0.0.1:$port_dispatch/api/v1"
  dispatch_base="http://127.0.0.1:$port_dispatch"
}

# The one setting under test is worker_backends; the design gate is off, so the architect's gate
# registration starts planning with no human approval. One runtime.tmux.pane_env block holds every
# plain variable the run adds to its panes. A named LEGION_E2E_MODEL_BASE_URL is every pane's
# ANTHROPIC_BASE_URL, which the Claude Code pane calls; an Oh My Pi pane calls its profile's own
# anthropic baseUrl, which outranks the variable. On the proxy route GIT_SSL_CAINFO names
# airlock_bundle, the copy of the airlock run's certificate bundle start_daemon makes, so each
# pane's git trusts the proxy: the daemon hands a pane no GIT_SSL_CAINFO of its own environment
# (the tmux runtime's paneEnvAllowList), and the bundle holds CA certificates alone. jq quotes
# each value as a JSON string, which YAML reads as a double-quoted scalar.
write_legion_config() {
  cat >"$work/legion.yaml" <<EOF
project: $project
port: $port_daemon
postgres_dsn: $pg_url/legion?sslmode=disable
state_dir: $state
operator_token_file: $work/operator-token
omp_invocation: mise x $pin -- omp
envoy_url: http://127.0.0.1:$port_listener
envoy_token_file: $work/envoy-token
nats_urls:
  - nats://127.0.0.1:$port_nats
dispatch_url: http://127.0.0.1:$port_dispatch
dispatch_token_file: $work/dispatch-token
# The project's repository is no key of legion.yaml: the PUT below sets $repo as the project's
# default repository in Dispatch, and the daemon takes each issue's repository from Dispatch.
projects:
  $project: {}
gates:
  design: off
admission_cap: 1
# The wake pacing off (INFRA-976): this proof starts many roles and waits on bounded times, and at
# the default of 8 wakes a minute every wake after the first would spend those waits queueing.
worker_wakes_per_minute: 0
instructions: $work/instructions.md
worker_backends:
  implementer: claude
$(<"$work/github-apps.yaml")
EOF
  local -a pane_env=()
  [ -z "$model_base_url" ] || pane_env+=("ANTHROPIC_BASE_URL: $(jq -n --arg value "$model_base_url" '$value')")
  [ "$github_route" != proxy ] || pane_env+=("GIT_SSL_CAINFO: $(jq -n --arg value "$airlock_bundle" '$value')")
  if [ "${#pane_env[@]}" -gt 0 ]; then
    printf 'runtime:\n  tmux:\n    pane_env:\n'
    printf '      %s\n' "${pane_env[@]}"
  fi >>"$work/legion.yaml"
}

# start_daemon runs the Go daemon with the run's Claude Code launch pinned: the claude and bun it
# resolved here, and the claude-envoy plugin built from this checkout into the run's work directory,
# whose dist/envoy-channel.js is every Claude Code pane's MCP server and whose legion/ is the Legion
# plugin the pane loads. Its port is kept, so each poll of it carries a timeout: until the daemon
# serves, a request waits unanswered.
# On the proxy route the daemon starts inside one run of `agent-secrets GITHUB_WRITE --target
# $repo`, which puts the write profile's placeholder in GITHUB_WRITE, and its proxy's address
# (HTTPS_PROXY, with the grant's proxy password in it), NO_PROXY (loopback and the cluster's own
# names, so the rig's services and an in-cluster model gateway are reached directly) and its trust
# variables (SSL_CERT_FILE, GIT_SSL_CAINFO, NODE_EXTRA_CA_CERTS and the rest, one bundle) in the
# environment the daemon and every process it starts inherit, its token commands' nested runs and
# its panes among them. agent-secrets execs its command in its own process, as env and the sh after
# it do, so the pid start_kept records is the daemon's, and the kept socket's descriptor reaches
# it. A placeholder stops working when its run ends, so the run outlasts the daemon: 6h, well past
# this script's waits, which add up to under two hours. The sh copies the run's bundle to
# airlock_bundle, the fixed path legion.yaml's pane_env names, right before it execs the daemon,
# since the bundle's path is known only inside the run, after legion.yaml is written. The listener
# and Dispatch run outside any such run.
start_daemon() {
  local -a daemon=("$work/legion" start --config "$work/legion.yaml")
  keep_port daemon_keeper port_daemon
  write_legion_config
  if [ "$github_route" = proxy ]; then
    # shellcheck disable=SC2016 # the expansions are the sh's own, inside the proxy run
    daemon=(agent-secrets "$app_proxy_write_profile" --target "$repo" --ttl 6h
      --reason "${role_issue:+$role_issue: }the Claude Code test deployment (scripts/e2e/claude-backend-tmux.sh) runs its Legion daemon as the implement App on $repo through the airlock proxy" --
      sh -c '[ -n "${GIT_SSL_CAINFO-}" ] || { echo "the airlock run gave the daemon no GIT_SSL_CAINFO to copy to $1" >&2; exit 1; }
cp -- "$GIT_SSL_CAINFO" "$1" && shift && exec "$@"' sh "$airlock_bundle" "${daemon[@]}")
  fi
  # HOME, OMP_PROFILE, PATH and the Claude Code launch are the daemon's alone, set by its env, not
  # the held-port helper's that runs it. PATH is rig_path behind the real binaries, so it holds no
  # proof-human gh (route_proof_human_gh).
  start_kept daemon daemon_keeper LEGION_LISTEN_FD -- \
    env -u NATS_NKEY_SEED -u NATS_NKEY_SEED_FILE -u NATS_DAEMON_NKEY_SEED -u NATS_DAEMON_NKEY_SEED_FILE \
    -u GH_PUBLIC_REPO_PAT "${app_key_unsets[@]}" -u ANTHROPIC_API_KEY \
    HOME="$omp_home" OMP_PROFILE="$profile" PATH="$realbin:$rig_path" \
    LEGION_CLAUDE_PATH="$claude_bin" LEGION_BUN_PATH="$realbin/bun" LEGION_CLAUDE_PLUGIN_DIR="$work/claude-envoy" \
    "${daemon[@]}"
  await_start daemon "$daemon_pid" 180 "the Go daemon to answer /healthz" \
    curl -fsS --max-time 5 "http://127.0.0.1:$port_daemon/healthz"
}

# write_claude_route gives the implementer's claim its model before the claim exists: the daemon
# makes the claim's Claude Code directory, <state>/claude/<claim token>, only if it is missing, and
# Claude Code reads settings.json there. Its apiKeyHelper prints the run's copy of the key.
write_claude_route() {
  local dir
  dir=$state/claude/$(claim_token "$issue" implementer)
  (umask 077 && mkdir -p "$dir" &&
    printf '#!/bin/sh\nexec cat %s\n' "$work/claude-model-key" >"$work/claude-key-command" &&
    jq -n --arg helper "$work/claude-key-command" --arg model "$claude_model" '{apiKeyHelper: $helper, model: $model}' >"$dir/settings.json")
  chmod 0700 "$work/claude-key-command"
  note "the implementer's Claude Code directory $dir names $claude_model and the run's key command"
}

# ---- the runtime seam: a pane's session file and its issue's workspace live on this host --------
claim_session_file() {
  "$work/legion" claims list --json --config "$work/legion.yaml" --operator-token-file "$work/operator-token" |
    jq -er --arg issue "$1" --arg role "$2" \
      '[.claims[] | select(.issue == $issue and .role == $role and .sessionFile != null and .sessionFile != "")] | last | .sessionFile'
}
claim_session_text() {
  local f
  f=$(claim_session_file "$1" "$2") || return 1
  cat -- "$f"
}
workspace_jj() {
  local issue=$1
  shift
  jj -R "$state/workspaces/$repo/${issue,,}" "$@"
}

# ---- the production guards -------------------------------------------------------------------
# process_args (lib/process-tree.sh) reads a pane's command line whole, with no pipe, since it holds
# the pane's whole system prompt (past 64 KB, with newlines).
# read_environ PID NAME reads PID's environment once into the associative array NAME from the
# NUL-delimited /proc/PID/environ, the first value of a repeated name winning, as getenv's does. A
# read that fails, or an empty environment (the process has exited), prints why and fails: the
# environment was not read, which is never the same as a clean one.
read_environ() {
  local -n _env=$2
  local entry
  local -a entries
  if ! { mapfile -d '' -t entries <"/proc/$1/environ"; } 2>/dev/null; then
    printf 'its environment could not be read (/proc/%s/environ)\n' "$1"
    return 1
  fi
  if [ "${#entries[@]}" = 0 ]; then
    printf 'its environment is empty (/proc/%s/environ): it has exited\n' "$1"
    return 1
  fi
  for entry in "${entries[@]}"; do
    [ -n "${_env[${entry%%=*}]+set}" ] || _env[${entry%%=*}]=${entry#*=}
  done
}
# agent_descendant PANE_PID prints the pane's agent, read down from the pane's own process, the pid
# the claim's locator recorded, by where each process stands and what it runs, never by its argv[0]:
# the pane's `legion worker-shim` is its process's child that runs the run's legion
# (child_running, lib/process-tree.sh); on a Claude Code pane that shim's own child that runs the
# run's legion is its `legion claude-bridge`, and the agent is the Claude Code claude_pid finds; on
# an Oh My Pi pane the agent is the one process below the shim that runs the Oh My Pi the daemon
# launches ($omp_exe; launched). The backend is read from the pane's own tree first, so an Oh My Pi a
# Claude Code runs as a tool is never taken for the agent, and a wrapper or an argv[0] of another
# name cannot stand in for it or hide it.
agent_descendant() {
  local shim
  shim=$(child_running "$1" "$work/legion") || {
    printf 'pane process %s: %s\n' "$1" "$shim"
    return 1
  }
  if child_running "$shim" "$work/legion" >/dev/null; then
    claude_pid "$1"
  else
    launched "$shim" "$omp_exe"
  fi
}
# claim_pane_pid ISSUE ROLE prints the process the role's pane was launched as, out of the claim's
# locator: the incarnation `<pid>:<start ticks>`, and only while that pid is still the process that
# started then (incarnation_pid, lib/process-tree.sh), never a pid the kernel has since given to
# another.
claim_pane_pid() {
  local inc
  inc=$(daemon_state | jq -er --arg issue "$1" --arg role "$2" \
    '(if $role == "architect" then .issues[$issue].architect else .issues[$issue].workers[$role].claim end).locator.incarnation') || return 1
  incarnation_pid "$inc"
}
# endpoint_mismatch AGENT_PID checks the agent's environment, read once (read_environ), and
# prints what it found: the first rig endpoint the agent does not carry, or a model credential
# variable it must not carry, and returns 0; nothing, and returns 1, when the environment is clean;
# why it could not be read, and returns 2, when it was not checked. Every agent's key is a key
# command's, never its environment's. Beside ANTHROPIC_API_KEY, Oh My Pi reads
# ANTHROPIC_OAUTH_TOKEN and ANTHROPIC_FOUNDRY_API_KEY, and Claude Code ANTHROPIC_AUTH_TOKEN and
# CLAUDE_CODE_OAUTH_TOKEN.
endpoint_mismatch() {
  local agent=$1 name want
  local -A env=()
  read_environ "$agent" env || return 2
  for name in DISPATCH_URL DISPATCH_TOKEN_FILE ENVOY_URL ENVOY_NATS_URL; do
    case "$name" in
      DISPATCH_URL) want="http://127.0.0.1:$port_dispatch" ;;
      DISPATCH_TOKEN_FILE) want="$state/secrets/dispatch-token" ;;
      ENVOY_URL) want="http://127.0.0.1:$port_listener" ;;
      ENVOY_NATS_URL) want="nats://127.0.0.1:$port_nats" ;;
    esac
    if [ -z "${env[$name]+set}" ] || [ "${env[$name]}" != "$want" ]; then
      printf '%s=%s, want %s\n' "$name" "${env[$name]-<unset>}" "$want"
      return 0
    fi
  done
  for name in ANTHROPIC_API_KEY ANTHROPIC_AUTH_TOKEN ANTHROPIC_OAUTH_TOKEN ANTHROPIC_FOUNDRY_API_KEY CLAUDE_CODE_OAUTH_TOKEN; do
    if [ -n "${env[$name]+set}" ]; then
      printf '%s set, want unset\n' "$name"
      return 0
    fi
  done
  return 1
}
# pane_agent_read PANE_PID sets pane_agent to the pane's agent (agent_descendant), and where the
# pane's tree does not give one, appends why to $evidence/agent-reads-refused.txt, which
# report_agent_reads_refused prints when the wait below runs out.
pane_agent_read() {
  pane_agent=$(agent_descendant "$1") && return 0
  printf '%s pane %s: %s\n' "$(date -u +%FT%T.%3NZ)" "$1" "$pane_agent" >>"$evidence/agent-reads-refused.txt"
  return 1
}
report_agent_reads_refused() {
  note "the last reads of the pane's agent that found none: $(tail -n 3 "$evidence/agent-reads-refused.txt" 2>/dev/null | tr '\n' ';')"
}
# assert_claim_endpoints ISSUE ROLE reads the agent of ROLE's pane and fails where its environment
# names an endpoint outside the rig (endpoint_mismatch). A read of the pane's tree that finds no
# agent is read again for up to 30 s: in an issue pod the read found none about 3 s after the pane
# watcher had checked that same pane's agent, as the implementer's first turn began.
# Each refused read is kept in the evidence, and a wait that runs out names the last ones.
assert_claim_endpoints() {
  local issue=$1 role=$2 pane_pid agent found status=0 hook
  pane_pid=$(claim_pane_pid "$issue" "$role") || fail "$role pane on $issue has no process locator"
  if ! pane_agent_read "$pane_pid"; then
    hook=$timeout_hook
    timeout_hook=report_agent_reads_refused
    until_true 30 "the agent process of the $role pane on $issue (pid $pane_pid), which a read of its tree did not find" pane_agent_read "$pane_pid"
    timeout_hook=$hook
  fi
  agent=$pane_agent
  found=$(endpoint_mismatch "$agent") || status=$?
  case $status in
    0) fail "ABORT: $role pane on $issue (agent pid $agent) has $found" ;;
    2) fail "$role pane on $issue (agent pid $agent) was not checked: $found" ;;
  esac
}
# pane_watcher checks every pane the daemon launches as soon as its agent process exists, before it
# registers and before any turn; a mismatch kills the private tmux server, and the next bounded wait
# aborts naming the pane. An agent whose environment could not be read is not checked: the watcher
# records why in $evidence/pane-endpoints-unchecked.txt, once per incarnation, and reads it again at
# its next poll, so an incarnation never read stays out of pane-endpoints-checked.txt and
# every-launch-endpoint-checked fails naming it.
pane_watcher() {
  local claims inc issue role pane agent found status
  trap - EXIT ERR
  set +e
  while kill -0 "$$" 2>/dev/null; do
    if claims=$("$work/legion" claims list --json --config "$work/legion.yaml" --operator-token-file "$work/operator-token" 2>/dev/null); then
      while IFS=$'\t' read -r inc issue role; do
        grep -qF "$inc " "$evidence/pane-endpoints-checked.txt" 2>/dev/null && continue
        pane=$(incarnation_pid "$inc") || continue
        agent=$(agent_descendant "$pane") || continue
        found=$(endpoint_mismatch "$agent")
        status=$?
        case $status in
          0)
            printf '%s pane on %s (incarnation %s, agent pid %s) has %s\n' "$role" "$issue" "$inc" "$agent" "$found" \
              >"$evidence/pane-endpoint-violation.txt"
            TMUX_TMPDIR="$work/tmux" tmux -L "legion-$ptoken" kill-server >/dev/null 2>&1 || true
            return 0
            ;;
          1)
            printf '%s %s %s %s %s\n' "$inc" "$issue" "$role" "$agent" "$(date -u +%FT%T.%3NZ)" >>"$evidence/pane-endpoints-checked.txt"
            ;;
          *)
            grep -qF "$inc " "$evidence/pane-endpoints-unchecked.txt" 2>/dev/null ||
              printf '%s %s %s %s %s not checked: %s\n' "$inc" "$issue" "$role" "$agent" "$(date -u +%FT%T.%3NZ)" "$found" \
                >>"$evidence/pane-endpoints-unchecked.txt"
            ;;
        esac
      done < <(jq -r '.claims[] | select(.locator != null) | [.locator.incarnation, .issue, .role] | @tsv' <<<"$claims")
    fi
    sleep 0.2
  done
}
unchecked_launches() {
  local inc
  for inc in $(jq -R -r 'fromjson? | select(.msg == "supervise: launched") | .incarnation' "$evidence/logs/daemon.log"); do
    grep -qF "$inc " "$evidence/pane-endpoints-checked.txt" || printf '%s\n' "$inc"
  done
}
no_unchecked_launches() { [ -z "$(unchecked_launches)" ]; }
# report_unchecked_launches notes each launched incarnation the watcher never checked, with why when
# it recorded a reason: every-launch-endpoint-checked's timeout hook.
report_unchecked_launches() {
  local inc why
  for inc in $(unchecked_launches); do
    why=$(grep -m1 -F "$inc " "$evidence/pane-endpoints-unchecked.txt" 2>/dev/null) || why=
    note "incarnation $inc was never endpoint-checked${why:+: ${why#*not checked: }}"
  done
}

# ---- the Claude Code implementer --------------------------------------------------------------
implementer_claim() {
  "$work/legion" claims list --json --config "$work/legion.yaml" --operator-token-file "$work/operator-token" |
    jq -ce --arg token "$(claim_token "$issue" implementer)" '.claims[] | select(.token == $token)'
}
# parent_pid PID prints its parent's, from the stat fields after the comm field's own `) `.
parent_pid() {
  local stat
  stat=$(cat "/proc/$1/stat") || return 1
  read -r -a stat <<<"${stat##*) }"
  printf '%s\n' "${stat[1]}"
}
# claude_pid PANE_PID prints the pane's Claude Code process: the one child of the pane's
# `legion claude-bridge`, which is the shim's child that runs the run's legion, the shim being the
# pane's process's child that runs it (child_running and child_of, lib/process-tree.sh), once that
# child runs Claude Code (claude_ready). bridged then holds its parent to
# `legion claude-bridge -- <the run's claude>`. It prints why and fails when the pane has no such
# process yet, an Oh My Pi pane among them.
claude_pid() {
  local shim bridge child
  shim=$(child_running "$1" "$work/legion") || {
    printf 'pane process %s: %s\n' "$1" "$shim"
    return 1
  }
  bridge=$(child_running "$shim" "$work/legion") || {
    printf 'the shim %s of pane process %s: %s\n' "$shim" "$1" "$bridge"
    return 1
  }
  child=$(child_of "$bridge") || {
    printf 'the bridge %s of pane process %s: %s\n' "$bridge" "$1" "$child"
    return 1
  }
  claude_ready "$child" || {
    printf 'the child %s of the bridge %s does not run Claude Code yet: it runs %s\n' "$child" "$bridge" "$(readlink "/proc/$child/exe" 2>/dev/null || echo nothing)"
    return 1
  }
  bridged "$child" || {
    printf 'process %s, the child of %s, is no claude of the run'\''s legion claude-bridge\n' "$child" "$bridge"
    return 1
  }
  printf '%s\n' "$child"
}
# claude_ready PID: PID, the bridge's child, runs the run's Claude Code itself, $claude_exe by the
# kernel's record, and not the bridge it forked from or any wrapper on the way to it: a wrapper
# script is run by its interpreter, and a chain of them by one interpreter after another, so only
# the program the chain ends in is the agent, and its environment the one the endpoints are read in.
claude_ready() { [ "$(readlink "/proc/$1/exe" 2>/dev/null || :)" = "$claude_exe" ]; }
# claude_argv CLAUDE_PID prints its argv, one argument per line.
claude_argv() { tr '\0' '\n' <"/proc/$1/cmdline"; }
# ancestry PID prints PID and each ancestor above it, one `<pid> <argv>` line each, up to pid 1: what
# a pane's process tree was when a check about it failed.
ancestry() {
  local pid=$1 line
  local -a args
  while [ -n "$pid" ] && [ "$pid" != 0 ] && [ "$pid" != 1 ]; do
    args=()
    process_args "$pid" args || true
    line=${args[*]-}
    line=${line//$'\n'/ }
    printf '     %s %s\n' "$pid" "${line:0:160}"
    pid=$(parent_pid "$pid") || break
  done
}
# bridged CLAUDE_PID: its parent is the run's `legion claude-bridge -- <the run's claude>`, as the
# tmux runtime builds it (claudeInnerCommand): the parent's executable is the run's legion
# (/proc/<pid>/exe, the kernel's record, not the name it was called by), and its arguments, read
# whole (process_args), are `claude-bridge`, `--` and the run's claude, in that order, after the
# executable's own name. No other word of its command line counts, its system prompt included.
bridged() {
  local parent legion
  local -a args
  parent=$(parent_pid "$1") || return 1
  process_args "$parent" args || return 1
  legion=$(realpath -e -- "$work/legion") || return 1
  [ "$(readlink "/proc/$parent/exe")" = "$legion" ] &&
    [ "${args[1]-}" = claude-bridge ] && [ "${args[2]-}" = -- ] && [ "${args[3]-}" = "$claude_bin" ]
}
# argv_has_pair ARGV FLAG VALUE: ARGV (one argument per line) holds FLAG immediately followed by VALUE.
argv_has_pair() { awk -v flag="$2" -v value="$3" 'prev == flag && $0 == value { found = 1 } { prev = $0 } END { exit !found }' <<<"$1"; }
# transcript_since OFFSET prints the transcript's bytes past OFFSET, read from its file on the
# devbox: the tail every predicate of lib/claude-transcript.sh judges.
transcript_since() { tail -c "+$(($1 + 1))" -- "$transcript"; }
# background_pair_started OFFSET BASH AGENT: past OFFSET the transcript holds the two calls the
# background checkpoint asks for — a `Bash` call run in the background whose command names BASH,
# and a subagent call whose input names AGENT. Both are read from the tool calls themselves, never
# from the model's prose, so a turn that only said it had started them does not pass. The subagent
# tool is named by whichever of the two names the pinned Claude Code writes in the transcript: it
# is `Task` in the model's own prompt and `Agent` in the API, and 2.1.310 writes `Agent`
# (measured on a devbox run of this script at head ab49995f, where the launch succeeded and only
# this predicate's name check failed).
background_pair_started() {
  transcript_since "$1" | jq -R -s -e --arg bash "$2" --arg agent "$3" '
    [split("\n")[] | fromjson? | select(.message.content | type == "array") | .message.content[]] as $blocks
    | any($blocks[]; .type == "tool_use" and .name == "Bash" and .input.run_in_background == true
        and ((.input.command // "") | contains($bash)))
      and any($blocks[]; .type == "tool_use" and (.name == "Agent" or .name == "Task")
        and ((.input | tostring) | contains($agent)))' >/dev/null
}
# unprompted_turn: the daemon has the implementer's claim in a turn it handed no task — the turn
# Claude Code starts by itself when a background result lands, which the bridge reports to the
# daemon as agent_start…agent_end like any other. A claim working on a pending delivery is the
# daemon's own task and is not one.
unprompted_turn() { implementer_claim | jq -e '.state == "working" and .pending == null' >/dev/null; }
# phase_task_reached OFFSET: past OFFSET bytes the transcript holds the daemon's task of an
# implementing step, the user entry that opens with `Working copy: ` and names
# `Phase: implementing.`: the task that starts the implementer's second step, which the run's
# instructions.md has it answer with one line and no tool.
phase_task_reached() {
  transcript_since "$1" | jq -R -s -e '
    any(split("\n")[] | fromjson? | objects | select(.type == "user") | .message.content
      | if type == "string" then . else [.[]? | select(.type == "text") | .text] | join("\n") end;
      startswith("Working copy: ") and contains("Phase: implementing."))' >/dev/null
}
# implementer_at_rest: the implementer's claim is idle and holds no task, so the turn the daemon's
# last task started has ended: a claim holds its task (`pending` in `legion claims list`) until that
# turn ends. Idle alone reads true before the task is delivered too.
implementer_at_rest() { implementer_claim | jq -e '.state == "idle" and .pending == null' >/dev/null; }

# ---- the run's own reading of its Claude Code step (scripts/e2e/step-models-check.sh) -----------
# implementer_start_read prints the daemon's read of the implementer's calls at the start of a step
# of its, as `read at <time>, generation <n>, for the step started at <time>`, and fails while the
# daemon's log holds none: the line the workflow logs where a step starts with its agent's launch
# live (keepStartTotals, packages/daemon/internal/workflow/step_models.go). step-models-check.sh
# takes a step only on one such start read of it and one end read (whyNot, lib/step-models-check.ts),
# so the reading below has a Claude Code step to take only once this line is logged. The
# implementer's first step started before its claim launched and has none; its second
# (claude-implementer-second-step) starts with its Claude Code live, and the wait for this line
# there fails a run whose start read never comes by name, not at the reading.
implementer_start_read() {
  jq -R -s -e -r --arg msg "workflow: a step used a read of its agent's calls" --arg claim "$token" '
    [split("\n")[] | fromjson? | objects | select(.msg == $msg and .side == "start" and .kind == "step" and .claim == $claim)]
    | last | select(. != null) | "read at \(.readAt), generation \(.generation), for the step started at \(.startedAt)"' \
    "$evidence/logs/daemon.log"
}
# write_step_models_agents DIR writes DIR/agents.json, the agents file step-models-check.sh reads
# (scripts/e2e/docs/step-models-check.md, and stepModelsAgent in
# packages/daemon/internal/daemon/step_models_live_test.go): a JSON object keyed by claim token,
# each {"harness", "transcript", "setModel"}, for every claim `legion claims list` records with a
# session file. Each transcript is copied into DIR as transcript-<token>.jsonl, which the file names
# relative to DIR. The claims list names no backend, so the harness is read from the role: `claude`
# for the implementer, the one role worker_backends puts on Claude Code (write_legion_config), and
# `omp` for every other. The setModel is read from the run's own settings, never from a record, and
# DIR keeps a copy of each: for the Claude Code claim `anthropic/` and the model its claim
# directory's settings.json names (write_claude_route); for an Oh My Pi claim the default of the
# modelRoles that the run's Oh My Pi profile's config.yml gives every role, which the model route's
# install wrote (lib/install-key-file-model-route.sh, lib/install-model-gateway.sh).
write_step_models_agents() {
  local dir=$1 claims token role file harness model omp_model agents='{}'
  mkdir -p "$dir"
  claims=$(claims_list) || fail "legion claims list failed, so no agents file was written"
  cp -- "$profile_agent/config.yml" "$dir/omp-config.yml" ||
    fail "could not keep a copy of the Oh My Pi profile's settings $profile_agent/config.yml in $dir"
  omp_model=$(bun -e 'const model = Bun.YAML.parse(await Bun.file(process.argv.at(-1)).text())?.modelRoles?.default; if (typeof model !== "string" || model === "") process.exit(1); console.log(model);' "$dir/omp-config.yml") ||
    fail "the Oh My Pi profile's settings $profile_agent/config.yml give no modelRoles.default"
  while IFS=$'\t' read -r token role file; do
    if [ "$role" = implementer ]; then
      harness=claude
      cp -- "$state/claude/$token/settings.json" "$dir/settings-$token.json" ||
        fail "could not keep a copy of the implementer's Claude Code settings $state/claude/$token/settings.json in $dir"
      model=$(jq -er '.model | strings' "$dir/settings-$token.json") ||
        fail "the implementer's Claude Code settings $state/claude/$token/settings.json name no model"
      model=anthropic/$model
    else
      harness=omp
      model=$omp_model
    fi
    cp -- "$file" "$dir/transcript-$token.jsonl" || fail "could not copy the $role claim $token's transcript $file into $dir"
    agents=$(jq -c --arg token "$token" --arg harness "$harness" --arg transcript "transcript-$token.jsonl" --arg model "$model" \
      '. + {($token): {harness: $harness, transcript: $transcript, setModel: $model}}' <<<"$agents")
  done < <(jq -r '.claims[] | select((.sessionFile // "") != "") | [.token, .role, .sessionFile] | @tsv' <<<"$claims")
  jq -e 'any(.[]; .harness == "claude")' <<<"$agents" >/dev/null ||
    fail "legion claims list records no implementer claim with a session file: $(jq -c '[.claims[] | {token, role, sessionFile}]' <<<"$claims")"
  jq . <<<"$agents" >"$dir/agents.json"
  note "the agents file $dir/agents.json: $(jq -r 'to_entries | map("\(.key) \(.value.harness) \(.value.setModel)") | join(", ")' <<<"$agents")"
}

# read_step_models DIR reads the issue's step records as an operator does by hand
# (scripts/e2e/step-models-check.sh, scripts/e2e/docs/step-models-check.md), with DIR/agents.json and the daemon's
# log, twice: as it is, into $evidence/step-models-check.txt, and with --lower-one, its negative
# control, into $evidence/step-models-check-lower-one.txt. Its Dispatch is the run's own, in the
# shape the Go live proofs run the comparator in (handoff_records_live_test.go's cliShell and
# plan_ratings_live_test.go's personsDispatchPATH): a `dispatch` first on its PATH that runs this
# checkout's CLI under bun, the build that matches the scratch Dispatch; DISPATCH_URL the scratch
# Dispatch; and DISPATCH_TOKEN_FILE the run's agent token, which the route of `dispatch steps`
# takes from any caller it authenticates, by file and never in an argv. Nothing else of this
# shell's environment reaches the reading but PATH, with the real binaries first so that its bun is
# no version manager's shim under a home of its own, and the run's mark, so the teardown's sweep
# ends a reading a failure left: its HOME, XDG directories, Envoy configuration (a file never
# written) and Dispatch state are in a directory of the run's work directory, and its session is
# its own, so no Dispatch, token or session of an operator's shell is read. The step fails unless
# the first output holds the comparator's PASS line for the harness claude and the second its FAIL
# line for that harness, since the second's c-real verdict, `c-real: FAIL`, covers every harness
# and an Oh My Pi step's fault alone would make it. The first reading's own c-real verdict
# covers every harness of the agents file and is noted whatever it is, failing nothing: this run
# exists for c-real's Claude Code half. The notes hold both outputs whole.
read_step_models() {
  local dir=$1 reader=$work/step-models-reader plain=$evidence/step-models-check.txt
  local lower=$evidence/step-models-check-lower-one.txt file line plain_status=0 lower_status=0
  local -a reading
  mkdir -p "$reader/bin" "$reader/home"
  chmod 0700 "$reader"
  printf '#!/bin/sh\nexec bun %s "$@"\n' "$(single_quoted "$root/packages/envoy-client/bin/dispatch.ts")" >"$reader/bin/dispatch"
  chmod 0700 "$reader/bin/dispatch"
  reading=(timeout 600 env -i PATH="$reader/bin:$realbin:$rig_path" HOME="$reader/home" TMPDIR="$reader"
    XDG_CONFIG_HOME="$reader/config" XDG_STATE_HOME="$reader/state" XDG_CACHE_HOME="$reader/cache"
    ENVOY_CONFIG_FILE="$reader/envoy.json" DISPATCH_STATE_DIR="$reader/dispatch-state" DISPATCH_HOST=omp
    DISPATCH_SESSION_ID="ses_step_models_$ptoken" DISPATCH_URL="$dispatch_base" DISPATCH_TOKEN_FILE="$work/dispatch-token"
    LEGION_E2E_RUN="$LEGION_E2E_RUN"
    bash "$root/scripts/e2e/step-models-check.sh" --issue "$issue" --daemon-log "$evidence/logs/daemon.log" --agents "$dir/agents.json")
  "${reading[@]}" >"$plain" 2>&1 || plain_status=$?
  "${reading[@]}" --lower-one >"$lower" 2>&1 || lower_status=$?
  for file in "$plain" "$lower"; do
    while IFS= read -r line; do note "${file##*/}: $line"; done <"$file"
  done
  note "step-models-check.sh exited $plain_status, its last two lines $(tail -n 2 "$plain" | tr '\n' ';' | sed 's/;$//') (c-real over every harness of the agents file; the run holds the harness claude alone to it), and with --lower-one exited $lower_status, its last two lines $(tail -n 2 "$lower" | tr '\n' ';' | sed 's/;$//')"
  grep -q '^PASS: c-real: harness claude: ' "$plain" ||
    fail "step-models-check.sh printed no 'PASS: c-real: harness claude: …' line (exit $plain_status; $plain)"
  grep -q '^FAIL: c-real: harness claude: ' "$lower" ||
    fail "step-models-check.sh --lower-one, its negative control, printed no 'FAIL: c-real: harness claude: …' line (exit $lower_status; $lower)"
}

begin prerequisites
# What drop_role_environment took out of a Legion role's environment, by name alone.
[ "${#role_environment_dropped[@]}" = 0 ] ||
  note "a Legion role's environment (LEGION_ROLE was set): the run dropped ${#role_environment_dropped[@]} variables of the role's own Oh My Pi session and profile, Envoy, Dispatch, GitHub routing and Legion role: ${role_environment_dropped[*]}"
# The GitHub route and its App inputs (read_role_apps), read before the rest of the inputs.
read_role_apps
model_route=${LEGION_E2E_MODEL_ROUTE:-}
case "$model_route" in
gateway | key-file) ;;
*) fail "LEGION_E2E_MODEL_ROUTE must be gateway or key-file, not '$model_route'" ;;
esac
# The endpoint the key files' keys are for (lib/model-endpoint.sh), Anthropic's own when unset.
model_base_url=${LEGION_E2E_MODEL_BASE_URL:-}
if [ -n "$model_base_url" ] && why=$(model_base_url_refusal "$model_base_url") && [ -n "$why" ]; then
  fail "LEGION_E2E_MODEL_BASE_URL $why: name the model endpoint's base URL, or leave it unset for Anthropic's own"
fi
# The Claude Code pane's own key file. Under the key-file route the Oh My Pi agents read a key
# file too, so one file can serve both halves: whichever of the two variables is set serves both,
# and naming both puts the Claude pane on LEGION_E2E_CLAUDE_KEY_FILE and the agents on
# LEGION_E2E_ANTHROPIC_KEY_FILE. Both paths are in the notes, so a split is visible.
key_file_var=LEGION_E2E_CLAUDE_KEY_FILE
key_file=${LEGION_E2E_CLAUDE_KEY_FILE:-}
if [ -z "$key_file" ] && [ "$model_route" = key-file ]; then
  key_file_var=LEGION_E2E_ANTHROPIC_KEY_FILE
  key_file=${LEGION_E2E_ANTHROPIC_KEY_FILE:-}
  [ -n "$key_file" ] ||
    fail "LEGION_E2E_CLAUDE_KEY_FILE and LEGION_E2E_ANTHROPIC_KEY_FILE are both unset: under LEGION_E2E_MODEL_ROUTE=key-file one file holding the Anthropic API key serves the Claude Code implementer and the Oh My Pi agents"
fi
[ -n "$key_file" ] ||
  fail "LEGION_E2E_CLAUDE_KEY_FILE is unset: name a file holding the Anthropic API key the Claude Code implementer reaches its model with"
[ -f "$key_file" ] && [ -r "$key_file" ] || fail "$key_file_var names $key_file, which is not a readable file"
agent_key_file=$key_file
if [ "$model_route" = key-file ]; then
  agent_key_file=${LEGION_E2E_ANTHROPIC_KEY_FILE:-$key_file}
  [ -f "$agent_key_file" ] && [ -r "$agent_key_file" ] ||
    fail "LEGION_E2E_ANTHROPIC_KEY_FILE names $agent_key_file, which is not a readable file"
fi
refuse_leftovers legion-e2ecc
for tool in go jq curl python3 tmux bun mise gh jj; do command -v "$tool" >/dev/null || fail "$tool is required"; done
# docker and claude each have a second way, which needs tools of its own (start_postgres,
# start_nats, db_value, resolve_claude_code).
if ! command -v docker >/dev/null; then
  command -v legion-testpg >/dev/null ||
    fail "neither docker nor legion-testpg is on PATH: the rig's Postgres and NATS are docker containers, or, with no docker, a cluster of legion-testpg's and a go run of nats-server"
  command -v psql >/dev/null || fail "psql is required with no docker: it creates the dispatch database on legion-testpg's cluster and reads the daemon's database there"
fi
command -v claude >/dev/null || command -v npm >/dev/null ||
  fail "neither claude nor npm is on PATH: with no claude the run installs the Claude Code $claude_code_pin pins with npm ci"
command -v agent-secrets >/dev/null || fail "agent-secrets, the secrets broker's client every role's token_command runs, is required"
[ "$model_route" != gateway ] || command -v hawk-token >/dev/null || fail "hawk-token is required under LEGION_E2E_MODEL_ROUTE=gateway"
(umask 077 && tr -d '[:space:]' <"$key_file" >"$work/claude-model-key")
[ -s "$work/claude-model-key" ] || fail "$key_file_var ($key_file) holds no key"
# The key's preflight: the model endpoint lists its models to a key it accepts, and a named one is
# held to more (lib/model-endpoint.sh). The header goes by file, so the key is in no argv.
model_key_preflight "$model_base_url" "$work/claude-model-key" "$work/claude-key-header" "$key_file_var ($key_file)"
note "the Claude Code implementer's key from $key_file: ${model_base_url:-Anthropic} accepts it"
# The agents' own key file, when it is another, is held to the same before any pane reads it.
if [ -n "$model_base_url" ] && [ "$agent_key_file" != "$key_file" ]; then
  (umask 077 && tr -d '[:space:]' <"$agent_key_file" >"$work/agent-model-key")
  [ -s "$work/agent-model-key" ] || fail "LEGION_E2E_ANTHROPIC_KEY_FILE ($agent_key_file) holds no key"
  model_key_preflight "$model_base_url" "$work/agent-model-key" "$work/agent-key-header" "LEGION_E2E_ANTHROPIC_KEY_FILE ($agent_key_file)"
  rm -f "$work/agent-model-key"
  note "the Oh My Pi agents' key from $agent_key_file: $model_base_url accepts it"
fi
# Legion's role Apps proved against GitHub before the run writes anything (lib/github-apps.sh);
# legion.yaml's github_apps is the block proved. On the key route the review App's key command runs
# once, here, in this shell's own environment, into $work/app-key, which the daemon reads the key
# from and cleanup removes; the proxy route has no key (write_role_apps).
write_role_apps
# The Bun on PATH must be the release the repository's .bun-version pins, the file
# packages/claude-envoy/scripts/build.ts reads: the rig builds the run's claude-envoy with it, and
# that build refuses any other (assertPinnedBun, LEGION-568). Checked here, before the first bun this
# run starts (lib/app-logins.ts, just below), so a devbox whose version manager defaults to another
# release is refused by name rather than at the build line in the rig. After write_github_apps, so
# the App inputs' own checks above run whatever the Bun.
bun_pin=$(tr -d '[:space:]' <"$root/.bun-version")
bun_running=$(bun --version 2>/dev/null | tr -d '[:space:]') || bun_running=
[ "$bun_running" = "$bun_pin" ] ||
  fail "refusing to run under Bun ${bun_running:-<no version>}: .bun-version pins $bun_pin, and the run builds claude-envoy with packages/claude-envoy/scripts/build.ts, whose bundler output depends on the exact Bun build (LEGION-568). Put the pinned Bun first on PATH ($(command -v bun) is the one found)"
read_app_logins
# The daemon and every pane run with HOME moved to the run's own (make_omp_home), which hides mise's
# global config from the box's own gh, jj, tmux and bun shims: a pane's jj shim hands the call back
# to itself (exit 127), and the pane's MCP server finds no bun. So the real binaries mise resolves
# here, or where it pins none, as in a Legion issue pod, the first of each on PATH that is the
# program itself, past the pod's wrapper scripts, come first on the daemon's PATH, which every pane
# inherits (lib/rig.sh, real_bin_path), and LEGION_BUN_PATH names the real bun. The real tmux is
# among them because the tmux runtime runs tmux with the pane allow-list alone, where a shimmed
# tmux finds the operator's mise config untrusted.
realbin=$(real_bin_path "$work/realbin" gh jj tmux bun)
route_proof_human_gh
require_proof_human
note_github_route
gh repo view "$repo" --json name >/dev/null || fail "the driver's gh, the proof human's, cannot read $repo"
# The Claude Code the run runs, installed only once the refusals above, which download nothing,
# have passed (resolve_claude_code).
resolve_claude_code
# The program the run's Claude Code runs: claude_bin when it is the program itself, and otherwise,
# for a wrapper such as a devbox's dotfiles claude, the first claude on PATH that is (first_native,
# lib/process-tree.sh), the one that wrapper hands the call to. claude_ready knows the agent by it;
# a pane whose wrapper ends in another program shows no agent and fails its check by name.
claude_exe=$(native_program "$claude_bin") || claude_exe=$(first_native claude) ||
  fail "Claude Code: $claude_bin is a wrapper, and $claude_exe"
note "Claude Code: $claude_bin ($("$claude_bin" --version)); bun: $(readlink "$realbin/bun")"
mkdir -p "$state" "$work/xdg" "$work/tmux"
chmod 0700 "$state" "$work/xdg" "$work/tmux"
make_omp_home "$omp_home"
case "$model_route" in
gateway)
  key_command=$(bash "$root/scripts/e2e/lib/install-model-gateway.sh" --profile "$profile" --home "$omp_home" --dest "$evidence/model-gateway" --cache-dir "$work/model-gateway-cache") ||
    fail "the Oh My Pi agents' model route through the Hawk model gateway could not be installed (the reason is above)"
  ;;
key-file)
  key_command=$(bash "$root/scripts/e2e/lib/install-key-file-model-route.sh" --profile "$profile" --home "$omp_home" --dest "$evidence/model-gateway" --key-dir "$work/model-gateway-key" --key-file "$agent_key_file" --base-url "${model_base_url:-$anthropic_base_url}") ||
    fail "the Oh My Pi agents' model route through the key file could not be installed (the reason is above)"
  ;;
esac
note "the Oh My Pi agents' model route ($model_route): keyed by $key_command$([ "$model_route" = key-file ] && printf ', from %s, calling %s' "$agent_key_file" "${model_base_url:-$anthropic_base_url}")"
export XDG_STATE_HOME="$work/xdg"
export TMUX_TMPDIR="$work/tmux"
pass

begin rig
(umask 077 && head -c 24 /dev/urandom | od -An -tx1 | tr -d ' \n' >"$work/envoy-token" &&
  printf 'Authorization: Bearer %s\n' "$(cat "$work/envoy-token")" >"$work/envoy-auth-header" &&
  head -c 24 /dev/urandom | od -An -tx1 | tr -d ' \n' >"$work/dispatch-token" &&
  printf 'Authorization: Bearer %s\n' "$(cat "$work/dispatch-token")" >"$work/dispatch-auth-header" &&
  printf 'X-Dispatch-User: %s\n' "$proof_human_user" >"$work/dispatch-human-header" &&
  head -c 24 /dev/urandom | od -An -tx1 | tr -d ' \n' >"$work/operator-token" &&
  head -c 24 /dev/urandom | od -An -tx1 | tr -d ' \n' >"$work/postgres-password")
chmod 0600 "$work"/*token "$work"/*-header "$work/postgres-password"
(cd "$root/packages/daemon" && go build -o "$work/legion" ./cmd/legion)
(cd "$root/packages/envoy" && go build -o "$work/envoy-listener" ./cmd/listener && go build -o "$work/envoy-dispatch" ./cmd/dispatch)
built=$(bash "$root/scripts/e2e/lib/built-from.sh" "$root" "$work/legion" "$work/envoy-listener" "$work/envoy-dispatch") || fail "lib/built-from.sh could not say what the run built"
while IFS= read -r line; do note "$line"; done <<<"$built"
start_postgres
start_nats
note "Postgres: $rig_postgres, on 127.0.0.1:$port_pg; NATS: $rig_nats, on 127.0.0.1:$port_nats"
dispatch_identity_start
start_listener
start_dispatch
dispatch_human POST projects "$(jq -cn --arg key "$project" --arg name "Claude backend proof $project" '{key:$key,name:$name}')" >/dev/null
dispatch_human PUT "projects/$project/default-repository" "$(jq -cn --arg repo "$repo" '{repo:$repo}')" >/dev/null
(cd "$root" && bun install --frozen-lockfile >/dev/null)
# The claude-envoy plugin the panes load, built from this checkout outside it: a pull request's tree
# carries no fresh dist/ or legion/ (packages/claude-envoy/scripts/build.ts --out).
bun "$root/packages/claude-envoy/scripts/build.ts" --out "$work/claude-envoy" >/dev/null
# A Legion issue pod has no build of .omp-pin and runs its own Oh My Pi, LEGION_OMP_PATH, in every
# pane (resolve_omp), so the plugins are installed with that binary too, run as the daemon runs it:
# with the pin, install-plugin-profile.sh would download its build here to run twice.
plugin_omp=()
[ -z "${LEGION_OMP_PATH:-}" ] || plugin_omp=(--omp-path "$LEGION_OMP_PATH")
envoy_manifest=$(bash "$root/scripts/e2e/lib/install-plugin-profile.sh" --package pi-envoy --profile "$profile" --home "$omp_home" --dest "$work/pi-envoy" "${plugin_omp[@]}")
manifest=$(bash "$root/scripts/e2e/lib/install-plugin-profile.sh" --package pi-legion --profile "$profile" --home "$omp_home" --dest "$work/pi-legion" "${plugin_omp[@]}")
pin=$(<"$root/.omp-pin")
resolve_omp
# The program every Oh My Pi pane runs: the daemon starts from this environment, so LEGION_OMP_PATH
# outranks the invocation when it is set (omp_program, lib/process-tree.sh). agent_descendant knows
# a pane's Oh My Pi by it.
omp_exe=$(omp_program "$pin") || fail "the Oh My Pi the daemon would run for $pin is not one the kernel runs: $omp_exe"
cat >"$work/instructions.md" <<'EOF'
# Claude Code backend proof instructions

This is a throwaway workflow proof. A tree's root architect starts its tree from the task its
start carries and the daemon's `catch-up` notice, as its role says: it writes the spec in the
issue's own primary document and registers the gate, then waits. It gives Legion no plan: it calls
no `register_plan`, so the issue runs the project's default steps, which this proof walks from its
planner on. Apart from that, do not act until a human Dispatch message targeted
at your own session gives the next exact proof operation; it arrives in your session as a message to
you. Any other notice is not an instruction. Follow your instruction precisely, use the Go-daemon
Legion tools and handoffs, and do not create work outside the issue's smoke branch.

The task that starts your phase (its first line `Working copy: …`, then on the next line
`Continue … Phase: <phase>.`) is such a notice too: in this proof it
is never your instruction. Answer it with one line of plain prose saying you are standing by for
the proof's instruction, call no tool, and do not do the phase's work or call `handoff_complete`
until a Dispatch message from the proof asks you to. A reminder that your phase is still open is
answered the same way, with one line and no tool, until that message comes.
EOF
start_daemon
note "project $project, profile $profile, plugins $(jq -r '.name + "@" + .version' "$envoy_manifest") and $(jq -r '.name + "@" + .version' "$manifest"), NATS/Dispatch/daemon ports $port_nats/$port_dispatch/$port_daemon"
# The watcher leads a process group of its own, as start_process starts each service (lib/rig.sh):
# the teardown stops it with stop_tree, which stops it with SIGSTOP first, and a stopped member of
# this shell's own group has the kernel hang up every member of that group once the group is
# orphaned. Its stdin is /dev/null, which monitor mode would otherwise not give it.
set -m
pane_watcher </dev/null &
watcher_pid=$!
set +m
pass

begin admission
issue=$(new_issue "Claude Code implementer proof")
write_claude_route
set_status "$issue" todo
until_true 180 "$issue to be admitted" sh -c \
  "'$work/legion' state --json --config '$work/legion.yaml' | jq -e --arg issue '$issue' '.admission.active == [\$issue]' >/dev/null"
pass

begin architect-registers-the-gate
architect_registers_gate "$issue" "the proof's"
wait_for_phase "$issue" planning
wait_for_worker "$issue" planner
note "the design gate is off: the architect's registration started planning"
pass

begin planner-handoff
send_agent "$issue" planner "Claude backend proof planning operation: write the required plan handoff for the one-file smoke change, then call the legion tool's handoff_complete with a concise summary. Do not start another role."
wait_for_phase "$issue" implementing
assert_handoff_record "$issue" planner planning 0
pass

begin claude-implementer-registers
wait_for_worker "$issue" implementer
token=$(claim_token "$issue" implementer)
claim=$(implementer_claim) || fail "no implementer claim $token in legion claims list"
session=$(jq -r .session <<<"$claim")
transcript=$(jq -r .sessionFile <<<"$claim")
pane=$(jq -r .locator.tmux.pane <<<"$claim")
generation=$(jq -r .generation <<<"$claim")
case "$transcript" in
  "$state/claude/$token/projects/"*"/$session.jsonl") ;;
  *) fail "the implementer registered session file $transcript, want $state/claude/$token/projects/<cwd>/$session.jsonl" ;;
esac
[ -s "$transcript" ] || fail "the implementer's transcript $transcript is missing or empty"
pane_pid=$(claim_pane_pid "$issue" implementer)
cc=$(claude_pid "$pane_pid") || fail "the implementer pane (pid $pane_pid) runs no Claude Code"
argv=$(claude_argv "$cc")
argv_has_pair "$argv" --session-id "$session" || fail "the implementer's claude was not started with --session-id $session: $(tr '\n' ' ' <<<"$argv" | cut -c1-300)"
bridged "$cc" || fail "the implementer's claude (pid $cc) is not a child of legion claude-bridge; the pane's processes above it:"$'\n'"$(ancestry "$cc")"
note "implementer claim $token: generation $generation, pane $pane, Claude Code session $session, transcript $transcript; its claude's argv is $(wc -c <"/proc/$cc/cmdline") bytes"
pass

# The endless phase reminder on the Claude Code backend (INFRA-220). The implementer holds its phase
# and has not completed it, so a turn of its that ends settles the pane's `Stop` hook: the `legion`
# MCP server answers `{"decision":"block","reason":<the reminder>}` (legion_phase_hook, whose hook
# entries are legion/hooks/hooks.json in the run's own build of the plugin, $work/claude-envoy), and
# Claude Code carries that reason into the session as `Stop hook feedback` and one more turn of the
# same session. The instruction is
# what makes the turn settle that way: it arrives as a delivery, which puts the run of reminders back
# at zero, so the reminder this settle earns is the hook's own continuation rather than a later
# timer's; it forbids the `legion` tool, so the phase is still open when the turn ends; and it
# forbids a WAITING line, which would buy a quiet wait in place of the block. The run moves no
# LEGION_STALL_* number: every wait of this step is on that first reminder, which the machine hands
# back to the hook as the turn settles. The reminded turn's own settle earns the stall's second
# reminder, which the server arms on the default five-minute timer instead; the next step's
# instruction arrives well inside that, and were it not to, that reminder is the behaviour under
# test and the worker answers it as it answered this one.
begin stop-hook-reminds-the-open-phase
stall_offset=$(stat -c %s "$transcript")
send_agent "$issue" implementer "Claude backend proof stall operation: reply with one line of plain prose saying you are standing by for your implementation instruction, and end your turn there. Change nothing, do not call the legion tool in this turn, call no other tool either, and do not begin any line with WAITING. Legion will then remind you that your phase is not complete: answer that reminder with one more line of plain prose saying the proof will instruct you next, under these same rules — no legion tool, no other tool, no WAITING line."
timeout_hook=report_stall_entries
until_true 600 "the implementer's turn to end with its phase open and the reminder to reach it as Stop hook feedback" \
  reminded_or_completed "$stall_offset"
stop_hook_reminded "$stall_offset" ||
  fail "the implementer completed its phase (handoff $(implementer_handoff)) before the proof's stall instruction left it a turn ending with the phase open: it did the work of the task that started its phase, against the proof's instructions, so there was no open phase for the Stop hook to remind"
until_true 300 "the blocked turn to be continued in the same session" reminded_turn_continued "$stall_offset"
timeout_hook=
until_true 300 "the reminded implementer's turn to end" issue_worker_state "$issue" implementer idle
note "the implementer ended a turn with implementing still open: Claude Code carried its Stop hook's block back as Stop hook feedback naming \"$stall_reminder_needle\", and took one more turn on it"
pass

begin claude-implementer-handoff
marker="claude-proof-marker-$ptoken-$RANDOM$RANDOM"
send_agent "$issue" implementer "Claude backend proof implementation operation ($marker): make the smallest one-file change this issue's spec describes in your $repo workspace, commit it on legion/$issue, push the branch to origin, write the required implementation handoff with dispatch handoff-write, open a pull request from legion/$issue to the repository's default branch, then call the legion tool's handoff_complete with a concise summary. Do not merge."
assert_implementer_handoff 900
until_true 300 "the implementer's turn to end" issue_worker_state "$issue" implementer idle
note "handoff_complete through mcp__legion__legion named the implementer's Dispatch handoff record, written under its Claude Code session $session, and its pushed commit $commit on $repo, which changes nothing under .legion/, with one pull request open on legion/$issue"
pass

# Background work on the Claude Code backend. The runtime sets no
# CLAUDE_CODE_DISABLE_BACKGROUND_TASKS on a Claude Code pane — only CLAUDE_CODE_DISABLE_CRON, the
# one feature that would start a turn no task of the daemon's asked for and nothing would read —
# so a role can start work that outlives the turn that started it, and a result that lands after
# that turn wakes Claude Code into a turn of its own. The bridge reports that turn to the daemon
# as agent_start…agent_end like any other, and the daemon, which handed it no task, sees a claim
# working on no delivery. The implementer's phase is complete by here, so these turns are its own
# and no phase waits on them; its Stop hook is quiet for the same reason, which keeps the reminder
# this proof measured in stop-hook-reminds-the-open-phase out of the way.
begin claude-background-tasks
cc=$(claude_pid "$(claim_pane_pid "$issue" implementer)") || fail "the implementer pane runs no Claude Code"
declare -A background_env=()
# read_environ fills the array in this shell, so it is called directly: a command substitution's
# subshell would print its reason and drop the array. A read that fails prints why on this run's
# own output, which the fail line below points at.
read_environ "$cc" background_env ||
  fail "the implementer's Claude Code (pid $cc) environment was not read; its reason is the line above"
[ -z "${background_env[CLAUDE_CODE_DISABLE_BACKGROUND_TASKS]+set}" ] ||
  fail "the implementer's Claude Code (pid $cc) carries CLAUDE_CODE_DISABLE_BACKGROUND_TASKS=${background_env[CLAUDE_CODE_DISABLE_BACKGROUND_TASKS]}, want it unset: the runtime sets it no more, and an operator that wants it off sets it itself"
[ "${background_env[CLAUDE_CODE_DISABLE_CRON]-}" = 1 ] ||
  fail "the implementer's Claude Code (pid $cc) has CLAUDE_CODE_DISABLE_CRON=${background_env[CLAUDE_CODE_DISABLE_CRON]-<unset>}, want 1: scheduled prompts stay off"
note "the implementer's Claude Code (pid $cc) sets no CLAUDE_CODE_DISABLE_BACKGROUND_TASKS and keeps CLAUDE_CODE_DISABLE_CRON=1"
bash_marker="claude-background-bash-$ptoken-$RANDOM$RANDOM"
agent_marker="claude-background-agent-$ptoken-$RANDOM$RANDOM"
background_file="$work/claude-background-$ptoken.txt"
rm -f -- "$background_file"
background_offset=$(stat -c %s "$transcript")
send_agent "$issue" implementer "Claude backend proof background operation: start two pieces of work that outlive this turn and then end the turn at once. (1) With the Bash tool and run_in_background true, run exactly: /usr/bin/sleep 90 && printf '%s\\n' $bash_marker > $background_file && echo $bash_marker. (2) With your subagent tool, whichever of Task and Agent this build gives you, and run_in_background true, dispatch a subagent whose whole instruction is: sleep 90 seconds, then answer with the single word $agent_marker. Then end your turn with one line of plain prose saying both are running. Do not wait for either result in this turn, change no file of the repository, and call the legion tool in no turn of this operation. When the bash job's result reaches you, reply with one line BASH-RESULT $bash_marker and nothing else; when the subagent's result reaches you, reply with one line AGENT-RESULT $agent_marker and nothing else. Write neither of those two lines before the result it names has reached you."
until_true 600 "the implementer to start the background bash job and the background subagent" \
  background_pair_started "$background_offset" "$bash_marker" "$agent_marker"
until_true 300 "the implementer's turn to end while that work runs on" issue_worker_state "$issue" implementer idle
[ ! -e "$background_file" ] ||
  fail "$background_file exists while the turn that started the job has only just ended: the job must still be sleeping, or it proves nothing of a result that outlives its turn"
turn_ended_offset=$(stat -c %s "$transcript")
note "the implementer started a background Bash job and a background subagent and ended its turn with both still running; $background_file is not written yet"
# The turn each result starts is the daemon's own reading of it: a claim working on no delivery,
# which only an agent_start the bridge sent for a turn the daemon never prompted can make.
until_true 600 "a turn the daemon handed no task, which the first background result started" unprompted_turn
note "the daemon has the implementer working on no delivery of its own: the turn a background result started, reported by the bridge as agent_start…agent_end"
until_true 900 "the bash job's result to reach the implementer in a turn of its own" \
  resumed_reply_names "$turn_ended_offset" "BASH-RESULT $bash_marker"
until_true 900 "the subagent's result to reach the implementer in a turn of its own" \
  resumed_reply_names "$turn_ended_offset" "AGENT-RESULT $agent_marker"
[ -s "$background_file" ] || fail "the background bash job never wrote $background_file"
grep -Fq -- "$bash_marker" "$background_file" ||
  fail "$background_file does not carry $bash_marker: $(head -c 200 -- "$background_file")"
until_true 300 "the implementer's last background turn to end" issue_worker_state "$issue" implementer idle
note "both results reached the implementer in turns of their own, after the turn that started them had ended, and the bash job wrote $background_file"
pass

begin kill-resumes-the-same-claude-session
size=$(stat -c %s "$transcript")
prefix=$(head -c "$size" "$transcript" | sha256sum)
turns=$(jq -R -s '[split("\n")[] | fromjson? | select(.type == "user" or .type == "assistant")] | length' "$transcript")
tmux -L "legion-$ptoken" kill-pane -t "$pane"
until_true 300 "the implementer to relaunch after its pane was killed" sh -c \
  "'$work/legion' claims list --json --config '$work/legion.yaml' --operator-token-file '$work/operator-token' |
    jq -e --arg token '$token' --argjson gen '$generation' '.claims[] | select(.token == \$token) | .generation > \$gen' >/dev/null"
until_true 300 "the relaunched implementer to register" issue_worker_live "$issue" implementer "$pane"
claim=$(implementer_claim)
[ "$(jq -r .session <<<"$claim")" = "$session" ] || fail "the relaunch registered session $(jq -r .session <<<"$claim"), want $session"
[ "$(jq -r .sessionFile <<<"$claim")" = "$transcript" ] || fail "the relaunch registered session file $(jq -r .sessionFile <<<"$claim"), want $transcript"
cc=$(claude_pid "$(claim_pane_pid "$issue" implementer)") || fail "the relaunched implementer pane runs no Claude Code"
argv=$(claude_argv "$cc")
argv_has_pair "$argv" --resume "$session" || fail "the relaunched claude was not started with --resume $session: $(tr '\n' ' ' <<<"$argv" | cut -c1-300)"
[ "$(head -c "$size" "$transcript" | sha256sum)" = "$prefix" ] || fail "the transcript's first $size bytes changed across the relaunch"
send_agent "$issue" implementer "Claude backend proof after a relaunch: reply with one line starting WAITING that quotes the proof marker your implementation instruction in this session carried. Change nothing and call no tool."
until_true 600 "the resumed implementer to quote its first instruction's marker" resumed_reply_names "$size" "$marker"
note "killed pane $pane (generation $generation): generation $(jq -r .generation <<<"$claim") runs claude --resume $session; the transcript kept its $turns earlier turns ($size bytes unchanged) and the resumed session quoted $marker"
pass

# The implementer's second step, the one step-models-c-real judges. The comparator takes a step
# only on one read of its agent's calls at its start and one at its end, and the daemon reads at a
# step's start only an agent whose launch is live then (keepStartTotals,
# packages/daemon/internal/workflow/step_models.go): the implementer's first step started before
# its claim launched, so it has no start read. A tester's verdict fail sends the issue back from
# testing for another step of the same implementer, as the Go live proof gets its steps
# (serveStandins, packages/daemon/internal/daemon/step_models_live_test.go), and here that step
# starts with the implementer's Claude Code live in its relaunched pane. The Oh My Pi tester the
# daemon started at the implementer's handoff is waited for here, where the run first instructs it.
# Its fail names the one correction the spec permits, a line appended to the pull request's one
# file (smoke_spec, lib/workflow.sh), and is no review round: the round stays 0.
begin claude-implementer-second-step
wait_for_worker "$issue" tester
pr_number=$(timeout 60 gh -R "$repo" pr list --state open --head "legion/$issue" --json number --jq '.[0].number // empty') ||
  fail "could not list the open pull requests on $repo branch legion/$issue"
[ -n "$pr_number" ] || fail "$repo has no pull request open on legion/$issue for the tester to fail"
smoke_file=$(timeout 60 gh api --paginate "repos/$repo/pulls/$pr_number/files" --jq '.[].filename') ||
  fail "could not list the files $repo#$pr_number changes"
if [ -z "$smoke_file" ] || [ "$(wc -l <<<"$smoke_file")" != 1 ]; then
  fail "$repo#$pr_number changes the files '$(tr '\n' ' ' <<<"$smoke_file")', want the spec's one file"
fi
correction="claude-proof-correction-$ptoken-$RANDOM$RANDOM"
task_offset=$(stat -c %s "$transcript")
send_agent "$issue" tester "Claude backend proof test operation: inspect the implementer's one-file change to $smoke_file on pull request #$pr_number, then fail it with one correction. Record the required test handoff with verdict fail, naming as its one correction: append the line \`$correction\` to the end of $smoke_file, below the lines already there, and change nothing else. The spec permits one more line in that file, so this correction is in scope. Then call the legion tool's handoff_complete with verdict fail and no return_to. Change no file yourself, and do not start another role."
wait_for_phase "$issue" implementing 1200
assert_handoff_record "$issue" tester testing 0
verdict=$(db_value "select verdict from phases where issue = '$issue' and role = 'tester'")
[ "$verdict" = fail ] || fail "the tester's completion moved $issue back to implementing with the verdict '$verdict', want fail"
until_true 120 "the daemon's read of the implementer's calls at its second step's start, its Claude Code live" implementer_start_read
start_read=$(implementer_start_read)
# The step's task reaches the implementer, which answers it with one line and no tool
# (instructions.md); the correction is sent once that turn has ended.
until_true 120 "the second step's task to reach the implementer's Claude Code session" phase_task_reached "$task_offset"
until_true 300 "the implementer's answer to that task to end" implementer_at_rest
# The completion ends the step, and the daemon reads the implementer's calls then (the end read).
# Claude Code answers the tool's result with one more response, and step-models-check.sh refuses a
# step one of whose reads has a response ending within 2 s on either side of it (NEAR and gapsOf,
# lib/step-models-check.ts), past the one that holds the completion call. In an issue pod a closing
# reply of one line ended 1.310 s after the end read, and one of about 200 words 1.989 s after it.
# So the instruction asks for a closing reply of about 800 words, which ends well past that margin,
# as the Go live proof's stand-ins wait 3 s before each answer (stepModelsAnswerDelay,
# packages/daemon/internal/daemon/step_models_live_test.go).
send_agent "$issue" implementer "Claude backend proof correction operation: the tester failed your change and names one correction: append the line \`$correction\` to the end of $smoke_file in your $repo workspace, below the lines already there, and change nothing else. Commit it on legion/$issue, push the branch to origin, which updates the existing pull request #$pr_number, write the required implementation handoff with dispatch handoff-write, then call the legion tool's handoff_complete with a concise summary: a push alone does not complete the phase. Do not merge. Once handoff_complete answers, call no other tool, and end your turn with a plain-prose reply of about 800 words that says what the correction changed, how you checked it, and what the legion tool answered."
# The correction runs the implementer's whole loop (the edit, the push, the handoff record, the
# completion), as a Stage 3 correction round does: 1200 s.
wait_for_phase "$issue" testing 1200
assert_handoff_record "$issue" implementer implementing 0
second_commit=$(implementer_handoff)
[ -n "$second_commit" ] && [ "$second_commit" != "$commit" ] ||
  fail "the implementer's second completion reported the commit '$second_commit', want a new one past its first, $commit"
tip=$(timeout 60 gh api "repos/$repo/git/ref/heads/legion/$issue" --jq .object.sha) ||
  fail "could not read the tip of $repo branch legion/$issue"
[ "$tip" = "$second_commit" ] ||
  fail "$repo branch legion/$issue is at $tip, want the commit the implementer's second completion reported, $second_commit"
last_line=$(timeout 60 gh api "repos/$repo/contents/$smoke_file?ref=$tip" --jq .content | base64 -d | tail -n 1) ||
  fail "could not read $smoke_file at $tip on $repo"
[ "$last_line" = "$correction" ] ||
  fail "$smoke_file at $tip, the tip of $repo branch legion/$issue, ends with the line '$last_line', want the tester's correction $correction"
until_true 300 "the implementer's turn to end" issue_worker_state "$issue" implementer idle
note "the tester's verdict $verdict sent $issue back to implementing at review round 0; the daemon's start read of the implementer's second step: $start_read; the implementer pushed the correction to $repo#$pr_number as $second_commit, the tip of legion/$issue, whose $smoke_file now ends with $correction"
pass

begin every-launch-endpoint-checked
timeout_hook=report_unchecked_launches
until_true 60 "every launched pane to be endpoint-checked" no_unchecked_launches
note "$(wc -l <"$evidence/pane-endpoints-checked.txt") launched panes endpoint-checked before registration"
pass

begin step-models-c-real
timeout_hook=
write_step_models_agents "$evidence/step-models"
read_step_models "$evidence/step-models"
pass

ok=1
echo "claude backend e2e: PASS"
