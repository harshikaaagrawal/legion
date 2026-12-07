#!/usr/bin/env bash
# docs/site/media/broker/rig.sh
#
# The secrets broker's demo rig: every surface the broker's screenshots and walkthrough show,
# running on one machine on example data. It starts
#
#   - the broker (packages/envoy/cmd/cipherd) on the memory store (BROKER_SECRETS_STORE=memory, the
#     development store, read from a JSON file), holding one secret, DEMO_API_KEY, owned by
#     alice@example.com at the human tier, whose value is made up, in a database of its own beside
#     DATABASE_URL's, created and dropped by this run, trusting the ServiceAccount tokens of
#     packages/envoy/cmd/dev-oidc-issuer, the local stand-in for a cluster's issuer, which keeps
#     Dispatch's own token in a file and rewrites it before it lapses, and trusting that same
#     issuer to sign a person in to its approval page, where a secret request is approved;
#   - the Dispatch e2e harness (packages/dispatch/e2e: fake Envoy, fake GitHub, run-server.sh) on
#     DATABASE_URL, emptied, pointed at that broker; its signed-in human is `alice@example.com`;
#   - an agent machine whose hostname is example-host-build: agent-secrets-helper (the host side of
#     the broker) for the operator `alice@example.com`, alone in a UTS namespace of its own, with
#     the agent's shells on this machine.
#
# It prints how to drive it and stays in the foreground; Ctrl-C (or the exit of the command given
# after --) stops all of it.
#
#   DATABASE_URL=<url> bash docs/site/media/broker/rig.sh                  # interactive
#   DATABASE_URL=<url> bash docs/site/media/broker/rig.sh -- <command...>  # run <command>, then stop
#
# The command runs with BROKER_RIG_DISPATCH_URL, Dispatch's address, and BROKER_RIG_AGENT_EXEC, a
# script that runs its arguments on the agent machine, in its demo directory, with its environment
# (an interactive shell when stdin is a terminal: `agent-exec bash`); flow.ts reads both.
#
# DATABASE_URL, the one input, names a Postgres database on this machine (a loopback host or a unix
# socket directory) that this run may empty, as the e2e harness requires; the rig refuses any other
# before it runs a single psql. The broker's database is created beside it under a name of this
# run's own and dropped on exit. Every port is the run's own and chosen by the kernel: a keeper holds
# Dispatch's from before the broker starts, since the broker names Dispatch's machine-login page to
# every machine that logs in (scripts/e2e/lib/rig.sh's keep_port), and run-server.sh serves Dispatch
# on that socket (DISPATCH_E2E_LISTEN_FROM); the broker and the harness's fakes bind ports the kernel
# assigns and report them.
#
# Needs go, bun, python3, psql, curl and openssl, and passwordless sudo with unshare and
# setpriv, which give the helper its hostname; nothing else from the machine: no credential, private
# hostname or production service.
set -euo pipefail

# Nothing but DATABASE_URL decides where this run's SQL and seed go: libpq's psql also follows
# PGHOSTADDR (which replaces the URL's host), PGHOST and PGSERVICE, and the e2e harness's seed
# truncates PLAYWRIGHT_DATABASE_URL and calls PLAYWRIGHT_BASE_URL with E2E_AGENT_TOKEN whenever
# PLAYWRIGHT_BASE_URL is set (packages/dispatch/e2e/psql.ts, api.ts), as a deployed run's shell has.
unset PGHOSTADDR PGHOST PGSERVICE PLAYWRIGHT_BASE_URL PLAYWRIGHT_DATABASE_URL E2E_AGENT_TOKEN
# The harness's port variables are this run's to set, once its servers report their ports: a
# caller's would bind a fake or Dispatch to a port this run does not hold.
unset DISPATCH_E2E_PORT FAKE_ENVOY_PORT FAKE_GITHUB_PORT FAKE_BROKER_PORT

# local_database URL succeeds when every host the postgres:// URL names is this machine: a unix
# socket directory, localhost, 127.0.0.0/8 or ::1, the hosts Dispatch's dev sign-in accepts
# (packages/envoy/cmd/dispatch/boot_config_features.go, loopbackDatabase). The hosts are the authority's, or the
# host query parameter's, which overrides them for libpq and pgx alike; none at all is the default
# socket. Another form, and a hostaddr or service parameter, are refused. libpq percent-decodes a
# query parameter's key as well as its value, so each is decoded before it is matched.
local_database() {
  local url=$1 rest hosts param key host
  local -a params=() list=()
  case "$url" in postgres://* | postgresql://*) ;; *) return 1 ;; esac
  rest=${url#*://}
  rest=${rest%%[/?]*}
  hosts=${rest##*@}
  if [[ $url == *\?* ]]; then
    IFS='&' read -ra params <<<"${url#*\?}"
    for param in "${params[@]}"; do
      key=${param%%=*}
      key=$(printf '%b' "${key//%/\\x}")
      case "$key" in
        host) hosts=${param#*=} ;;
        hostaddr | service) return 1 ;;
      esac
    done
  fi
  hosts=$(printf '%b' "${hosts//%/\\x}")
  IFS=, read -ra list <<<"$hosts"
  for host in "${list[@]}"; do
    [[ $host =~ ^(\[[^]]*\]|[^:]*)(:[0-9]*)?$ ]] || return 1
    host=${BASH_REMATCH[1],,}
    [[ $host == /* || $host == localhost || $host == "[::1]" || $host =~ ^127(\.[0-9]{1,3}){3}$ ]] ||
      return 1
  done
}

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
root="$(cd "$SCRIPT_DIR/../../../.." && pwd)"
OPERATOR="alice@example.com"
AGENT_HOST="example-host-build"

if [ "${1:-}" = "--" ]; then
  shift
elif [ "$#" -gt 0 ]; then
  echo "rig: unexpected argument $1 (usage: rig.sh [-- <command...>])" >&2
  exit 2
fi
: "${DATABASE_URL:?DATABASE_URL must name a Postgres database this run may empty}"
local_database "$DATABASE_URL" || {
  echo "rig: DATABASE_URL must be a postgres:// URL naming a database on this machine (a loopback host or a unix socket directory)" >&2
  exit 1
}
for tool in go bun python3 psql curl openssl sudo unshare setpriv; do
  command -v "$tool" >/dev/null || { echo "rig: $tool is required on PATH" >&2; exit 1; }
done
sudo -n true 2>/dev/null || { echo "rig: the agent machine's helper needs passwordless sudo" >&2; exit 1; }

work="$(mktemp -d /tmp/legion-docs-broker.XXXXXX)"
evidence=$work
timeout_hook=
note() { printf 'rig: %s\n' "$*" >&2; }
fail() {
  note "$*"
  exit 1
}
# shellcheck source-path=SCRIPTDIR/../../../.. source=scripts/e2e/lib/rig.sh
. "$root/scripts/e2e/lib/rig.sh"
# DATABASE_URL may hold a password: psql is given each URL without it and the password in
# PGPASSWORD for that psql alone (pg_url_run), and the broker its database URL in its own
# environment (exec_with_env), never in a process's arguments, where every user of the machine
# reads it.
# shellcheck source-path=SCRIPTDIR/../../../.. source=packages/envoy/scripts/lib/pg-url.sh
. "$root/packages/envoy/scripts/lib/pg-url.sh"
# shellcheck source-path=SCRIPTDIR/../../../.. source=packages/envoy/scripts/lib/exec-env.sh
. "$root/packages/envoy/scripts/lib/exec-env.sh"
mkdir -p "$work/logs" "$work/bin" "$work/agent"

broker_pid='' issuer_pid='' fake_envoy_pid='' fake_github_pid='' dispatch_pid='' helper_pid='' dispatch_keeper_pid=''
broker_database='' admin_url='' dispatch_port='' fake_envoy_port='' fake_github_port=''
cleanup() {
  local status=$? pid
  # A run that died before it read the helper's pid file (below) reads it here. The helper wrote
  # its own start beside its pid (record_pid_file), so however late the read, its signals reach the
  # helper or nothing, never a process that took its pid since.
  [ -n "$helper_pid" ] || record_pid_file "$work/agent/helper.pid" helper_pid || true
  # The helper runs as this user under the root-owned sudo and unshare that started it, which exit
  # with it. Every other service leads a process group of its own (start_process starts each under
  # job control, so its pid is the group's leader and its own), signalled whole so its children go
  # too: run-server.sh's `flock … go build`, before it execs the server, is one. A group is
  # signalled only while its leader is still the process recorded (signal_group). A setsid in front
  # of a service would fork, since the job already leads its group, and leave the recorded pid a
  # setsid that exits at once.
  stop_pid "$helper_pid"
  for pid in "$dispatch_pid" "$fake_github_pid" "$fake_envoy_pid" "$broker_pid" "$issuer_pid"; do
    [ -z "$pid" ] || signal_group "$pid" TERM
    stop_pid "$pid"
  done
  stop_pid "$dispatch_keeper_pid"
  if [ -n "$broker_database" ]; then
    PGOPTIONS="-c client_min_messages=warning" pg_url_run "$admin_url" psql -q \
      -c "drop database if exists ${broker_database} with (force)" >/dev/null 2>&1 || true
  fi
  note "stopped; logs kept in $work/logs"
  exit "$status"
}
trap cleanup EXIT
trap 'exit 130' INT TERM

note "building the broker, dev-oidc-issuer, agent-secrets and agent-secrets-helper"
(cd "$root/packages/envoy" && CGO_ENABLED=0 go build -o "$work/bin/" ./cmd/dev-oidc-issuer &&
  CGO_ENABLED=0 go build -o "$work/bin/broker" ./cmd/cipherd &&
  CGO_ENABLED=0 go build -o "$work/bin/agent-secrets" ./cmd/cipher &&
  CGO_ENABLED=0 go build -o "$work/bin/agent-secrets-helper" ./cmd/cipher-helper)

# --- The broker's database, beside DATABASE_URL's, named for this run (as dev-broker.sh names
# its own), so a database another run or anyone else made is never the one dropped. -------------
url_base="${DATABASE_URL%%\?*}"
url_query="${DATABASE_URL#"$url_base"}"
admin_url="${url_base%/*}/postgres${url_query}"
run_database="docs_broker_$(printf '%s' "${work##*.}" | tr '[:upper:]' '[:lower:]')"
broker_database_url="${url_base%/*}/${run_database}${url_query}"
PGOPTIONS="-c client_min_messages=warning" pg_url_run "$admin_url" psql -v ON_ERROR_STOP=1 -q \
  -c "create database ${run_database}"
broker_database=$run_database

# --- The broker, on a made-up secret of the operator's at the human tier, so the operator approves
# every request for it, and a grant lasts until its session ends. --------------------------------
secrets_prefix="example/agent-secrets/"
cat >"$work/memory-secrets.json" <<EOF
{"secrets": [{"name": "${secrets_prefix}demo-api-key",
  "tags": {"owner": "${OPERATOR}", "tier": "human"}, "value": "demo-key-not-a-real-secret-7f3a"}]}
EOF
chmod 600 "$work/memory-secrets.json"
# Dispatch calls the broker as its own ServiceAccount, whose token dev-oidc-issuer keeps in a file
# Dispatch's server reads, never an argv; the broker lists that account as the caller "dispatch".
# The issuer writes the file before it logs its URL, the issuer the broker discovers at boot.
#
# The same issuer is the provider the broker signs a person in at (BROKER_SIGNIN_*, required):
# --code-flow serves the broker's own client, whose secret this run generates under umask 077 so
# no one else can read it even for a moment and neither process takes it on a command line, and
# whose one callback is the approval page's on loopback, which the issuer takes at the port the
# broker binds below; --sign-in-as signs every authorization in as the operator with no page to
# fill in. The issuer takes no domain: it puts a person's own email domain in their hd claim, so
# the domain the broker holds them to is the operator's.
dispatch_account="system:serviceaccount:example-ns:example-dispatch"
broker_audience="legion-broker-pod"
signin_client="docs-broker"
signin_secret_file="$work/signin-client-secret"
signin_domain="${OPERATOR#*@}"
(umask 077 && openssl rand -hex 32 >"$signin_secret_file")
note "starting dev-oidc-issuer"
start_process issuer "$work/bin/dev-oidc-issuer" \
  --token "$broker_audience=$dispatch_account=$work/dispatch-account-token" \
  --code-flow "$signin_client=$signin_secret_file=http://127.0.0.1/signin/callback" \
  --sign-in-as "$OPERATOR"
await_start issuer "$issuer_pid" 60 "dev-oidc-issuer to report its URL" \
  grep -q 'issuer listening url=' "$work/logs/issuer.log"
issuer_url="$(sed -n 's/.*issuer listening url=\([^ ]*\).*/\1/p' "$work/logs/issuer.log" | head -n1)"
# Dispatch's port is held before the broker starts, since the broker names Dispatch's
# machine-login page to every machine that logs in: a keeper holds it for the run, and Dispatch
# serves on a copy of its socket.
keep_port dispatch_keeper dispatch_port
dispatch_url="http://127.0.0.1:${dispatch_port}"

note "starting the broker"
start_process broker exec_with_env PATH="$PATH" \
  BROKER_DATABASE_URL="$broker_database_url" \
  BROKER_LISTEN_ADDR=127.0.0.1:0 \
  BROKER_PUBLIC_URL=http://127.0.0.1:0 \
  BROKER_METRICS_LISTEN_ADDR=127.0.0.1:0 \
  BROKER_MACHINE_LOGIN_URL="$dispatch_url/credentials/machine" \
  BROKER_K8S_OIDC_ISSUER="$issuer_url" \
  BROKER_K8S_OIDC_AUDIENCE="$broker_audience" \
  BROKER_API_ACCOUNTS="dispatch=$dispatch_account" \
  BROKER_SECRETS_PREFIX="$secrets_prefix" \
  BROKER_SECRETS_STORE=memory \
  BROKER_MEMORY_SECRETS_FILE="$work/memory-secrets.json" \
  BROKER_SIGNIN_ISSUER="$issuer_url" \
  BROKER_SIGNIN_CLIENT_ID="$signin_client" \
  BROKER_SIGNIN_CLIENT_SECRET_FILE="$signin_secret_file" \
  BROKER_SIGNIN_DOMAIN="$signin_domain" \
  -- "$work/bin/broker"
# The broker logs one JSON object per line; its address is the addr field of its listening line,
# waited for up to its closing quote so that half an address is never read as the whole one.
await_start broker "$broker_pid" 60 "the broker to report its address" \
  grep -q '"message":"broker listening","addr":"[^"]*"' "$work/logs/broker.log"
broker_url="http://$(sed -n 's/.*"message":"broker listening","addr":"\([^"]*\)".*/\1/p' "$work/logs/broker.log" | head -n1)"
until_true 30 "the broker's health check" curl -sf "$broker_url/healthz"

# --- Dispatch: the e2e harness's three servers, the server pointed at the broker. The fakes bind
# ports the kernel assigns and print them; the server serves on the keeper's socket. -------------
if [ ! -f "$root/packages/dispatch/web/dist/index.html" ]; then
  note "building the Dispatch dashboard"
  (cd "$root" && bun install --frozen-lockfile >/dev/null)
  (cd "$root/packages/dispatch" && bun run build:web >/dev/null)
fi
start_process fake_envoy bun "$root/packages/dispatch/e2e/fake-envoy.ts"
start_process fake_github bun "$root/packages/dispatch/e2e/fake-github.ts"
await_start fake_envoy "$fake_envoy_pid" 60 "the fake Envoy to report its port" \
  report_port "$work/logs/fake_envoy.log" 'fake envoy listener on 127\.0\.0\.1:'
fake_envoy_port=$(report_port "$work/logs/fake_envoy.log" 'fake envoy listener on 127\.0\.0\.1:')
await_start fake_github "$fake_github_pid" 60 "the fake GitHub to report its port" \
  report_port "$work/logs/fake_github.log" 'fake github listener on 127\.0\.0\.1:'
fake_github_port=$(report_port "$work/logs/fake_github.log" 'fake github listener on 127\.0\.0\.1:')
export FAKE_ENVOY_PORT=$fake_envoy_port FAKE_GITHUB_PORT=$fake_github_port
# The harness's broker switch (packages/dispatch/e2e/harness-broker.ts), exported so seed.ts's
# reset reads it as run-server.sh does and leaves alone the fake broker this rig never starts.
export DISPATCH_E2E_AGENT_SECRETS_URL="$broker_url" DISPATCH_E2E_AGENT_SECRETS_ACCOUNT_TOKEN_FILE="$work/dispatch-account-token"
note "starting Dispatch at $dispatch_url"
DISPATCH_E2E_LISTEN_FROM="$work/dispatch_keeper.sock" start_process dispatch bash "$root/packages/dispatch/e2e/run-server.sh"
# The port is kept, so a request before the server serves waits unanswered: each poll times out.
await_start dispatch "$dispatch_pid" 600 "Dispatch" curl -sf --max-time 5 "$dispatch_url/"
# seed.ts reaches the server through the harness's port variable, set only now: run-server.sh, given
# it, would bind that port itself rather than serve on the keeper's socket.
export DISPATCH_E2E_PORT=$dispatch_port
note "emptying the Dispatch database"
bun "$SCRIPT_DIR/seed.ts"

# --- The agent machine: agent-secrets-helper under the example hostname, and agent-exec. --------
# Only the helper takes the example hostname: the broker learns a host from the helper alone (its
# machine login and each session's runtime id). It drops back to this user before it runs.
printf '%s\n' "$OPERATOR" >"$work/agent/operator"
home="$work/agent/home"
mkdir -p "$home"
cp "$SCRIPT_DIR/agent/bashrc" "$home/.bashrc"
# Ubuntu's /etc/bash.bashrc greets a sudo-group user's every new shell with a sudo hint unless
# $HOME/.hushlogin exists; the agent's shells are this user's.
touch "$home/.hushlogin"
cp -r "$SCRIPT_DIR/agent/demo" "$home/demo"
note "starting the agent machine $AGENT_HOST"
# shellcheck disable=SC2016,SC2154 # the inner sh expands its own positional parameters; record_pid_sh is lib/process-tree.sh's
start_process agent sudo -n unshare --uts --fork -- env -i PATH="$work/bin:/usr/bin:/bin" \
  AGENT_SECRETS_URL="$broker_url" \
  AGENT_SECRETS_HELPER_SOCK="$work/agent/helper.sock" \
  AGENT_SECRETS_OPERATOR_FILE="$work/agent/operator" \
  AGENT_SECRETS_MACHINE_FILE="$work/agent/machine.json" \
  sh -c 'hostname "$1" || exit; record=$2; shift 2; exec sh -c "$record" record-pid "$@"' \
  helper "$AGENT_HOST" "$record_pid_sh" "$work/agent/helper.pid" \
  setpriv --reuid="$(id -u)" --regid="$(id -g)" --init-groups agent-secrets-helper serve
until_true 30 "the helper's pid" record_pid_file "$work/agent/helper.pid" helper_pid
# The helper's own pid, not sudo's: kill -0 cannot probe a root process.
await_start agent "$helper_pid" 600 "agent-secrets-helper" \
  grep -q 'agent-secrets-helper listening' "$work/logs/agent.log"
agent_exec="$work/agent-exec"
cat >"$agent_exec" <<EOF
#!/usr/bin/env bash
cd "$home/demo"
exec env -i PATH="$work/bin:/usr/bin:/bin" HOME="$home" TERM="\${TERM:-xterm-256color}" LANG=C.UTF-8 \\
  AGENT_SECRETS_URL="$broker_url" AGENT_SECRETS_HELPER_SOCK="$work/agent/helper.sock" \\
  AGENT_SECRETS_APPROVE_URL="$dispatch_url" "\$@"
EOF
chmod +x "$agent_exec"

cat >&2 <<EOF

rig: ready.

  Dispatch    $dispatch_url  (sign in as $OPERATOR at $dispatch_url/auth/_dev/signin?login=$OPERATOR)
  broker      $broker_url  (its approval page signs $OPERATOR in at dev-oidc-issuer, client $signin_client)
  agent       $agent_exec bash   (hostname $AGENT_HOST; agent-secrets-helper for $OPERATOR)
  logs        $work/logs

  On the agent machine: agent-secrets machine login, type its code at $dispatch_url/credentials/machine,
  then agent-secrets register --wait 10 --exec -- bash, then
  agent-secrets DEMO_API_KEY --reason "<why>" -- ./check-demo-key.sh, and approve that request
  at the approve_url it prints, $broker_url/approve/<record>.
EOF

if [ "$#" -gt 0 ]; then
  BROKER_RIG_DISPATCH_URL="$dispatch_url" BROKER_RIG_AGENT_EXEC="$agent_exec" "$@"
else
  wait "$broker_pid"
fi
