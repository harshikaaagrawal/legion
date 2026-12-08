#!/usr/bin/env bash
# envoy-session-delivery.sh — live proof that every Envoy event reaches a real Oh My Pi session and
# a real Claude Code session exactly once, also when it was published while the session, its NATS
# connection, either listener or Dispatch was down (INFRA-594), and when it was stored for a
# session before that session first registered (INFRA-771).
#
# The stack runs in the pod, every part of it built from a checkout, by this script or, for a part
# one of the prebuilt inputs below names, by its caller: natsd
# (packages/envoy/internal/testnats/cmd/natsd, JetStream on a store directory of the run's own),
# two Envoy listeners (machine id `shared`, where both sessions register, and `dispatch`, the one
# Dispatch sends through), Dispatch (`envoy-dispatch`) on a database of the run's own in the
# loopback Postgres LEGION_TEST_PG_DSN names, and two sessions:
#
#   pi   Oh My Pi in `--mode rpc --no-extensions -e <the checkout's packed pi-envoy>`
#   cc   Claude Code under `legion claude-bridge -- claude -p --input-format stream-json
#        --output-format stream-json --verbose --replay-user-messages --thinking-display
#        summarized …`, Claude Code from
#        `bunx --package @anthropic-ai/claude-code@<version> claude`, with claude-envoy built from
#        the checkout (`packages/claude-envoy/scripts/build.ts --out` into the run's directory: a
#        pull request's tree carries no fresh dist/) as
#        packages/daemon/internal/runtime/tmux/claude.go configures it (an MCP config naming
#        dist/envoy-channel.js, both plugin directories, LEGION_CLAUDE_INBOX).
#
# Listener `dispatch` names Dispatch's principal (ENVOY_DISPATCH_PRINCIPAL,
# system:serviceaccount:e2e:dispatch) and verifies tokens from packages/envoy/cmd/dev-oidc-issuer.
# This checkout's issuer is built here unless SESSION_DELIVERY_OIDC_ISSUER_BIN names its caller's
# build. It replaces a cluster's ServiceAccount token issuer and writes Dispatch's token into a file
# it rewrites before the token lapses. Dispatch presents that token (ENVOY_ACCOUNT_TOKEN_FILE), as a
# deployment gives it its identity: the listener takes a send's source dispatch from that principal
# alone, and Dispatch makes every send on its identity. A listener that verifies identity tokens
# takes a bearer on every /v1 call, so listener `dispatch` also takes a shared token of the run's
# own (ENVOY_API_TOKEN), which the script's own calls through it carry on curl's standard input,
# never on a command line; listener `shared` takes no credential. The notes quote listener
# `dispatch`'s start line, which names the principal, and, at the table, count its send lines with
# source dispatch by status.
#
# Each session reaches NATS only through a socat proxy of its own, which the script can cut. Every
# server takes its port as lib/held-port.py gives it, never a port picked free a moment earlier:
# natsd binds ports the kernel chooses and reports them (-p -1 -m -1); each listener, Dispatch and
# each proxy (socat's ACCEPT-FD) serves on a copy of a socket a keeper holds for the whole run, so a
# restart serves the same port. Only a --build-from listener that takes no ENVOY_LISTEN_FD binds a
# number, a port picked free below the kernel's ephemeral range, which its restart binds again. At
# setup each session is told (one model turn) to follow the issue topic
# notifications.dispatch.issue.<KEY>.> and the run's own team topic
# notifications.team.live-delivery-<run>, and to hold a role of its own; the listener's registry is
# then read to show them. Then seven windows run, one disruption each, with every event of the
# window published while the disruption holds:
#
#   a  both sessions SIGKILLed and resumed under the same id (omp --resume <session file>; the
#      bridge relaunched with claude --resume <id>)
#   b  both sessions' NATS connections cut at their proxies, and restored
#   c  listener `shared` SIGKILLed and restarted
#   d  listener `dispatch` SIGKILLed and restarted
#   e  Dispatch's own NATS connection (through a proxy of its own) cut, Dispatch's writes made,
#      Dispatch SIGKILLed right after they return, the proxy restored and Dispatch restarted, so
#      events it committed before the kill are published after the restart (the stored times of
#      the window's comments are printed beside the restart time)
#   f  none (the control)
#   g  the Oh My Pi session stopped as a clean shutdown stops it — its stdin closed, no signal —
#      so its plugin deregisters and the listener deletes its session consumer, and then resumed
#      under the same id (omp --resume <session file>); the Claude Code session stays up
#   h  the Claude Code session replaced by one whose id has never registered, with one envelope
#      published on that id's own agent subject, and stored by the stream, before it starts: the
#      window of a session whose first registration follows a message already stored for it. It
#      is last, because the replacement follows no issue or team topic: the setup prompt that
#      made the first Claude Code session follow them ran before this one existed
#
# Events of windows a to g, each carrying a unique marker in its text:
#   agent  POST /v1/messages/send to each session; a Dispatch message to each session (an aside
#          on a second issue the sessions do not follow, which Dispatch sends through its listener)
#   issue  two Dispatch comments on the followed issue
#   role   POST /v1/messages/publish to each session's role; a core NATS publish of an Envoy
#          envelope on notifications.role.<role>, which the listeners' role lane forwards
#   team   POST /v1/messages/publish to the team topic both sessions follow, one event for both:
#          the stream stores notifications.team.>, so each session's own consumer holds it until
#          the session is back (window a kills both sessions, and both must still count it once)
# The listener sends go to listener `dispatch`, and to `shared` in window d.
# Window h publishes none of those. Its one event is a core NATS publish of an Envoy envelope on
# notifications.agent.<the new Claude Code session id>, counted in that session alone.
#
# Window g is the deletion INFRA-2365 added, proved live. Oh My Pi's rpc host ends its session
# when its stdin reaches end of file, and that is the whole of a clean stop: closing the write end
# of the fifo this script holds runs the host's session_shutdown handlers to their end, awaits and
# all, and omp exits 0 (measured here on omp v18.16.0 with an extension that recorded the event;
# no signal is sent, and a SIGTERM or the SIGKILL of window a would be another stop entirely).
# pi-envoy's handler sends DELETE /v1/sessions/<id>, on which the listener removes the
# registration and deletes the session's consumer, and the window waits for both to be true rather
# than sleeping: the registry answers the session no longer, and the stream holds no
# `s-<session>`. The window's events are published then, so the stream stores them while it
# carries no consumer of that session, and the session is resumed from its session file under the
# same id: its consumer is created again, at the position recorded before the delete, and the
# issue comments stored while it was away reach it exactly once. The run ends the same way, both
# sessions stopped on their stdin's end of file, and the stream must then hold no `s-` consumer of
# either session the run registered; a consumer of any other session is another run's and is left
# alone.
#
# A direct send is judged by its own answer. The listener stores a send to every session Envoy
# knows, whether it holds a live registration for it or knows it only from its 30-day
# known-session record, as it knows a session that stopped cleanly, and answers it 200 (`state:
# "stopped"` for a session away); only a session neither store knows is refused 404. A send
# answered 200 is expected once, since the session's own consumer hands the stored message over
# when the session returns, and one answered 404 reaches nobody and is expected 0 times; any other
# answer is a send that failed and stays expected once, so the table shows it as a miss. A role
# publish is judged by its own answer too. The listener forwards it to a holder it holds a live
# registration for and answers 200; for a holder with none it keeps the message on the role's kept
# lane for an hour and answers 202 kept (`kept_reason: "holder_lapsed"`), and the registration
# that makes that holder live again hands the kept copy over. So a role publish answered 200 or
# 202 is expected once, and one answered 404 kept nothing and is expected 0 times (a `keep: false`
# publish would be one, and this run sends none); any other answer stays expected once. A core
# publish on a role topic is expected once in every window: the role lane forwards it to a live
# holder and keeps it for one that is not. Window g's cleanly stopped Oh My Pi session has no
# registration at all, and it comes back under the same id within the hour still holding its
# role, so each of its role events reaches it once. What is stored for a session that is away —
# the followed issue's comments, the direct send, the Dispatch message and the role messages to
# it — is handed over on its return, and that is what window g proves.
#
# After each window, up to SESSION_DELIVERY_SETTLE_S for every marker to reach its session, then
# SESSION_DELIVERY_HOLD_S more for a repeat. At the end every marker is counted in every
# transcript the session it was meant for has had (the Oh My Pi session file's envoy-message
# cards and user messages; the Claude Code transcript
# <CLAUDE_CONFIG_DIR>/projects/*/<id>.jsonl's user messages and queued prompts) — window h
# replaces the Claude Code session, so the windows before it are counted in the transcript it had
# then — the issue's comments are checked to appear in their publish order (the order the
# stream stored them in, read back from it; a note says when Dispatch's outbox published them in
# another order than they were written), and the table is printed. A Dispatch message is expected
# once in every window but d, whatever Dispatch answered, so a send listener `dispatch` refused,
# which Dispatch records failed, fails the run. Window d kills that listener by design, so there a
# Dispatch message is expected 0 times when Dispatch could not reach its killed listener: nothing
# was published.
#
#   bash scripts/e2e/envoy-session-delivery.sh [--disruptions a,b,c,d,e,f,g,h]
#       [--build-from <rev> [--expect-lost <agent,issue,role,team>]] [--plugins-from <rev>]
#       [--resume-plugins-from <rev>]
#       [--second-followed-issue] [--serve [--log-model-requests]]
#
# --build-from <rev> builds the listener, pi-envoy, claude-envoy and the `legion` bridge from <rev>
# instead, extracted with `git archive <rev> | tar -x` into the run's directory; natsd and Dispatch
# stay this checkout's. SESSION_DELIVERY_LISTENER_BIN and SESSION_DELIVERY_LEGION_BIN are each,
# when given, the caller's build of the listener or the bridge from <rev>, which the run then does
# not build; it still reads <rev>'s source for how the listener takes its port and for the
# bridge's argv.
# claude-envoy is that tree's `scripts/build.ts --out` build when its build.ts takes `--out`, else
# (a revision from before pull requests stopped committing dist/) its committed dist/ and legion/.
# The bridge's argv carries --replay-user-messages only when <rev>'s argv source (claudelaunch.go,
# or tmux/claude.go before it) does. --expect-lost names the kinds that rev is expected to lose
# under disruption a: the run then exits 0 only when every event of those kinds in window a
# counted 0 in both sessions (the negative control), and the rest of the table is printed and not
# judged.
#
# --plugins-from <rev> is the mixed rollout: pi-envoy and claude-envoy are built from <rev>, as
# --build-from builds them, and everything else — the listeners, natsd, Dispatch, the bridge —
# stays this checkout's. It is the pair a release meets first, a hub already updated and a session
# still running the plugins of the release before it. The two flags name one tree each and are not
# given together.
#
# --resume-plugins-from <rev> is the upgrade, and it runs only with disruption a: both sessions
# start on the plugins built from <rev>, and the resume after the SIGKILL starts them on this
# checkout's, so one session's own life crosses the release. It is the move every Legion worker
# makes when its image is re-pinned: the session registered on the old plugin's path, went away,
# the stream stored its events, and the new plugin opens its first consumer. The run judges the
# table as it always does, so every event of every window must still be counted once. The flag
# names one tree, as --plugins-from and --build-from do, and is not given with either.
#
# --second-followed-issue makes both sessions follow a second Dispatch issue's topic beside the
# first, and publishes one more comment there in every window. Two followed issue topics and a
# role put more than one cursor in the plugin's ledger, so a resume must take each frame on the
# topic it was stored for, and no cursor of another topic may rescue or drop it.
#
# --serve leaves the stack running instead of driving the windows, so a browser can open it. It
# serves Dispatch's web app, the build SESSION_DELIVERY_WEB_DIST names or else one it builds
# (`bun run build:web` in packages/dispatch), writes both sessions an envoy.json naming this run's
# own Dispatch and its agent token (a person's Send from the Agents page becomes that person's own
# turn only after the session's plugin asks Dispatch to accept the delivery attempt, which a
# session with Dispatch off never does), and, once both sessions have registered, prints the
# Dispatch URL, the Agents page, the header a browser must send to be that person, both session
# ids, the Claude Code session's CLAUDE_CONFIG_DIR and transcript path, the Dispatch database
# name, and the evidence directory.
# Run the printed `kill -USR1 <pid>` command to restart only Claude Code, with `--resume` under
# the same session id and with the same transcript. Wait for `Claude Code restart complete:`
# before reopening its live view. This also works with `--serve --plugins-from <rev>`.
# The run publishes no test events and runs no windows. Stop it with Ctrl-C or SIGTERM to the
# script. Teardown stops every process and drops the database. Do not give --serve with
# --disruptions, --expect-lost or --resume-plugins-from.
# For a local RUM proof, give --serve all four DISPATCH_RUM_* settings and the loopback
# DISPATCH_TEST_RUM_INTAKE_ORIGIN capture origin. Only the isolated Dispatch process gets these values.
#
# --log-model-requests, which only --serve takes, starts a logging proxy in front of the model
# gateway ANTHROPIC_BASE_URL names and hands both sessions that proxy as their own
# ANTHROPIC_BASE_URL, so a turn's outgoing request is evidence: the proxy appends one JSON line
# per request to logs/model-requests.jsonl in the evidence directory, holding the time, the
# method, the path, the request's header names, its model, thinking, output_config, effort,
# stream and max_tokens, how many tools and messages it carries, and the answer's status. It
# writes no header value and no message text, so the log holds no key and no conversation. The
# serve banner names the file. ANTHROPIC_BASE_URL is required with it: the proxy forwards there.
#
# --issue-topic-form old|new names the form of the issue topic each session is told to follow: old
# (the default) is notifications.dispatch.issue.<KEY>.>, new is the form that names the key's
# project first, notifications.dispatch.issue.<PROJECT>.<KEY>.> (dispatch://INFRA-3862). Dispatch
# publishes in the old form until its producers move, so the new form's run is the proof that a
# session following the new form receives what is published in the old one.
#
# Inputs (required ones refuse to start without them):
#   LEGION_TEST_PG_DSN            required: a loopback Postgres with pgvector, as
#                                 postgres://<user>@127.0.0.1:<port>/<db>?sslmode=disable; the run
#                                 creates a database of its own there and drops it on exit
#   SESSION_DELIVERY_MODEL_KEY_FILE  the model key's file (default /var/run/model-gateway-key/key,
#                                 where every role pod mounts the model gateway's key); the run
#                                 reads it into no variable it exports, hands it to Oh My Pi and
#                                 Claude Code alone as their ANTHROPIC_API_KEY, and never prints it
#   ANTHROPIC_BASE_URL            when set, passed to Oh My Pi and Claude Code only, beside the key
#                                 (a model gateway, such as an issue pod's, whose key it is);
#                                 required with --log-model-requests, which proxies it
#   SESSION_DELIVERY_OMP          Oh My Pi (default: omp on PATH, else /opt/omp/bin/omp)
#   SESSION_DELIVERY_MODEL        default claude-haiku-4-5 (Oh My Pi gets anthropic/<model>)
#   SESSION_DELIVERY_CLAUDE_CODE  the Claude Code version bunx runs (default: the worker image's
#                                 pin, packages/daemon/docker/claude-code/package.json)
#   SESSION_DELIVERY_HEARTBEAT_MS the sessions' ENVOY_HEARTBEAT_MS (default 10000)
#   SESSION_DELIVERY_SETTLE_S     per-window wait for every marker (default 60)
#   SESSION_DELIVERY_HOLD_S       wait after that for a repeat (default 15)
#   SESSION_DELIVERY_EVIDENCE_DIR default a fresh directory under TMPDIR; kept and printed
#   SESSION_DELIVERY_NATSD_BIN    a prebuilt natsd, which its caller builds from this checkout
#                                 (packages/envoy, ./internal/testnats/cmd/natsd)
#   SESSION_DELIVERY_DISPATCH_BIN a prebuilt envoy-dispatch, which its caller builds from this
#                                 checkout (packages/envoy, ./cmd/dispatch)
#   SESSION_DELIVERY_OIDC_ISSUER_BIN a prebuilt dev-oidc-issuer, which its caller builds from this
#                                 checkout (packages/envoy, ./cmd/dev-oidc-issuer)
#   SESSION_DELIVERY_LISTENER_BIN a prebuilt envoy-listener, which its caller builds from the
#                                 listener tree: the commit --build-from names, else this
#                                 checkout (packages/envoy, ./cmd/listener)
#   SESSION_DELIVERY_LEGION_BIN   a prebuilt `legion`, the bridge, which its caller builds from the
#                                 listener tree: the commit --build-from names, else this
#                                 checkout (packages/daemon, ./cmd/legion)
#   SESSION_DELIVERY_WEB_DIST     --serve only: Dispatch's web app already built, which its caller
#                                 builds from this checkout (`bun run build:web` in
#                                 packages/dispatch writes packages/dispatch/web/dist)
#
# Each prebuilt input is optional. A part an input names is used where it is, never copied, and
# the run does not build it; a part with no input is built here from its tree, and go is
# required only for such a Go part. A relative path is made absolute against the caller's working
# directory, so a later cd cannot change what it names. Before anything is built, written or
# started, the run refuses a program that does not exist (a symlink to a missing path counts as
# missing), is a directory or another file that is not a regular file, has no execute permission
# or cannot be read; and SESSION_DELIVERY_WEB_DIST without --serve, since no other mode serves a
# page, or naming a path that does not exist, is not a directory, holds no regular file index.html
# or holds a file or directory the run cannot read. The script cannot tell which revision built an
# input, so it takes each one's SHA-256 in that check and logs its absolute path and SHA-256 at the
# start of `build`, for the caller to compare with the hash its own build recorded. With any input
# given, the build note, table.txt's first line and the --expect-lost verdict name each part's
# source: an input by its path and SHA-256, every other part by the tree it is built from. The
# plugins they name are the ones built from the plugins tree, the commit --build-from or
# --plugins-from names, else this checkout. Under --resume-plugins-from <rev> the sessions run
# those plugins only after window a's resume; they start on <rev>'s, which the `upgrade:` note
# alone names. A program's SHA-256 is `sha256sum` of the file. The web directory's is the SHA-256
# of the sha256sum lines of its regular files sorted by path, the first field of what this prints:
#   (cd -- <dir> && find . -type f -print0 | LC_ALL=C sort -z | xargs -0 -r sha256sum) | sha256sum
#
# Except for the local RUM settings above, no DISPATCH_*, ENVOY_*, NATS_*, OMP*, PI_*,
# LEGION_*, CLAUDE_*, PGHOSTADDR, PGSERVICE or PGSERVICEFILE variable of the caller reaches
# anything the run starts. Every service and session gets PATH and what the script sets.
# The sessions alone get ANTHROPIC_API_KEY (read from SESSION_DELIVERY_MODEL_KEY_FILE) and
# ANTHROPIC_BASE_URL when set. Only bunx gets BUN_INSTALL_CACHE_DIR when set.
# Everything started is stopped on exit by the pid it was started as; the database is dropped; the
# evidence directory is kept. Manual only, never CI: it needs a model provider.
#
# Exit status: 0 every count as expected and the order held (or, with --expect-lost, every named
# kind lost under a); 1 a count or the order is wrong, or a step failed (`FAIL <step>: …`); 2
# refused (an input or tool is missing, or an input is wrong); 130, 143 on SIGINT, SIGTERM.
# shellcheck disable=SC2317,SC2329 # cleanup runs from the EXIT trap, the probes from await and
# wait_until; SC2329 is the half of SC2317 that shellcheck 0.11 split out
set -euo pipefail
# PGHOSTADDR, PGSERVICE and PGSERVICEFILE go with the rest: require_loopback_dsn in
# scripts/e2e/lib/loopback-dsn.sh says why a caller of the loopback guard clears the three.
for variable in $(compgen -e); do
  case $variable in
    DISPATCH_RUM_APPLICATION_ID | DISPATCH_RUM_CLIENT_TOKEN | DISPATCH_RUM_SITE | DISPATCH_RUM_ENV | DISPATCH_TEST_RUM_INTAKE_ORIGIN)
      export -n "$variable" ;;
    DISPATCH_* | ENVOY_* | NATS_* | OMP* | PI_* | LEGION_* | CLAUDE_* | PGHOSTADDR | PGSERVICE | PGSERVICEFILE)
      [ "$variable" = LEGION_TEST_PG_DSN ] || unset "$variable" ;;
  esac
done
model_key_file=${SESSION_DELIVERY_MODEL_KEY_FILE:-/var/run/model-gateway-key/key}
# A caller's own key reaches nothing the run starts: the builds, bun's lifecycle scripts and the
# tools would otherwise inherit it. The sessions get the key file's through isolated_exec.
unset ANTHROPIC_API_KEY

readonly me=envoy-session-delivery
refuse() {
  printf '%s: %s\n' "$me" "$1" >&2
  exit 2
}
note() { printf '[%s] %s\n' "$(date -u +%H:%M:%SZ)" "$*"; }
step=setup
begin() {
  step=$1
  printf '== %s\n' "$step"
}
fail() {
  printf 'FAIL %s: %s\n' "$step" "$1"
  exit 1
}

usage() {
  sed -n '/^#   bash scripts/,/^#       \[--second-followed-issue/p' "$0" | sed 's/^# \{0,3\}//'
}

# ---- arguments and inputs ---------------------------------------------------------------------
build_from=""
plugins_from=""
resume_plugins_from=""
second_followed_issue=""
expect_lost=""
disruptions="a,b,c,d,e,f,g,h"
disruptions_given=""
serve=""
log_model_requests=""
issue_topic_form=old
while (($#)); do
  case $1 in
  --build-from) [ $# -ge 2 ] || refuse "--build-from needs a revision"; build_from=$2; shift 2 ;;
  --plugins-from) [ $# -ge 2 ] || refuse "--plugins-from needs a revision"; plugins_from=$2; shift 2 ;;
  --resume-plugins-from) [ $# -ge 2 ] || refuse "--resume-plugins-from needs a revision"; resume_plugins_from=$2; shift 2 ;;
  --second-followed-issue) second_followed_issue=1; shift ;;
  --expect-lost) [ $# -ge 2 ] || refuse "--expect-lost needs a list of kinds"; expect_lost=$2; shift 2 ;;
  --disruptions) [ $# -ge 2 ] || refuse "--disruptions needs a list"; disruptions=$2; disruptions_given=1; shift 2 ;;
  --serve) serve=1; shift ;;
  --log-model-requests) log_model_requests=1; shift ;;
  --issue-topic-form)
    [[ $# -ge 2 && ($2 == old || $2 == new) ]] || refuse "--issue-topic-form needs old or new"
    issue_topic_form=$2
    shift 2
    ;;
  -h | --help) usage; exit 0 ;;
  *) refuse "unknown argument '$1' (--help lists them)" ;;
  esac
done
[[ "$disruptions" =~ ^[a-h](,[a-h])*$ ]] || refuse "--disruptions takes letters a-h separated by commas, not '$disruptions'"
[[ -z "$expect_lost" || "$expect_lost" =~ ^(agent|issue|role|team)(,(agent|issue|role|team))*$ ]] ||
  refuse "--expect-lost takes agent, issue, role and team separated by commas, not '$expect_lost'"
[[ -z "$expect_lost" || -n "$build_from" ]] || refuse "--expect-lost applies only with --build-from"
[[ -z "$expect_lost" || ",$disruptions," == *",a,"* ]] || refuse "--expect-lost judges disruption a, which --disruptions leaves out"
[[ -z "$plugins_from" || -z "$build_from" ]] ||
  refuse "--plugins-from and --build-from each name the tree the plugins are built from; give one"
[[ -z "$resume_plugins_from" || ( -z "$build_from" && -z "$plugins_from" ) ]] ||
  refuse "--resume-plugins-from names the tree the sessions start on; do not give it with --build-from or --plugins-from"
[[ -z "$resume_plugins_from" || ",$disruptions," == *",a,"* ]] ||
  refuse "--resume-plugins-from upgrades the sessions at disruption a, which --disruptions leaves out"

[[ -z "$serve" || -z "$disruptions_given" ]] ||
  refuse "--serve runs no disruption window; do not give it with --disruptions"
[[ -z "$serve" || -z "$expect_lost" ]] ||
  refuse "--serve runs no disruption window, and --expect-lost judges window a; give one"
[[ -z "$serve" || -z "$resume_plugins_from" ]] ||
  refuse "--serve runs no disruption window, and --resume-plugins-from upgrades the sessions at window a; give one"
[[ -z "$log_model_requests" || -n "$serve" ]] ||
  refuse "--log-model-requests logs what the served sessions ask the model; give it with --serve"
[[ -z "$log_model_requests" || -n "${ANTHROPIC_BASE_URL:-}" ]] ||
  refuse "--log-model-requests needs ANTHROPIC_BASE_URL: the proxy it starts forwards every request there"
# Test only whether a setting is present, so bash -x sees no RUM values.
if [[ -n "$serve" && -z "${DISPATCH_TEST_RUM_INTAKE_ORIGIN:+set}" &&
      -n "${DISPATCH_RUM_APPLICATION_ID:+set}${DISPATCH_RUM_CLIENT_TOKEN:+set}${DISPATCH_RUM_SITE:+set}${DISPATCH_RUM_ENV:+set}" ]]; then
  refuse "--serve with RUM settings requires DISPATCH_TEST_RUM_INTAKE_ORIGIN to keep telemetry on this machine"
fi

# The prebuilt parts, checked before anything is built, written or started. Each path is made
# absolute against the caller's working directory here, so no later cd changes what it names.
# tree_sha256 DIR: the SHA-256 of the sha256sum lines of DIR's regular files sorted by path, the
# digest a caller computes with the same command where it built DIR.
tree_sha256() {
  local sum
  sum=$( (cd -- "$1" && find . -type f -print0 | LC_ALL=C sort -z | xargs -0 -r sha256sum) | sha256sum) || return 1
  printf '%s\n' "${sum%% *}"
}
# prebuilt_input VAR NAME program|web: sets VAR to the path the variable NAME holds, made absolute,
# and VAR_sha256 to that input's SHA-256, or both to nothing when NAME is unset or empty, and
# refuses a path that is not one or whose SHA-256 it cannot compute. A program is a regular file
# this user may execute and read (`[ -x ]` alone takes a directory), its SHA-256 the file's; the web
# app is a directory holding a regular file index.html, its SHA-256 tree_sha256's, which fails on a
# file or directory in it this user cannot read. `[[ -e ]]` follows a symlink, so one to a missing
# path is missing.
prebuilt_input() {
  local name=$2 kind=$3 path=${!2:-} label digest
  printf -v "$1" '%s' ''
  printf -v "${1}_sha256" '%s' ''
  [[ -n "$path" ]] || return 0
  label="$name=$path"
  if [[ "$path" != /* ]]; then
    path="$PWD/$path"
    label+=" ($path)"
  fi
  [[ -e "$path" || ! -L "$path" ]] || refuse "$label is a symlink to a path that does not exist"
  [[ -e "$path" ]] || refuse "$label does not exist"
  if [[ "$kind" == program ]]; then
    [[ ! -d "$path" ]] || refuse "$label is a directory, not a program"
    [[ -f "$path" ]] || refuse "$label is not a regular file, so it is not a program"
    [[ -x "$path" ]] || refuse "$label cannot be run: it has no execute permission"
    [[ -r "$path" ]] || refuse "$label cannot be read"
    digest=$(sha256sum <"$path") || refuse "could not compute the SHA-256 of $label"
    digest=${digest%% *}
  else
    [[ -d "$path" ]] || refuse "$label is not a directory"
    [[ -f "$path/index.html" ]] || refuse "$label holds no regular file index.html: it is no build of Dispatch's web app"
    digest=$(tree_sha256 "$path") ||
      refuse "could not compute the SHA-256 of $label: a file or directory in it cannot be read"
  fi
  printf -v "$1" '%s' "$path"
  printf -v "${1}_sha256" '%s' "$digest"
}
prebuilt_input prebuilt_natsd SESSION_DELIVERY_NATSD_BIN program
prebuilt_input prebuilt_dispatch SESSION_DELIVERY_DISPATCH_BIN program
prebuilt_input prebuilt_oidc_issuer SESSION_DELIVERY_OIDC_ISSUER_BIN program
prebuilt_input prebuilt_listener SESSION_DELIVERY_LISTENER_BIN program
prebuilt_input prebuilt_legion SESSION_DELIVERY_LEGION_BIN program
[[ -z "${SESSION_DELIVERY_WEB_DIST:-}" || -n "$serve" ]] ||
  refuse "SESSION_DELIVERY_WEB_DIST=$SESSION_DELIVERY_WEB_DIST is Dispatch's web app, and only --serve serves a page; give it with --serve"
prebuilt_input prebuilt_web SESSION_DELIVERY_WEB_DIST web
readonly prebuilt_natsd prebuilt_dispatch prebuilt_oidc_issuer prebuilt_listener prebuilt_legion prebuilt_web
readonly prebuilt_natsd_sha256 prebuilt_dispatch_sha256 prebuilt_oidc_issuer_sha256 prebuilt_listener_sha256 prebuilt_legion_sha256 prebuilt_web_sha256

[ -n "${LEGION_TEST_PG_DSN:+set}" ] ||
  refuse "LEGION_TEST_PG_DSN is required: a loopback Postgres with pgvector (postgres://<user>@127.0.0.1:<port>/<db>?sslmode=disable). The run starts no database; docs/solutions/testing/the-real-dispatch-stack-runs-inside-a-legion-pod-with-no-postgres-no-docker-and-no-root-INFRA-42.md starts one without root."
# The DSN itself is read by libpq alone, further down: run_database_url_env reads which host it
# names, and rebuilds it to name this run's own database.
[ -r "$model_key_file" ] ||
  refuse "the model key file $model_key_file is not readable: both sessions run their turns on it (SESSION_DELIVERY_MODEL_KEY_FILE names another)"
# Read into a shell variable that is never exported: isolated_exec hands it to the two sessions'
# own environment alone. Its contents are never printed; only its being empty is checked.
anthropic_key=$(<"$model_key_file")
[ -n "$anthropic_key" ] || refuse "the model key file $model_key_file is empty"
# go builds each Go part no prebuilt input names, so a run with all five needs none.
tools=(bun jq curl socat setsid psql git tar mkfifo python3)
[[ -n "$prebuilt_natsd" && -n "$prebuilt_dispatch" && -n "$prebuilt_oidc_issuer" &&
   -n "$prebuilt_listener" && -n "$prebuilt_legion" ]] ||
  tools=(go "${tools[@]}")
for tool in "${tools[@]}"; do
  command -v "$tool" >/dev/null 2>&1 || refuse "$tool is required and is not on PATH"
done
socat_help=$(socat -h 2>/dev/null || true)
[[ "$socat_help" == *"ACCEPT-FD:"* ]] ||
  refuse "socat $(socat -V 2>/dev/null | sed -n 's/^socat version \([^ ]*\).*/\1/p') has no ACCEPT-FD address (socat 1.8.0 or later): the proxies serve on a held socket"
omp=${SESSION_DELIVERY_OMP:-$(command -v omp || true)}
if [ -z "$omp" ] && [ -x /opt/omp/bin/omp ]; then omp=/opt/omp/bin/omp; fi
[[ -n "$omp" && -x "$omp" ]] || refuse "no Oh My Pi: set SESSION_DELIVERY_OMP (omp is not on PATH and /opt/omp/bin/omp is absent)"
model=${SESSION_DELIVERY_MODEL:-claude-haiku-4-5}
# The worker image's pin, which is the Claude Code a Legion pane runs, so the proof runs the same
# one; SESSION_DELIVERY_CLAUDE_CODE names another.
claude_pin=$(jq -r '.dependencies["@anthropic-ai/claude-code"]' \
  "$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/../.." && pwd -P)/packages/daemon/docker/claude-code/package.json" 2>/dev/null) ||
  refuse "could not read the worker image's Claude Code pin from packages/daemon/docker/claude-code/package.json"
[[ "$claude_pin" =~ ^[0-9]+\.[0-9]+\.[0-9]+$ ]] ||
  refuse "the worker image's Claude Code pin is '$claude_pin', not a version: packages/daemon/docker/claude-code/package.json"
claude_version=${SESSION_DELIVERY_CLAUDE_CODE:-$claude_pin}
heartbeat_ms=${SESSION_DELIVERY_HEARTBEAT_MS:-10000}
settle_s=${SESSION_DELIVERY_SETTLE_S:-60}
hold_s=${SESSION_DELIVERY_HOLD_S:-15}
for value in "$heartbeat_ms" "$settle_s" "$hold_s"; do
  [[ "$value" =~ ^[1-9][0-9]*$ ]] || refuse "SESSION_DELIVERY_HEARTBEAT_MS, _SETTLE_S and _HOLD_S take positive integers, not '$value'"
done

repo_root=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/../.." && pwd -P)
readonly repo_root
readonly held_port="$repo_root/scripts/e2e/lib/held-port.py"
# lib/loopback-dsn.sh for run_database_url_env, the helper a proof that writes a PostgreSQL server
# reads its caller's DSN with, and psql_env, which runs psql on that DSN by its variable's name,
# and lib/port-file.sh for read_port_file, which this proof's own await_port_file waits with.
# Neither file reads a variable of this shell. This proof sources no rig: its await_port_file and
# keep_port, written for the pid map below, are its own, and lib/rig.sh defines both of those
# names and a start_held that calls its own await_port_file, so sourcing it for those DSN helpers
# would leave which await_port_file runs to the order of the two files. lib/dispatch-identity.sh
# gives the audience and principal of Dispatch's identity (dispatch_identity_audience and
# dispatch_identity_principal); sourcing it only assigns its variables and defines
# dispatch_identity_start, which this proof does not call: it starts the token's issuer itself.
# shellcheck source-path=SCRIPTDIR source=lib/loopback-dsn.sh
. "$repo_root/scripts/e2e/lib/loopback-dsn.sh"
# shellcheck source-path=SCRIPTDIR source=lib/port-file.sh
. "$repo_root/scripts/e2e/lib/port-file.sh"
# shellcheck source-path=SCRIPTDIR source=lib/omp-home.sh
. "$repo_root/scripts/e2e/lib/omp-home.sh"
# shellcheck source-path=SCRIPTDIR source=lib/dispatch-identity.sh
. "$repo_root/scripts/e2e/lib/dispatch-identity.sh"
[ -f "$repo_root/node_modules/nats/package.json" ] || refuse "$repo_root/node_modules has no nats package: run bun install in the checkout"
# The database's name is only this shell's pid and random bytes, so the run has it here, and the
# one read of the DSN runs before the builds, the services and the `create database` further
# down: the rewrite refuses every DSN the loopback guard refuses, and a DSN whose values the
# connection string cannot carry as well. Its answer is the connection string the run keeps, and
# its refusal is the line this script prints.
database="session_delivery_$$_$(od -An -N3 -tx1 /dev/urandom | tr -d ' \n')"
database_url=''
run_database_url_env database_url LEGION_TEST_PG_DSN "$database" "this run creates and force-drops a database there" || refuse "$database_url"
work=${SESSION_DELIVERY_EVIDENCE_DIR:-$(mktemp -d "${TMPDIR:-/tmp}/$me.XXXXXXXX")}
mkdir -p "$work/logs" "$work/bin" "$work/sessions" "$work/ports"
work=$(cd -- "$work" && pwd -P)
readonly work
events="$work/events.jsonl"
: >"$events"
# Dispatch's identity at listener `dispatch` (the header): the token dev-oidc-issuer mints, for
# lib/dispatch-identity.sh's audience and principal, and the file it keeps the token in, which
# cleanup removes.
readonly identity_token_file="$work/dispatch-identity-token"

# ---- processes and teardown -------------------------------------------------------------------
declare -A pid=()        # service or session label -> pid
declare -A fd=()         # session label -> the write end of its stdin fifo
cc_runtime_dir=""
keeper_socket_dir=""
# The run has its database's name from the setup step, before it creates it, so the drop in
# cleanup reads this, which the `create database` sets, and never names a database that is not
# there.
database_created=""
running() {
  local state
  [[ -r "/proc/$1/stat" ]] || return 1
  read -r _ _ state _ 2>/dev/null <"/proc/$1/stat" || return 1
  [[ "$state" != Z ]]
}
# kill_label LABEL SIGNAL: the process started under LABEL, and when it leads its own process group
# (the proxies and the sessions run under setsid), everything in that group.
kill_label() {
  local label=$1 signal=$2 p=${pid[$1]:-} group
  [[ "$p" =~ ^[1-9][0-9]*$ ]] || return 0
  group=""
  if [[ -r "/proc/$p/stat" ]]; then read -r _ _ _ _ group _ <"/proc/$p/stat" 2>/dev/null || true; fi
  if [[ "$group" == "$p" ]]; then
    kill "-$signal" -- "-$p" 2>/dev/null || true
  else
    kill "-$signal" "$p" 2>/dev/null || true
  fi
  if [[ "$signal" == KILL ]]; then
    wait "$p" 2>/dev/null || true
    unset "pid[$label]"
  fi
}
stop_label() {
  local p=${pid[$1]:-} i
  [[ -n "$p" ]] || return 0
  kill_label "$1" TERM
  for ((i = 0; i < 25; i++)); do running "$p" || break; sleep 0.2; done
  kill_label "$1" KILL
}
close_fd() {
  local f=${fd[$1]:-}
  [[ -z "$f" ]] || exec {f}>&-
  unset "fd[$1]"
}
cleanup() {
  local status=$? label
  trap - EXIT
  set +e
  for label in pi cc; do close_fd "$label"; stop_label "$label"; done
  for label in proxy-pi proxy-cc dispatch proxy-dispatch listener-shared listener-dispatch \
    dev-oidc-issuer natsd model-proxy keep-proxy-pi keep-proxy-cc keep-proxy-dispatch keep-dispatch \
    keep-listener-shared keep-listener-dispatch; do
    stop_label "$label"
  done
  # Dispatch's identity token goes with its issuer: the evidence directory is kept.
  rm -f "$identity_token_file"
  [[ -z "$cc_runtime_dir" ]] || rm -rf -- "$cc_runtime_dir"
  [[ -z "$keeper_socket_dir" ]] || rm -rf -- "$keeper_socket_dir"
  if [[ -n "$database_created" ]]; then
    psql_env LEGION_TEST_PG_DSN -X -q -v ON_ERROR_STOP=1 -c "drop database if exists \"$database\" with (force)" >/dev/null 2>&1 ||
      printf '%s: could not drop database %s\n' "$me" "$database" >&2
  fi
  printf '%s: evidence kept in %s\n' "$me" "$work"
  exit "$status"
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

# Keep both Unix socket paths short: the Claude Code mod socket uses XDG_RUNTIME_DIR, and the
# bridge creates its inbox socket under TMPDIR.
cc_runtime_dir=$(umask 077 && mktemp -d /tmp/envoy-cc.XXXXXXXX) ||
  fail "could not create a private Claude Code runtime directory in /tmp"
readonly cc_runtime_dir

# Keep the keepers' Unix socket paths short even when the evidence path is long.
keeper_socket_dir=$(umask 077 && mktemp -d /tmp/envoy-keep.XXXXXXXX) ||
  fail "could not create a private keeper socket directory in /tmp"
readonly keeper_socket_dir

# isolated_exec KEEP NAME=VALUE... -- COMMAND...: replaces this subshell with COMMAND, run with no
# variable of this shell but PATH, the names KEEP lists and the assignments, which are exported
# (never put on a command line, which /proc shows every local user). It closes every session's
# stdin fifo first, so no child holds another session's input. Run it as `(isolated_exec ...) &`.
isolated_exec() {
  local keep=" PATH $1 " name f
  shift
  for f in "${fd[@]}"; do exec {f}>&-; done
  for name in $(compgen -e); do
    [[ "$keep" == *" ${name} "* ]] || export -n "${name?}"
  done
  while [[ "$1" != "--" ]]; do export "${1?}"; shift; done
  shift
  exec "$@"
}

wait_until() {
  local deadline=$((SECONDS + $1))
  shift
  while ((SECONDS < deadline)); do
    if "$@" >/dev/null 2>&1; then return 0; fi
    sleep 0.5
  done
  "$@" >/dev/null 2>&1
}
# await LABEL LOG SECONDS COMMAND...: wait_until, failing at once with LOG's tail when LABEL's
# process exits first.
await() {
  local label=$1 log=$2 limit=$3 deadline=$((SECONDS + $3))
  shift 3
  while ((SECONDS < deadline)); do
    if "$@" >/dev/null 2>&1; then return 0; fi
    running "${pid[$label]:-0}" || fail "$label exited: $(tail -n 5 "$log" | tr '\n' ' ')"
    sleep 0.5
  done
  "$@" >/dev/null 2>&1 || fail "timed out after ${limit}s waiting for $label: $(tail -n 5 "$log" | tr '\n' ' ')"
}
# ---- ports ------------------------------------------------------------------------------------
# Every server's port is held from the kernel's choice until it serves (lib/held-port.py), so no
# other process can take it in between. A server that restarts in a window serves on a copy of a
# keeper's socket, so the restart serves the same port. Between two servers a kept port still
# listens and nothing answers (the kernel queues the connection), so every poll of one carries a
# timeout (curl --max-time, read -t) and takes the timeout for down.

# await_port_file LABEL FILE VAR: waits (read_port_file, lib/port-file.sh) for FILE, the port file
# held-port.py writes for LABEL's process, and assigns VAR its port. The locals' names are ones no
# caller passes.
await_port_file() {
  local _apf_label=$1 _apf_file=$2 _apf_var=$3 _apf_status=0
  read_port_file "$_apf_file" "${pid[$_apf_label]}" "$_apf_var" || _apf_status=$?
  case $_apf_status in
  0) ;;
  1) fail "$_apf_label exited before it held a port: $(tail -n 5 "$work/logs/$_apf_label.log" | tr '\n' ' ')" ;;
  *) fail "timed out after ${port_file_seconds}s waiting for $_apf_label to hold a port" ;;
  esac
}
# keep_port LABEL VAR: the keeper LABEL (held-port.py keep), which holds one socket listening on
# 127.0.0.1 for the whole run and hands a copy to each server started with
# `held-port.py exec --from $keeper_socket_dir/LABEL.sock`; assigns VAR its port.
keep_port() {
  rm -f "$work/ports/$1.port"
  (isolated_exec "" -- python3 "$held_port" keep --port-file "$work/ports/$1.port" --socket "$keeper_socket_dir/$1.sock") \
    >>"$work/logs/$1.log" 2>&1 &
  pid[$1]=$!
  await_port_file "$1" "$work/ports/$1.port" "$2"
}
# reported_port LOG PATTERN VAR: assigns VAR the port a process that bound port 0 itself reported,
# the digits right after the first match of the extended regular expression PATTERN in LOG. It
# fails while LOG holds no such line, so it is also the poll that waits for one.
reported_port() {
  local match
  match=$(grep -m1 -oE -- "$2[0-9]+" "$1" 2>/dev/null) || return 1
  printf -v "$3" '%s' "${match##*[!0-9]}"
}
# pick_port VAR: a loopback port nothing answers on, below the kernel's ephemeral range (which
# every connection's own local port comes from) and new to this run. Only for a server that can
# only bind a number it is given: a --build-from listener that takes no ENVOY_LISTEN_FD.
picked_ports=" "
pick_port() {
  local candidate i low
  read -r low _ </proc/sys/net/ipv4/ip_local_port_range
  ((low > 11000)) || fail "the kernel's ephemeral range starts at ${low}, leaving no ports below it above 10000"
  for ((i = 0; i < 100; i++)); do
    candidate=$((10000 + RANDOM % (low - 10000)))
    [[ "$picked_ports" != *" ${candidate} "* ]] || continue
    (exec 3<>"/dev/tcp/127.0.0.1/$candidate") 2>/dev/null && continue
    picked_ports+="${candidate} "
    printf -v "$1" '%s' "$candidate"
    return 0
  done
  fail "no free loopback port below ${low}"
}
new_uuid() { cat /proc/sys/kernel/random/uuid; }

# ---- builds -----------------------------------------------------------------------------------
# A part a prebuilt input names is its caller's build: it is not built here, and the run uses it
# where it is in place of $work/bin/<name> or the web app's build directory. The script cannot tell
# which revision built it, so before any build command runs each one gets a line with its path and
# the SHA-256 prebuilt_input computed, for the caller to compare with the hash its own build
# recorded.
# note_prebuilt PART NAME PATH SHA256: the line for the part the variable NAME names.
note_prebuilt() { note "$1 is the caller's build, not built here: $2=$3, sha256 $4"; }
begin build
[[ -z "$prebuilt_natsd" ]] || note_prebuilt natsd SESSION_DELIVERY_NATSD_BIN "$prebuilt_natsd" "$prebuilt_natsd_sha256"
[[ -z "$prebuilt_dispatch" ]] || note_prebuilt envoy-dispatch SESSION_DELIVERY_DISPATCH_BIN "$prebuilt_dispatch" "$prebuilt_dispatch_sha256"
[[ -z "$prebuilt_oidc_issuer" ]] || note_prebuilt dev-oidc-issuer SESSION_DELIVERY_OIDC_ISSUER_BIN "$prebuilt_oidc_issuer" "$prebuilt_oidc_issuer_sha256"
[[ -z "$prebuilt_listener" ]] || note_prebuilt envoy-listener SESSION_DELIVERY_LISTENER_BIN "$prebuilt_listener" "$prebuilt_listener_sha256"
[[ -z "$prebuilt_legion" ]] || note_prebuilt "legion, the bridge," SESSION_DELIVERY_LEGION_BIN "$prebuilt_legion" "$prebuilt_legion_sha256"
[[ -z "$prebuilt_web" ]] || note_prebuilt "Dispatch's web app" SESSION_DELIVERY_WEB_DIST "$prebuilt_web" "$prebuilt_web_sha256"
tree=$repo_root
tree_label="this checkout ($(cd "$repo_root" && git rev-parse --short HEAD 2>/dev/null || echo unknown) plus the working copy)"
if [[ -n "$build_from" ]]; then
  rev=$(git -C "$repo_root" rev-parse --verify --quiet "${build_from}^{commit}") ||
    refuse "--build-from $build_from names no commit git can read"
  tree="$work/tree-${rev:0:12}"
  mkdir -p "$tree"
  git -C "$repo_root" archive "$rev" | tar -x -C "$tree" || fail "git archive $rev | tar -x failed"
  tree_label="$rev (git archive into $tree)"
fi
readonly tree
# The plugins come from the same tree, unless --plugins-from names another: the mixed rollout,
# this checkout's listeners with the plugins of an earlier release.
plugins_tree=$tree
plugins_label=$tree_label
if [[ -n "$plugins_from" ]]; then
  rev=$(git -C "$repo_root" rev-parse --verify --quiet "${plugins_from}^{commit}") ||
    refuse "--plugins-from $plugins_from names no commit git can read"
  plugins_tree="$work/plugins-tree-${rev:0:12}"
  mkdir -p "$plugins_tree"
  git -C "$repo_root" archive "$rev" | tar -x -C "$plugins_tree" ||
    fail "git archive $rev | tar -x failed"
  plugins_label="$rev (git archive into $plugins_tree)"
fi
readonly plugins_tree
# The build note, table.txt's first line and the --expect-lost verdict describe each part's source.
# Without a prebuilt input, the listener and bridge are built from the listener tree, while natsd,
# Dispatch and the identity issuer are built from this checkout.
# With any input, all three use one text that names every part's source, an input by its path
# and SHA-256, so none of them calls the caller's build the tree's. The web app is in that text
# whenever the run serves it (--serve), and such a run writes no table.txt and takes no
# --expect-lost, so the web app's source reaches the build note only. The plugins in the text are
# the plugins tree's; under --resume-plugins-from the sessions start on others, which the
# `upgrade:` note alone names.
# part_source PATH SHA256 ELSE: one part's source in that text, the caller's build at PATH when a
# prebuilt input names one, else ELSE.
part_source() {
  if [[ -n "$1" ]]; then
    printf "the caller's build %s (sha256 %s)" "$1" "$2"
  else
    printf '%s' "$3"
  fi
}
if [[ -z "$prebuilt_natsd$prebuilt_dispatch$prebuilt_oidc_issuer$prebuilt_listener$prebuilt_legion$prebuilt_web" ]]; then
  sources_note="listener and the bridge from ${tree_label}; pi-envoy and claude-envoy from ${plugins_label}; natsd, Dispatch and dev-oidc-issuer from this checkout"
  sources_table="listener and bridge ${tree_label}; plugins ${plugins_label}"
  sources_control=$tree_label
else
  sources_note="natsd: $(part_source "$prebuilt_natsd" "$prebuilt_natsd_sha256" "built from this checkout")"
  sources_note+="; envoy-dispatch: $(part_source "$prebuilt_dispatch" "$prebuilt_dispatch_sha256" "built from this checkout")"
  sources_note+="; dev-oidc-issuer: $(part_source "$prebuilt_oidc_issuer" "$prebuilt_oidc_issuer_sha256" "built from this checkout")"
  sources_note+="; envoy-listener: $(part_source "$prebuilt_listener" "$prebuilt_listener_sha256" "built from $tree_label")"
  sources_note+="; legion (the bridge): $(part_source "$prebuilt_legion" "$prebuilt_legion_sha256" "built from $tree_label")"
  [[ -z "$serve" ]] ||
    sources_note+="; Dispatch's web app: $(part_source "$prebuilt_web" "$prebuilt_web_sha256" "built from this checkout")"
  sources_note+="; the listener's port handling and the bridge's argv read from $tree_label"
  sources_note+="; pi-envoy and claude-envoy from $plugins_label"
  sources_table=$sources_note
  sources_control=$sources_note
fi
readonly sources_note sources_table sources_control
note "$sources_note"
# natsd, Dispatch and the identity issuer are this checkout's, the listener and the bridge the
# listener tree's. Each one's path is its prebuilt input, else $work/bin/<name>, where it is built
# here, its output in build-head.log or build-tree.log.
natsd_bin=${prebuilt_natsd:-$work/bin/natsd}
dispatch_bin=${prebuilt_dispatch:-$work/bin/envoy-dispatch}
oidc_issuer_bin=${prebuilt_oidc_issuer:-$work/bin/dev-oidc-issuer}
listener_bin=${prebuilt_listener:-$work/bin/envoy-listener}
legion_bin=${prebuilt_legion:-$work/bin/legion}
readonly natsd_bin dispatch_bin oidc_issuer_bin listener_bin legion_bin
if [[ -z "$prebuilt_natsd" || -z "$prebuilt_dispatch" || -z "$prebuilt_oidc_issuer" ]]; then
  (cd "$repo_root/packages/envoy" &&
    { [[ -n "$prebuilt_natsd" ]] || go build -o "$natsd_bin" ./internal/testnats/cmd/natsd; } &&
    { [[ -n "$prebuilt_dispatch" ]] || go build -o "$dispatch_bin" ./cmd/dispatch; } &&
    { [[ -n "$prebuilt_oidc_issuer" ]] || go build -o "$oidc_issuer_bin" ./cmd/dev-oidc-issuer; }) >"$work/logs/build-head.log" 2>&1 ||
    fail "natsd, Dispatch or dev-oidc-issuer did not build; see $work/logs/build-head.log"
fi
if [[ -z "$prebuilt_listener" || -z "$prebuilt_legion" ]]; then
  ({ [[ -n "$prebuilt_listener" ]] || (cd "$tree/packages/envoy" && go build -o "$listener_bin" ./cmd/listener); } &&
    { [[ -n "$prebuilt_legion" ]] || (cd "$tree/packages/daemon" && go build -o "$legion_bin" ./cmd/legion); }) >"$work/logs/build-tree.log" 2>&1 ||
    fail "the listener or legion did not build from $tree; see $work/logs/build-tree.log"
fi
(cd "$tree" && bun install --frozen-lockfile) >"$work/logs/bun-install.log" 2>&1 ||
  fail "bun install in $tree failed; see $work/logs/bun-install.log"
if [[ "$plugins_tree" != "$tree" ]]; then
  (cd "$plugins_tree" && bun install --frozen-lockfile) >"$work/logs/bun-install-plugins.log" 2>&1 ||
    fail "bun install in $plugins_tree failed; see $work/logs/bun-install-plugins.log"
fi
# pi-envoy packed as the release packs it (that tree's lib/pack-plugin.sh) and unpacked as the
# worker image unpacks it, so `-e` loads what a Legion pane loads.
tarball=$(bash "$plugins_tree/scripts/e2e/lib/pack-plugin.sh" pi-envoy "$work/pack" 2>"$work/logs/pack-pi-envoy.log") ||
  fail "pi-envoy did not pack; see $work/logs/pack-pi-envoy.log"
mkdir -p "$work/pi-envoy"
tar xzf "$tarball" -C "$work/pi-envoy" --strip-components=1
pi_plugin="$work/pi-envoy/dist/envoy.js"
[ -r "$pi_plugin" ] || fail "the packed pi-envoy holds no dist/envoy.js"
# claude-envoy built from the plugins tree (`scripts/build.ts --out`), since a pull request's tree
# carries no fresh dist/ or legion/; a revision whose build.ts takes no --out predates that and
# committed both, so its own package directory is the plugin.
if grep -q -- '--out <dir>' "$plugins_tree/packages/claude-envoy/scripts/build.ts"; then
  claude_plugin="$work/claude-envoy"
  (cd "$plugins_tree" && bun packages/claude-envoy/scripts/build.ts --out "$claude_plugin") >"$work/logs/build-claude-envoy.log" 2>&1 ||
    fail "claude-envoy did not build from $plugins_tree; see $work/logs/build-claude-envoy.log"
else
  claude_plugin="$plugins_tree/packages/claude-envoy"
fi
[ -r "$claude_plugin/dist/envoy-channel.js" ] || fail "$claude_plugin has no dist/envoy-channel.js"
# Dispatch's web app, for --serve alone: a run that drives the windows needs no page, and the
# build takes a minute. It is this checkout's, as Dispatch itself is: the caller's build
# SESSION_DELIVERY_WEB_DIST names, served where it is, or else `bun run build:web` here, which
# writes it to packages/dispatch/web/dist. DISPATCH_WEB_DIST then names it.
web_dist="$work/web-dist"
if [[ -n "$prebuilt_web" ]]; then
  web_dist=$prebuilt_web
elif [[ -n "$serve" ]]; then
  (cd "$repo_root/packages/dispatch" && bun run build:web) >"$work/logs/build-web.log" 2>&1 ||
    fail "Dispatch's web app did not build; see $work/logs/build-web.log"
  web_dist="$repo_root/packages/dispatch/web/dist"
  [ -r "$web_dist/index.html" ] || fail "$web_dist holds no index.html after bun run build:web"
  note "Dispatch's web app built into $web_dist"
fi
# use_plugins PI_JS CLAUDE_DIR: what the next start_pi and start_cc load. The Claude Code plugin
# directories and the MCP config name the directory, so both follow it.
use_plugins() {
  pi_plugin=$1
  claude_plugin=$2
  plugin_dirs=(--plugin-dir "$claude_plugin")
  [ -d "$claude_plugin/legion" ] && plugin_dirs+=(--plugin-dir "$claude_plugin/legion")
  return 0
}
# --resume-plugins-from: the sessions start on <rev>'s plugins and are resumed on this run's, so
# one session's own life crosses the release. Both sets are built before anything starts, since a
# build between the SIGKILL and the resume would hold the sessions down for minutes.
pi_plugin_after=$pi_plugin
claude_plugin_after=$claude_plugin
upgrade_label=""
if [[ -n "$resume_plugins_from" ]]; then
  before_rev=$(git -C "$repo_root" rev-parse --verify --quiet "${resume_plugins_from}^{commit}") ||
    refuse "--resume-plugins-from $resume_plugins_from names no commit git can read"
  before_tree="$work/plugins-before-${before_rev:0:12}"
  mkdir -p "$before_tree"
  git -C "$repo_root" archive "$before_rev" | tar -x -C "$before_tree" ||
    fail "git archive $before_rev | tar -x failed"
  (cd "$before_tree" && bun install --frozen-lockfile) >"$work/logs/bun-install-before.log" 2>&1 ||
    fail "bun install in $before_tree failed; see $work/logs/bun-install-before.log"
  before_tarball=$(bash "$before_tree/scripts/e2e/lib/pack-plugin.sh" pi-envoy "$work/pack-before" 2>"$work/logs/pack-pi-envoy-before.log") ||
    fail "pi-envoy did not pack from $before_tree; see $work/logs/pack-pi-envoy-before.log"
  mkdir -p "$work/pi-envoy-before"
  tar xzf "$before_tarball" -C "$work/pi-envoy-before" --strip-components=1
  [ -r "$work/pi-envoy-before/dist/envoy.js" ] || fail "the packed pi-envoy of $before_rev holds no dist/envoy.js"
  if grep -q -- '--out <dir>' "$before_tree/packages/claude-envoy/scripts/build.ts"; then
    claude_plugin_before="$work/claude-envoy-before"
    (cd "$before_tree" && bun packages/claude-envoy/scripts/build.ts --out "$claude_plugin_before") >"$work/logs/build-claude-envoy-before.log" 2>&1 ||
      fail "claude-envoy did not build from $before_tree; see $work/logs/build-claude-envoy-before.log"
  else
    claude_plugin_before="$before_tree/packages/claude-envoy"
  fi
  [ -r "$claude_plugin_before/dist/envoy-channel.js" ] || fail "$claude_plugin_before has no dist/envoy-channel.js"
  use_plugins "$work/pi-envoy-before/dist/envoy.js" "$claude_plugin_before"
  upgrade_label="pi-envoy $(jq -r .version "$work/pi-envoy-before/package.json") and claude-envoy $(jq -r .version "$claude_plugin_before/package.json") from ${before_rev:0:12} until the resume of window a, then this run's"
fi
# The bridge argv Legion builds: claudelaunch.Argv since main moved it there, tmux/claude.go before.
replay_flag=()
for argv_source in packages/daemon/internal/claudelaunch/claudelaunch.go packages/daemon/internal/runtime/tmux/claude.go; do
  if [ -r "$tree/$argv_source" ] && grep -q -- '--replay-user-messages' "$tree/$argv_source"; then
    replay_flag=(--replay-user-messages)
  fi
done
use_plugins "$pi_plugin" "$claude_plugin"
printf '#!/bin/sh\nexec bunx --package @anthropic-ai/claude-code@%s claude "$@"\n' "$claude_version" >"$work/bin/claude"
chmod +x "$work/bin/claude"
bun_bin=$(command -v bun)
claude_reported=$(XDG_RUNTIME_DIR="$cc_runtime_dir" "$work/bin/claude" --version 2>"$work/logs/claude-version.log") ||
  fail "bunx could not run Claude Code $claude_version; see $work/logs/claude-version.log"
# A listener that takes ENVOY_LISTEN_FD serves on a keeper's socket; an earlier revision's binds the
# number it is given (PORT), so it gets a picked one.
listener_held=0
if grep -rqs --include='*.go' --exclude='*_test.go' ENVOY_LISTEN_FD "$tree/packages/envoy/cmd/listener"; then listener_held=1; fi
listener_ports="serve on kept ports (ENVOY_LISTEN_FD)"
((listener_held == 1)) || listener_ports="take no ENVOY_LISTEN_FD: each binds a picked port, again on its restart"
note "pi-envoy $(jq -r .version "$work/pi-envoy/package.json"); claude-envoy $(jq -r .version "$work/claude-envoy/package.json" 2>/dev/null || jq -r .version "$claude_plugin_after/package.json"); Claude Code ${claude_reported}; omp $("$omp" --version 2>/dev/null | head -n 1); bridge argv ${replay_flag[*]:-without --replay-user-messages}; the listeners ${listener_ports}"
[[ -z "$upgrade_label" ]] || note "upgrade: the sessions start on ${upgrade_label}"

# ---- services ---------------------------------------------------------------------------------
begin services
# natsd binds the ports the kernel chooses (-p -1, -m -1) and reports both in its log.
(isolated_exec "" HOME="$work/nats-home" -- "$natsd_bin" -p -1 -m -1 -js -store_dir "$work/nats-store") \
  >"$work/logs/natsd.log" 2>&1 &
pid[natsd]=$!
nats_port="" monitor_port=""
await natsd "$work/logs/natsd.log" 30 reported_port "$work/logs/natsd.log" 'Listening for client connections on [^ ]*:' nats_port
await natsd "$work/logs/natsd.log" 30 reported_port "$work/logs/natsd.log" 'Starting http monitor on [^ ]*:' monitor_port
nats_url="nats://127.0.0.1:${nats_port}"
nats_monitor="http://127.0.0.1:${monitor_port}"
nats_ready() { curl -fsS --max-time 2 "${nats_monitor}/healthz" | jq -e '.status == "ok"'; }
await natsd "$work/logs/natsd.log" 30 nats_ready

# Dispatch's identity at listener `dispatch` (the header): the issuer runs for the whole run, since
# its key lives in its memory alone, so listener `dispatch`'s restart in window d verifies against
# it as its first start did. It binds a loopback port of its own and reports its URL.
(isolated_exec "" -- "$oidc_issuer_bin" --token "${dispatch_identity_audience}=${dispatch_identity_principal}=${identity_token_file}") \
  >>"$work/logs/dev-oidc-issuer.log" 2>&1 &
pid[dev-oidc-issuer]=$!
await dev-oidc-issuer "$work/logs/dev-oidc-issuer.log" 60 grep -q 'issuer listening url=' "$work/logs/dev-oidc-issuer.log"
issuer_url=$(sed -n 's/.*issuer listening url=\([^ ]*\).*/\1/p' "$work/logs/dev-oidc-issuer.log" | head -n 1)
[ -n "$issuer_url" ] || fail "dev-oidc-issuer reported no URL in $work/logs/dev-oidc-issuer.log"
await dev-oidc-issuer "$work/logs/dev-oidc-issuer.log" 30 test -s "$identity_token_file"
note "dev-oidc-issuer (pid ${pid[dev-oidc-issuer]}) at ${issuer_url}: Dispatch's token for ${dispatch_identity_principal}, audience ${dispatch_identity_audience}, in ${identity_token_file}"
# The shared token of listener `dispatch`, for the script's own calls through it (listener_post).
listener_token=$(od -An -N24 -tx1 /dev/urandom | tr -d ' \n')

# Each listener, Dispatch and each proxy restarts in a window, and the sessions' envoy.json and
# Dispatch's environment name their ports before they first start: each serves on a keeper's port.
declare -A listener_port=() proxy_port=()
for name in shared dispatch; do
  if ((listener_held == 1)); then
    keep_port "keep-listener-$name" "listener_port[$name]"
  else
    pick_port "listener_port[$name]"
  fi
done
for label in proxy-pi proxy-cc proxy-dispatch; do keep_port "keep-$label" "proxy_port[$label]"; done
dispatch_port=""
keep_port keep-dispatch dispatch_port
listener_url() { printf 'http://127.0.0.1:%s' "${listener_port[$1]}"; }
dispatch_url="http://127.0.0.1:${dispatch_port}"

listener_ready() { curl -fsS --max-time 2 "$(listener_url "$1")/healthz" | jq -e '.status == "healthy"'; }
# start_listener NAME: listener NAME on its kept port. Listener `dispatch`, the one Dispatch sends
# through, also names Dispatch's principal, verifies the issuer's tokens and takes the run's shared
# token (the header), on its first start and on its restart in window d alike; a note then quotes
# its start line that names whose sends may carry the source dispatch.
start_listener() {
  local name=$1 marks
  local -a listener_cmd=("$listener_bin") identity=()
  if ((listener_held == 1)); then
    listener_cmd=(python3 "$held_port" exec --from "$keeper_socket_dir/keep-listener-$name.sock" --fd-env ENVOY_LISTEN_FD -- "${listener_cmd[@]}")
  fi
  [[ "$name" != dispatch ]] || identity=(ENVOY_API_TOKEN="$listener_token" ENVOY_OIDC_ISSUER="$issuer_url"
    ENVOY_OIDC_AUDIENCE="$dispatch_identity_audience" ENVOY_DISPATCH_PRINCIPAL="$dispatch_identity_principal")
  (isolated_exec "" HOME="$work/listener-$name-home" PORT="${listener_port[$name]}" ENVOY_LISTEN_HOST=127.0.0.1 \
    ENVOY_MACHINE_ID="$name" NATS_URLS="$nats_url" "${identity[@]}" -- "${listener_cmd[@]}") \
    >>"$work/logs/listener-$name.log" 2>&1 &
  pid[listener-$name]=$!
  await "listener-$name" "$work/logs/listener-$name.log" 90 listener_ready "$name"
  note "listener $name (pid ${pid[listener-$name]}) healthy at $(listener_url "$name")"
  if [[ "$name" == dispatch ]]; then
    marks=$(jq -rR 'fromjson? | select((.msg? // "") | startswith("listener role marks: ")) | .msg' \
      "$work/logs/listener-$name.log" | tail -n 1)
    note "listener dispatch names Dispatch's principal ${dispatch_identity_principal} (ENVOY_DISPATCH_PRINCIPAL); its start line: ${marks:-none}"
  fi
}
start_listener shared
start_listener dispatch

# proxy_ready PORT: a connection to PORT reads natsd's INFO line within 2 s, so the proxy there
# accepts and forwards (a kept port with no proxy accepts the connection and sends nothing).
proxy_ready() {
  local word=""
  (exec 3<>"/dev/tcp/127.0.0.1/$1" && read -r -t 2 -N 4 word <&3 && [[ "$word" == INFO ]]) 2>/dev/null
}
# start_proxy LABEL: socat forwarding to natsd from the socket the keeper keep-LABEL holds
# (ACCEPT-FD; held-port.py names the descriptor PROXY_LISTEN_FD, which socat does not read), one
# fork per connection, in a process group of its own (setsid and held-port.py exec in place), so
# one SIGKILL to the group cuts every connection through it and the keeper keeps the port.
start_proxy() {
  local label=$1 group
  (isolated_exec "" -- setsid python3 "$held_port" exec --from "$keeper_socket_dir/keep-$label.sock" --fd-env PROXY_LISTEN_FD -- \
    socat "ACCEPT-FD:3,fork" "TCP:127.0.0.1:${nats_port}") >>"$work/logs/$label.log" 2>&1 &
  pid[$label]=$!
  await "$label" "$work/logs/$label.log" 10 proxy_ready "${proxy_port[$label]}"
  read -r _ _ _ _ group _ <"/proc/${pid[$label]}/stat"
  [[ "$group" == "${pid[$label]}" ]] || fail "$label (pid ${pid[$label]}) is not in a process group of its own"
}
start_proxy proxy-pi
start_proxy proxy-cc

psql_env LEGION_TEST_PG_DSN -X -q -v ON_ERROR_STOP=1 -c "create database \"$database\"" >/dev/null || fail "could not create database $database in LEGION_TEST_PG_DSN"
database_created=1
agent_token=$(od -An -N24 -tx1 /dev/urandom | tr -d ' \n')
signing_key=$(od -An -N32 -tx1 /dev/urandom | tr -d ' \n')
mkdir -p "$web_dist"
dispatch_ready() { curl -fsS --max-time 2 "${dispatch_url}/healthz" | jq -e '.ok and .nats'; }
# The subshell turns xtrace off before it expands the database, signing and RUM settings, so a
# run under `bash -x` does not trace their values into Dispatch's log.
start_dispatch() {
  (
    set +x
    rum_env=()
    if [[ -n "$serve" ]]; then
      for setting in DISPATCH_RUM_APPLICATION_ID DISPATCH_RUM_CLIENT_TOKEN DISPATCH_RUM_SITE DISPATCH_RUM_ENV DISPATCH_TEST_RUM_INTAKE_ORIGIN; do
        [[ -z "${!setting:-}" ]] || rum_env+=("$setting=${!setting}")
      done
    fi
    isolated_exec "" HOME=/nonexistent XDG_CONFIG_HOME=/nonexistent XDG_DATA_HOME=/nonexistent \
      DATABASE_URL="$database_url" DISPATCH_AGENT_TOKEN="$agent_token" DISPATCH_IDENTITY=header:X-Dispatch-User \
      DISPATCH_IDENTITY_HEADER_TRUSTED=1 DISPATCH_LISTEN_HOST=127.0.0.1 DISPATCH_PORT="$dispatch_port" \
      DISPATCH_SERVER_URL="$dispatch_url" DISPATCH_SIGNING_KEY="$signing_key" DISPATCH_WEB_DIST="$web_dist" \
      ENVOY_URL="$(listener_url dispatch)" NATS_URLS="nats://127.0.0.1:${proxy_port[proxy-dispatch]}" "${rum_env[@]}" \
      ENVOY_ACCOUNT_TOKEN_FILE="$identity_token_file" -- \
      python3 "$held_port" exec --from "$keeper_socket_dir/keep-dispatch.sock" --fd-env DISPATCH_LISTEN_FD -- "$dispatch_bin"
  ) \
    >>"$work/logs/dispatch.log" 2>&1 &
  pid[dispatch]=$!
  await dispatch "$work/logs/dispatch.log" 120 dispatch_ready
  note "Dispatch (pid ${pid[dispatch]}) serving ${dispatch_url}, with NATS; it presents its identity to listener dispatch: ENVOY_ACCOUNT_TOKEN_FILE ${identity_token_file}, a token of $(wc -c <"$identity_token_file") bytes for ${dispatch_identity_principal}"
}
start_proxy proxy-dispatch
start_dispatch

# --log-model-requests: a logging reverse proxy in front of the model gateway, so what a turn asks
# the model is evidence of its own. It appends one JSON line per request: the time, the method,
# the path, the request's header NAMES, the model and thinking configuration the body carries, how
# many tools and messages it holds, and the status it was answered. No header value and no message
# text is ever written, so the log holds neither the model key nor a conversation. It binds port 0
# and reports the port it got, as natsd does. It forwards to the model gateway ANTHROPIC_BASE_URL
# names, which --log-model-requests requires.
readonly model_proxy_js='
import http from "node:http";
import https from "node:https";
import { appendFileSync } from "node:fs";
const upstream = new URL(process.env.MODEL_PROXY_UPSTREAM);
const log = process.env.MODEL_PROXY_LOG;
const client = upstream.protocol === "https:" ? https : http;
const prefix = upstream.pathname.replace(/\/+$/, "");
const write = (line) => appendFileSync(log, JSON.stringify(line) + "\n");
http
  .createServer((request, response) => {
    const chunks = [];
    request.on("data", (chunk) => chunks.push(chunk));
    request.on("end", () => {
      const body = Buffer.concat(chunks);
      let call = {};
      try {
        const sent = JSON.parse(body.toString("utf8"));
        call = {
          model: sent.model,
          thinking: sent.thinking,
          output_config: sent.output_config,
          effort: sent.effort,
          stream: sent.stream,
          max_tokens: sent.max_tokens,
          tools: Array.isArray(sent.tools) ? sent.tools.length : undefined,
          messages: Array.isArray(sent.messages) ? sent.messages.length : undefined,
        };
      } catch {
        call = { body: "not JSON" };
      }
      const at = new Date().toISOString();
      const names = Object.keys(request.headers).sort();
      const seen = { at, method: request.method, path: request.url, header_names: names, call };
      const forwarded = client.request(
        {
          protocol: upstream.protocol,
          host: upstream.hostname,
          port: upstream.port,
          path: prefix + request.url,
          method: request.method,
          headers: { ...request.headers, host: upstream.host },
        },
        (answer) => {
          write({ ...seen, status: answer.statusCode });
          response.writeHead(answer.statusCode, answer.headers);
          answer.pipe(response);
        }
      );
      forwarded.on("error", (error) => {
        write({ ...seen, error: String(error) });
        response.writeHead(502, { "content-type": "text/plain" });
        response.end(String(error));
      });
      forwarded.end(body);
    });
  })
  .listen(0, "127.0.0.1", function () {
    console.log("model request proxy listening on 127.0.0.1:" + this.address().port);
  });
'
model_proxy_url=""
model_proxy_log="$work/logs/model-requests.jsonl"
if [[ -n "$log_model_requests" ]]; then
  : >"$model_proxy_log"
  model_proxy_port=""
  (isolated_exec "" HOME="$work/bun-home" TMPDIR="$work" MODEL_PROXY_UPSTREAM="${ANTHROPIC_BASE_URL}" \
    MODEL_PROXY_LOG="$model_proxy_log" -- bun -e "$model_proxy_js") >>"$work/logs/model-proxy.log" 2>&1 &
  pid[model-proxy]=$!
  await model-proxy "$work/logs/model-proxy.log" 30 reported_port "$work/logs/model-proxy.log" \
    'model request proxy listening on 127.0.0.1:' model_proxy_port
  model_proxy_url="http://127.0.0.1:${model_proxy_port}"
  note "model request proxy (pid ${pid[model-proxy]}) at ${model_proxy_url}; every request logged to ${model_proxy_log}"
fi

# The person this run acts as. Dispatch runs with DISPATCH_IDENTITY=header:X-Dispatch-User and
# DISPATCH_IDENTITY_HEADER_TRUSTED=1, so whoever that header names is that person, with no sign-in:
# the run's own requests carry it, and so must a browser opening the page under --serve.
readonly dispatch_person=live-delivery
# dispatch_user METHOD PATH [BODY]: a request as that person (the trusted header).
dispatch_user() {
  curl -sS --max-time 20 -X "$1" -H 'Content-Type: application/json' -H "X-Dispatch-User: ${dispatch_person}" \
    ${3:+-d "$3"} -w '\n%{http_code}' "${dispatch_url}$2"
}
# dispatch_agent METHOD PATH BODY: a request as the session live-delivery-driver (the agent token,
# which reaches curl on standard input, in no command line).
dispatch_agent() {
  printf 'Authorization: Bearer %s' "$agent_token" |
    curl -sS --max-time 20 -X "$1" -H 'Content-Type: application/json' -H @- \
      -d "$(jq -c '. + {actor: {kind: "session", id: "live-delivery-driver"}}' <<<"$3")" -w '\n%{http_code}' "${dispatch_url}$2"
}
answer_ok() { [[ "${1##*$'\n'}" == 2?? ]]; }
answer_body() { printf '%s' "${1%$'\n'*}"; }

answer=$(dispatch_user POST /api/v1/projects '{"key":"LIVE","name":"Live delivery"}')
answer_ok "$answer" || fail "Dispatch refused the project: $answer"
answer=$(dispatch_user POST /api/v1/issues '{"project":"LIVE","title":"The followed issue"}')
answer_ok "$answer" || fail "Dispatch refused the followed issue: $answer"
followed_issue=$(answer_body "$answer" | jq -r .key)
answer=$(dispatch_user POST /api/v1/issues '{"project":"LIVE","title":"Direct messages"}')
answer_ok "$answer" || fail "Dispatch refused the messages issue: $answer"
message_issue=$(answer_body "$answer" | jq -r .key)
# issue_topic_of KEY: the topic of every event of issue KEY in the form --issue-topic-form names.
issue_topic_of() {
  if [[ $issue_topic_form == new ]]; then
    printf 'notifications.dispatch.issue.%s.%s.>' "${1%%-*}" "$1"
  else
    printf 'notifications.dispatch.issue.%s.>' "$1"
  fi
}
issue_topic=$(issue_topic_of "$followed_issue")
note "Dispatch issues: ${followed_issue} (followed, ${issue_topic}) and ${message_issue} (direct messages)"
second_topic=""
second_issue=""
if [[ -n "$second_followed_issue" ]]; then
  # force: its title overlaps the first followed issue's, which Dispatch's duplicate check refuses
  # with POSSIBLE_DUPLICATE (internal/dispatch/api/issue_create.go); the overlap is deliberate here.
  answer=$(dispatch_user POST /api/v1/issues '{"project":"LIVE","title":"The second followed issue","force":true}')
  answer_ok "$answer" || fail "Dispatch refused the second followed issue: $answer"
  second_issue=$(answer_body "$answer" | jq -r .key)
  second_topic=$(issue_topic_of "$second_issue")
  note "second followed issue ${second_issue} (${second_topic}): both sessions follow two issue topics and a role"
fi

# ---- the sessions -----------------------------------------------------------------------------
declare -A sid=() transcript=() transcripts=() launches=() role=() home=()
# transcript[LABEL] is the transcript the session writes now, which a resume and cc_transcript
# name; transcripts[LABEL] is every transcript that label has had, oldest first, one per line.
# A session the run replaces writes a new one (window h replaces the Claude Code session), and the
# counting reads them all, so the windows before the replacement are still counted and the run is
# judged as a whole.
add_transcript() {
  local label=$1 file=$2 known
  transcript[$label]=$file
  while IFS= read -r known; do
    [[ "$known" != "$file" ]] || return 0
  done <<<"${transcripts[$label]:-}"
  if [[ -n "${transcripts[$label]:-}" ]]; then
    transcripts[$label]+=$'\n'$file
  else
    transcripts[$label]=$file
  fi
}
# transcript_list LABEL: every transcript the label has had, oldest first, on one line.
transcript_list() { printf '%s' "${transcripts[$1]:-}" | tr '\n' ' '; }
run_id="$(od -An -N2 -tx1 /dev/urandom | tr -d ' \n')"
role[pi]="live-delivery-pi-${run_id}"
role[cc]="live-delivery-cc-${run_id}"
# The one team topic both sessions follow. notifications.team.> is a stream subject, so a message
# published to it while a session is down waits in that session's own consumer until it returns.
readonly team_topic="notifications.team.live-delivery-${run_id}"
note "the run's team topic is ${team_topic}; the setup prompt makes both sessions follow it"
readonly pi_note="This session is an automated delivery test. Do exactly what the user's first message says, using the Envoy tools it names. After that, answer every message and every Envoy card with the single word ok, and call no tools."
readonly cc_note="This session is an automated delivery test. Do exactly what the user's first message says, using the Envoy tools it names. After that, answer every message with exactly one line, WAITING for test events, and call no tools."
# The caller's native-module cache (omp_natives_dir, lib/omp-home.sh), which each session's home links.
natives=$(omp_natives_dir)

# prepare_session LABEL: the session's directories and its envoy.json. A run that drives the
# windows leaves Dispatch off: it publishes everything itself and no person is at a page. --serve
# names this run's own Dispatch and its agent token instead, since a person's Send from the Agents
# page reaches the session as that person's own turn only after the session's plugin asks Dispatch
# to accept that delivery attempt (acceptMessageDelivery), which a session with Dispatch off never
# asks. The file holds a token, so only its owner may read it.
prepare_session() {
  local label=$1
  home[$label]="$work/sessions/$label"
  mkdir -p "${home[$label]}/home/.config/legion" "${home[$label]}/home/.omp" "${home[$label]}/cwd" \
    "${home[$label]}/sessions" "${home[$label]}/tmp" "${home[$label]}/config"
  local config=${home[$label]}/home/.config/legion/envoy.json
  [[ "$label" == pi ]] || config=${home[$label]}/config/envoy.json
  local dispatch_section='{enabled: false}'
  [[ -z "$serve" ]] || dispatch_section='{enabled: true, serverUrl: $server, token: $token}'
  jq -n --arg url "$(listener_url shared)" --arg nats "nats://127.0.0.1:${proxy_port[proxy-$label]}" \
    --arg server "$dispatch_url" --arg token "$agent_token" \
    "{envoy: {url: \$url, natsUrls: [\$nats]}, dispatch: $dispatch_section}" >"$config"
  chmod 600 "$config"
  launches[$label]=0
}
prepare_session pi
prepare_session cc
[ -d "$natives" ] && ln -sfT "$natives" "${home[pi]}/home/.omp/natives"
# write_mcp_config: the one MCP server Claude Code loads, naming the claude-envoy the run uses now
# (use_plugins). The upgrade rewrites it before the resume, so the resumed Claude Code loads the
# new plugin's channel server rather than the one it started on.
write_mcp_config() {
  jq -n --arg bun "$bun_bin" --arg entry "$claude_plugin/dist/envoy-channel.js" --arg data "${home[cc]}/config/envoy-plugin-data" \
    '{mcpServers: {legion: {command: $bun, args: [$entry], env: {CLAUDE_PLUGIN_DATA: $data}}}}' >"${home[cc]}/config/mcp.json"
  chmod 600 "${home[cc]}/config/mcp.json"
}
write_mcp_config

rpc_send() { printf '%s\n' "$2" >&"${fd[$1]}"; }
rpc_log() { printf '%s/rpc-%s.log' "${home[$1]}" "${launches[$1]}"; }
err_log() { printf '%s/stderr-%s.log' "${home[$1]}" "${launches[$1]}"; }
rpc_frame() {
  jq -ecnR --arg type "$2" --arg id "$3" 'first(inputs | fromjson? | select(.type == $type and .id == $id))' "$(rpc_log "$1")"
}
open_stdin() {
  local label=$1 f
  rm -f "${home[$label]}/stdin"
  mkfifo "${home[$label]}/stdin"
  exec {f}<>"${home[$label]}/stdin"
  fd[$label]=$f
}

# base_url_env: the ANTHROPIC_BASE_URL both sessions get. With no proxy it is the caller's own,
# which isolated_exec keeps; --log-model-requests replaces it with the proxy in front of it, so
# every request of a session is logged and none of the script's own tools is.
base_url_env=()
[[ -z "$model_proxy_url" ]] || base_url_env=(ANTHROPIC_BASE_URL="$model_proxy_url")

# start_pi [RESUME_FILE]: omp in rpc mode with this run's pi-envoy as its only extension, in a
# process group of its own; sets sid[pi] and transcript[pi] from its get_state answer.
start_pi() {
  local resume=${1:-}
  launches[pi]=$((launches[pi] + 1))
  open_stdin pi
  local -a args=(--mode rpc --no-ui --model "anthropic/$model" --thinking off --cwd "${home[pi]}/cwd"
    --session-dir "${home[pi]}/sessions" --no-extensions --no-skills --no-rules --no-tools --no-lsp
    --no-title --append-system-prompt "$pi_note" -e "$pi_plugin")
  [[ -z "$resume" ]] || args+=(--resume "$resume")
  (isolated_exec ANTHROPIC_BASE_URL HOME="${home[pi]}/home" TMPDIR="${home[pi]}/tmp" OMP_SESSION_STORAGE=file "${base_url_env[@]}" \
    ENVOY_HEARTBEAT_MS="$heartbeat_ms" ANTHROPIC_API_KEY="$anthropic_key" -- setsid "$omp" "${args[@]}") \
    <"${home[pi]}/stdin" >"$(rpc_log pi)" 2>"$(err_log pi)" &
  pid[pi]=$!
  rpc_send pi "{\"type\":\"get_state\",\"id\":\"state-${launches[pi]}\"}"
  await pi "$(err_log pi)" 90 rpc_frame pi response "state-${launches[pi]}"
  local state
  state=$(rpc_frame pi response "state-${launches[pi]}")
  sid[pi]=$(jq -r '.data.sessionId' <<<"$state")
  add_transcript pi "$(jq -r '.data.sessionFile' <<<"$state")"
  note "omp (pid ${pid[pi]}) session ${sid[pi]}${resume:+, resumed from ${resume}}"
}

# start_cc fresh|chosen|resume: the bridge around Claude Code, in a process group of its own, with
# the argv claude.go builds; Claude Code is told its session id, so sid[cc] is ours. `fresh` picks
# a new id, `chosen` starts a new session under the id sid[cc] already holds (window h chooses it
# before the session exists), and `resume` resumes the session of that id.
start_cc() {
  local how=$1 flag=--session-id
  case $how in
  fresh) sid[cc]=$(new_uuid) ;;
  chosen) ;;
  resume) flag=--resume ;;
  *) fail "start_cc takes fresh, chosen or resume, not '$how'" ;;
  esac
  launches[cc]=$((launches[cc] + 1))
  open_stdin cc
  local keep="ANTHROPIC_BASE_URL BUN_INSTALL_CACHE_DIR"
  # Restore the session's TMPDIR for Claude Code so its temporary files stay on the issue volume.
  (cd "${home[cc]}/cwd" && isolated_exec "$keep" HOME="${home[cc]}/home" TMPDIR="$cc_runtime_dir" \
    XDG_RUNTIME_DIR="$cc_runtime_dir" CLAUDE_CONFIG_DIR="${home[cc]}/config" "${base_url_env[@]}" \
    CLAUDE_CODE_DISABLE_BACKGROUND_TASKS=1 CLAUDE_CODE_DISABLE_CRON=1 LEGION_ROLE=implementer \
    LEGION_ISSUE="$followed_issue" ENVOY_HEARTBEAT_MS="$heartbeat_ms" ANTHROPIC_API_KEY="$anthropic_key" -- \
    setsid "$legion_bin" claude-bridge -- env TMPDIR="${home[cc]}/tmp" \
    "$work/bin/claude" -p --input-format stream-json --output-format stream-json \
    --verbose "${replay_flag[@]}" --thinking-display summarized \
    --permission-mode bypassPermissions \
    --strict-mcp-config --mcp-config "${home[cc]}/config/mcp.json" "${plugin_dirs[@]}" \
    "$flag" "${sid[cc]}" --model "$model" --append-system-prompt "$cc_note") \
    <"${home[cc]}/stdin" >"$(rpc_log cc)" 2>"$(err_log cc)" &
  pid[cc]=$!
  note "legion claude-bridge (pid ${pid[cc]}) for Claude Code session ${sid[cc]} (${flag})"
}
cc_transcript() {
  local f
  for f in "${home[cc]}/config/projects"/*/"${sid[cc]}.jsonl"; do
    [[ -f "$f" ]] && { printf '%s\n' "$f"; return 0; }
  done
  return 1
}

# registered LISTENER SESSION: LISTENER holds a live registration for SESSION. The registry is one
# bucket on the bus, so every listener answers for every session, and a window reads it from a
# listener it has not stopped.
registered() { curl -fsS --max-time 5 "$(listener_url "$1")/v1/registry/$2" >/dev/null; }
follows_and_holds() {
  local label=$1
  curl -fsS --max-time 5 "$(listener_url shared)/v1/interests/${sid[$label]}" |
    jq -e --args '(.topics // []) as $t | all($ARGS.positional[]; . as $want | $t | index($want) != null)' "$issue_topic" "$team_topic" ${second_topic:+"$second_topic"} >/dev/null &&
    curl -fsS --max-time 5 "$(listener_url shared)/v1/roles/${role[$label]}" |
    jq -e --arg s "${sid[$label]}" '.holder == $s' >/dev/null
}
session_view() {
  printf 'entry %s; interest %s; role %s' \
    "$(curl -fsS --max-time 5 "$(listener_url shared)/v1/sessions" | jq -c --arg s "${sid[$1]}" 'first(.[] | select(.session_id == $s))' 2>/dev/null)" \
    "$(curl -fsS --max-time 5 "$(listener_url shared)/v1/interests/${sid[$1]}" | jq -c '.topics' 2>/dev/null)" \
    "$(curl -fsS --max-time 5 "$(listener_url shared)/v1/roles/${role[$1]}" | jq -c . 2>/dev/null)"
}

# stream_consumers WHEN VAR: assigns VAR the names of every consumer the ENVOY_NOTIFICATIONS
# stream carries, sorted and separated by one space, as natsd's monitor reports them, and fails
# the run under WHEN when that monitor cannot be read. Every reading of the stream's consumers is
# taken here: window g's, the probes its clean stop waits on, and the one the run ends with.
stream_consumers() {
  local _consumers
  _consumers=$(curl -fsS --max-time 5 "${nats_monitor}/jsz?consumers=true" |
    jq -r '[.account_details[]?.stream_detail[]? | select(.name == "ENVOY_NOTIFICATIONS") | .consumer_detail[]?.name] | sort | join(" ")') ||
    fail "could not read the stream's consumers from natsd's monitor ($1)"
  printf -v "$2" '%s' "$_consumers"
}

# session_delivery_shown WHEN: both sessions take their messages from a session consumer of their
# own, printed under WHEN and a failure when it is untrue. The listener reports `delivery` on every
# row of GET /v1/sessions, written always and never omitempty: "consumer" for a session its own
# consumer holds the stored messages of, empty for one no consumer was given. A registration that
# can be given no consumer is refused before anything is written, so a registered session that does
# not read "consumer" is one this run would otherwise count deliveries for without proving which
# path carried them.
session_delivery_shown() {
  local when=$1 label entries
  entries=$(curl -fsS --max-time 5 "$(listener_url shared)/v1/sessions" |
    jq -c --arg pi "${sid[pi]}" --arg cc "${sid[cc]}" \
      '[.[] | select(.session_id == $pi or .session_id == $cc) | {session_id, delivery}]') ||
    fail "could not read the session entries ($when)"
  note "session delivery ($when): ${entries}"
  for label in pi cc; do
    jq -e --arg s "${sid[$label]}" 'any(.[]; .session_id == $s and .delivery == "consumer")' >/dev/null <<<"$entries" ||
      fail "session $label (${sid[$label]}) does not report consumer delivery ($when): ${entries}"
  done
}

begin sessions
start_pi
start_cc fresh
setup_prompt() {
  local label=$1 subscribe=envoy_subscribe role_set=envoy_role_set
  [[ "$label" == pi ]] || { subscribe=mcp__legion__envoy_subscribe; role_set=mcp__legion__envoy_role_set; }
  local topics
  topics=$(jq -nc --args '$ARGS.positional' "$issue_topic" "$team_topic" ${second_topic:+"$second_topic"})
  jq -nc --arg m "Call ${subscribe} with topics ${topics}. Then call ${role_set} with role \"${role[$label]}\". Then reply with the single word ok." \
    '{type: "prompt", id: "setup", message: $m}'
}
rpc_send pi "$(setup_prompt pi)"
rpc_send cc "$(setup_prompt cc)"
await pi "$(err_log pi)" 240 follows_and_holds pi
note "pi: $(session_view pi)"
await cc "$(err_log cc)" 300 follows_and_holds cc
cc_file=$(cc_transcript) || fail "Claude Code wrote no transcript for ${sid[cc]} under ${home[cc]}/config/projects"
add_transcript cc "$cc_file"
note "cc: $(session_view cc); transcript ${transcript[cc]}"
session_delivery_shown "both sessions registered"

# ---- serve ------------------------------------------------------------------------------------
# cc_instance_id [PREVIOUS]: the client instance ID of the served Claude Code session.
# SIGKILL leaves the old registration behind. Exclude that instance after resuming.
cc_instance_id() {
  curl -fsS --max-time 5 "$(listener_url shared)/v1/registry/${sid[cc]}?view=registration" |
    jq -er --arg previous "${1:-}" '.client_instance_id | strings | select(length > 0 and . != $previous)'
}
if [[ -n "$serve" ]]; then
  begin serve
  restart_cc_requested=0
  trap 'restart_cc_requested=1' USR1
  printf 'Dispatch             %s\n' "$dispatch_url"
  printf 'Agents page          %s/agents\n' "$dispatch_url"
  printf 'the browser sends    X-Dispatch-User: %s\n' "$dispatch_person"
  printf '                     on every request, and is that person; nothing else signs it in\n'
  printf '                     (Dispatch runs DISPATCH_IDENTITY=header:X-Dispatch-User with\n'
  printf '                     DISPATCH_IDENTITY_HEADER_TRUSTED=1)\n'
  page_origin="built from this checkout"
  [[ -z "$prebuilt_web" ]] || page_origin="the caller's build SESSION_DELIVERY_WEB_DIST names, not built here"
  printf 'the page is          %s, %s\n' "$web_dist" "$page_origin"
  printf 'Oh My Pi session     %s\n' "${sid[pi]}"
  printf '  transcript         %s\n' "${transcript[pi]}"
  printf 'Claude Code session  %s\n' "${sid[cc]}"
  printf '  CLAUDE_CONFIG_DIR  %s\n' "${home[cc]}/config"
  printf '  transcript         %s\n' "${transcript[cc]}"
  printf 'Dispatch issues      %s (followed) and %s (direct messages)\n' "$followed_issue" "$message_issue"
  printf 'both sessions have   Dispatch on, at %s with this run'"'"'s agent token\n' "$dispatch_url"
  printf 'Dispatch database    %s\n' "$database"
  printf 'evidence             %s\n' "$work"
  if [[ -n "$model_proxy_url" ]]; then
    printf 'model requests       %s, one JSON line per request (header names, model and thinking\n' "$model_proxy_log"
    printf '                     configuration, no header value and no message text); both sessions\n'
    printf '                     reach the gateway through %s\n' "$model_proxy_url"
  fi
  printf 'restart Claude Code  kill -USR1 %s\n' "$$"
  printf 'stop it with         Ctrl-C, or kill %s: the teardown stops every process and drops the database\n' "$$"
  note "serving; this run publishes nothing and judges nothing until it is stopped"
  while true; do
    if ((restart_cc_requested)); then
      previous_cc_instance=$(cc_instance_id) ||
        fail "could not read the client instance ID for Claude Code session ${sid[cc]}"
      kill_label cc KILL
      close_fd cc
      start_cc resume
      await cc "$(err_log cc)" 300 cc_instance_id "$previous_cc_instance"
      # Requests received during the restart are already satisfied by this restart.
      restart_cc_requested=0
      note "Claude Code restart complete: session ${sid[cc]} registered again (bridge pid ${pid[cc]})"
    fi
    sleep 1
  done
fi

# ---- publishing -------------------------------------------------------------------------------
seq=0
marker=""
next_marker() {
  seq=$((seq + 1))
  printf -v marker 'LDT%s-%03dZ' "$run_id" "$seq"
}
# record DISRUPTION KIND SOURCE SESSIONS EXPECTED ANSWER: one line of events.jsonl for the marker.
record() {
  jq -nc --arg marker "$marker" --arg d "$1" --arg kind "$2" --arg source "$3" --arg sessions "$4" \
    --argjson expected "$5" --arg answer "$6" --arg at "$(date -u +%H:%M:%S.%3NZ)" \
    '{marker: $marker, disruption: $d, kind: $kind, source: $source, sessions: ($sessions | split(" ")),
      expected: $expected, answer: ($answer | .[0:2000]), at: $at}' >>"$events"
}
# listener_post LISTENER PATH BODY: POST BODY to PATH on LISTENER, printing the answer and its
# status. A call to listener `dispatch` carries the run's shared token, on curl's standard input.
listener_post() {
  local -a post=(curl -sS --max-time 20 -X POST -H 'Content-Type: application/json' -d "$3" -w '\n%{http_code}' "$(listener_url "$1")$2")
  if [[ "$1" == dispatch ]]; then
    printf 'Authorization: Bearer %s' "$listener_token" | "${post[@]}" -H @- 2>&1 || true
  else
    "${post[@]}" 2>&1 || true
  fi
}
readonly core_publish_js='
import { connect, StringCodec } from "nats";
const { LIVE_NATS_URL, LIVE_SUBJECT, LIVE_ENVELOPE } = process.env;
const nc = await connect({ servers: LIVE_NATS_URL, name: "envoy-session-delivery-publisher", timeout: 5000 });
nc.publish(LIVE_SUBJECT, StringCodec().encode(LIVE_ENVELOPE));
await nc.flush();
await nc.close();
console.log("published");
'
# core_publish TOPIC SUMMARY: the run's one core NATS publish of an Envoy envelope, which window
# g's agent subject and publish_rest's role subjects share. The envelope carries the marker the
# caller has just taken as its source event id, so the counting finds the event in a transcript,
# and every value goes in through jq. It prints what the publisher said, a failure included: the
# caller records that answer beside the marker.
core_publish() {
  local topic=$1 summary=$2 id envelope
  id=$(new_uuid)
  envelope=$(jq -nc --arg id "$id" --arg src "$marker" --arg topic "$topic" \
    --argjson at "$(date +%s%3N)" --arg summary "$summary" \
    '{event_id: $id, source: "agent", source_event_id: $src, topic: $topic,
      dedupe_key: ("envoy-session-delivery-" + $id), issued_at: $at, payload_summary: $summary, trace_id: $id}')
  (cd -- "$repo_root" && isolated_exec "" HOME="$work/bun-home" TMPDIR="$work" LIVE_NATS_URL="$nats_url" \
    LIVE_SUBJECT="$topic" LIVE_ENVELOPE="$envelope" -- bun -e "$core_publish_js") 2>&1 || true
}
text_for() { printf 'live delivery event %s (disruption %s, %s via %s)' "$marker" "$1" "$2" "$3"; }
# stored_comments: one JSON line per message the stream holds on the followed issue's subjects,
# {seq, stored, marker}, read with an ordered consumer from the stream's start.
readonly stored_js='
import { connect, StringCodec } from "nats";
const { LIVE_NATS_URL, LIVE_SUBJECT } = process.env;
const nc = await connect({ servers: LIVE_NATS_URL, name: "envoy-session-delivery-reader", timeout: 5000 });
const consumer = await nc.jetstream().consumers.get("ENVOY_NOTIFICATIONS", { filterSubjects: [LIVE_SUBJECT] });
const messages = await consumer.fetch({ max_messages: 1000, expires: 3000 });
for await (const m of messages) {
  const marker = (StringCodec().decode(m.data).match(/LDT[0-9a-f]+-[0-9]{3}Z/) ?? [""])[0];
  const stored = new Date(Math.floor(m.info.timestampNanos / 1e6)).toISOString();
  console.log(JSON.stringify({ seq: m.seq, stored, marker }));
  if (m.info.pending === 0) break;
}
await nc.close();
'
# The stream holds the comments on the subject Dispatch publishes them on, which is the old form
# whatever form the sessions follow (--issue-topic-form) until Dispatch's producers move.
stored_comments() {
  (cd -- "$repo_root" && isolated_exec "" HOME="$work/bun-home" TMPDIR="$work" LIVE_NATS_URL="$nats_url" \
    LIVE_SUBJECT="notifications.dispatch.issue.${followed_issue}.>" -- bun -e "$stored_js") 2>>"$work/logs/stored-comments.log"
}

# The window's events, in this order: Dispatch's writes (when Dispatch is up), the listener sends,
# the role publishes, then the team publish. publish_dispatch and publish_rest split them for
# window e.
publish_dispatch() {
  local d=$1 label answer text body expected n
  for n in 1 2; do
    next_marker
    text=$(text_for "$d" issue "a comment on ${followed_issue}")
    answer=$(dispatch_user POST "/api/v1/issues/${followed_issue}/comments" "$(jq -nc --arg b "$text" '{body: $b}')" 2>&1 || true)
    expected=1
    answer_ok "$answer" || expected=0
    record "$d" issue "comment-$n" "pi cc" "$expected" "$answer"
  done
  if [[ -n "$second_issue" ]]; then
    next_marker
    text=$(text_for "$d" issue "a comment on ${second_issue}")
    answer=$(dispatch_user POST "/api/v1/issues/${second_issue}/comments" "$(jq -nc --arg b "$text" '{body: $b}')" 2>&1 || true)
    expected=1
    answer_ok "$answer" || expected=0
    record "$d" issue "second-comment" "pi cc" "$expected" "$answer"
  fi
  for label in pi cc; do
    next_marker
    text=$(text_for "$d" agent "a Dispatch message")
    body=$(jq -nc --arg b "$text" --arg t "session:${sid[$label]}" '{body: $b, target: $t, delivery: "aside"}')
    answer=$(dispatch_agent POST "/api/v1/issues/${message_issue}/messages" "$body" 2>&1 || true)
    # Expected once: Dispatch sends it through listener `dispatch` on its own identity, so one it
    # records failed, a send the listener refused among them, is a miss. Window d alone, which
    # SIGKILLs that listener, expects 0 of one Dispatch could not send: an answer that is not 2xx
    # within dispatch_agent's 20 s (its listener calls wait on the down listener's kept port), or a
    # delivery it records failed with no envelope. Nothing was published for it.
    expected=1
    if [[ "$d" == d ]] && { ! answer_ok "$answer" || answer_body "$answer" |
      jq -e '(.deliveries // []) | last | . != null and .state == "failed" and .envelope_id == null' >/dev/null 2>&1; }; then
      expected=0
    fi
    record "$d" agent dispatch-message "$label" "$expected" "$answer"
  done
}
publish_rest() {
  local d=$1 via=$2 label answer text expected
  # Every event below is addressed to one session. The direct send's expectation comes from its own
  # answer: the listener stores a send to every session Envoy knows, one it holds a live
  # registration for or one only its known-session record holds (window g's cleanly stopped
  # session), and answers it 200, so it is expected once, because the session's own consumer hands
  # it over when the session returns. A 404 is a session neither store knows: the send reaches
  # nobody and is expected 0 times. Any other answer is a send that failed, which stays expected
  # once so the table shows it as a miss. The role publish's expectation comes from its own answer
  # the same way: 200 is a forward to a live holder and 202 a copy kept for a holder that is not
  # live (window g's cleanly stopped session, whose claim stands), which the registration that
  # makes it live again hands over, so both are expected once; 404 kept nothing and is expected 0
  # times, and any other answer stays expected once. The core publish on the role topic is expected
  # once in every window: the role lane forwards it to a live holder and keeps it for one that is
  # not, as the route does.
  for label in pi cc; do
    next_marker
    text=$(text_for "$d" agent "POST /v1/messages/send to listener $via")
    answer=$(listener_post "$via" /v1/messages/send "$(jq -nc --arg s "${sid[$label]}" --arg m "$text" \
      '{target_session: $s, source: "agent", source_session: "envoy-session-delivery", message: $m}')")
    expected=1
    [[ "${answer##*$'\n'}" != 404 ]] || expected=0
    record "$d" agent listener-send "$label" "$expected" "$answer"
  done
  for label in pi cc; do
    next_marker
    text=$(text_for "$d" role "POST /v1/messages/publish to listener $via")
    answer=$(listener_post "$via" /v1/messages/publish "$(jq -nc --arg t "notifications.role.${role[$label]}" --arg m "$text" \
      '{topic: $t, source: "agent", source_session: "envoy-session-delivery", message: $m}')")
    expected=1
    [[ "${answer##*$'\n'}" != 404 ]] || expected=0
    record "$d" role listener-publish "$label" "$expected" "$answer"
  done
  for label in pi cc; do
    next_marker
    text=$(text_for "$d" role "a core publish on notifications.role.${role[$label]}")
    answer=$(core_publish "notifications.role.${role[$label]}" "$text")
    record "$d" role core-publish "$label" 1 "$answer"
  done
  next_marker
  text=$(text_for "$d" team "POST /v1/messages/publish to listener $via")
  answer=$(listener_post "$via" /v1/messages/publish "$(jq -nc --arg t "$team_topic" --arg m "$text" \
    '{topic: $t, source: "agent", source_session: "envoy-session-delivery", message: $m}')")
  record "$d" team team-publish "pi cc" 1 "$answer"
}

# ---- counting ---------------------------------------------------------------------------------
# The markers every transcript a label has had holds (transcripts, add_transcript), one
# `<marker> <line>` per entry that shows the session the event: Oh My Pi's envoy-message cards and
# user messages; Claude Code's user messages (not tool results or meta lines) and the prompts it
# queued mid-turn. A marker twice in one entry counts once. The line of an entry is counted from
# the first transcript: each later one's lines are offset by the lines of all before it, which the
# session wrote earlier, so the issue-order comparison reads one rising line number per label.
# shellcheck disable=SC2016 # jq's variables, not the shell's
readonly marker_scan='[scan("LDT[0-9a-f]+-[0-9]{3}Z")] | unique | .[] as $m | "\($m) \(input_line_number)"'
# shellcheck disable=SC2016 # jq's variables, not the shell's
readonly pi_entries='def text: if type == "string" then . else (map(.text? // empty) | join("\n")) end;
  inputs | fromjson? | select((.type == "custom_message" and .customType == "envoy-message")
    or (.type == "message" and .message.role == "user")) | (.content // .message.content | text)'
readonly cc_entries='def text: if type == "string" then . else (map(select(.type? == "text") | .text) | join("\n")) end;
  inputs | fromjson? | select((.type == "user" and (.isMeta | not) and (.message.role == "user"))
    or (.type == "attachment" and .attachment.type == "queued_command"))
  | (if .type == "user" then .message.content else .attachment.prompt end | text)'
markers_in() {
  local label=$1 filter=$pi_entries file offset=0 m line
  [[ "$label" == pi ]] || filter=$cc_entries
  while IFS= read -r file; do
    [[ -n "$file" && -f "$file" ]] || continue
    while read -r m line; do
      [[ -n "$m" ]] || continue
      printf '%s %s\n' "$m" "$((offset + line))"
    done < <(jq -rnR "$filter | $marker_scan" "$file" 2>/dev/null || true)
    offset=$((offset + $(awk 'END {print NR + 0}' "$file")))
  done <<<"${transcripts[$label]:-}"
}
declare -A count=() first_line=()
tally() {
  local label m line
  count=()
  first_line=()
  for label in pi cc; do
    while read -r m line; do
      [[ -n "$m" ]] || continue
      count[$label:$m]=$((${count[$label:$m]:-0} + 1))
      [[ -n "${first_line[$label:$m]:-}" ]] || first_line[$label:$m]=$line
    done < <(markers_in "$label")
  done
}
# window_shown D: every event of window D expected once has reached each of its sessions.
window_shown() {
  local m s
  tally
  while read -r m s; do
    ((${count[$s:$m]:-0} >= 1)) || return 1
  done < <(jq -r --arg d "$1" 'select(.disruption == $d and .expected == 1) | .marker as $m | .sessions[] | "\($m) \(.)"' "$events")
}
# settle D: up to settle_s for window D's events, plus, for window e, the outbox's one-minute claim
# window, which an event the killed Dispatch had claimed waits out before the new one publishes it.
settle() {
  local d=$1 limit=$settle_s
  [[ "$d" != e ]] || limit=$((settle_s + 60))
  local deadline=$((SECONDS + limit))
  while ((SECONDS < deadline)); do
    window_shown "$d" && break
    sleep 3
  done
  if window_shown "$d"; then
    note "window $d: every event shown; holding ${hold_s}s for a repeat"
  else
    note "window $d: not every event shown after ${limit}s; holding ${hold_s}s more"
  fi
  sleep "$hold_s"
}

# ---- the disruptions --------------------------------------------------------------------------
connz_has() {
  curl -fsS --max-time 5 "${nats_monitor}/connz?subs=1&limit=1024" |
    jq -e --arg a "notifications.agent.$1" --arg b "notifications.envoy.deliver.$1" \
      'any(.connections[]; (.subscriptions_list // []) | (index($a) != null or index($b) != null))' >/dev/null
}
sessions_cut() { ! connz_has "${sid[pi]}" && ! connz_has "${sid[cc]}"; }

# stop_session_clean LABEL: LABEL's session stopped the way a clean shutdown stops it, its stdin
# reaching end of file and no signal sent, so its plugin's own shutdown runs and deregisters the
# session — which is what makes the listener delete that session's consumer.
#
#   pi  Oh My Pi's rpc host ends the session on end of file and runs its session_shutdown
#       handlers to their end, awaits and all, then exits 0 (measured on omp v18.16.0); pi-envoy's
#       handler sends the DELETE.
#   cc  the bridge closes Claude Code's stdin when its own input ends (claudebridge, SIGTERM after
#       its grace), Claude Code closes its MCP servers' stdin as it goes, and claude-envoy's
#       channel server deregisters on that end of file (process.stdin.once("end", stop)).
#
# The pid is waited for and dropped, so the teardown has nothing of it left to kill.
stop_session_clean() {
  local label=$1 p=${pid[$1]:-} i
  close_fd "$label"
  for ((i = 0; i < 150; i++)); do running "$p" || break; sleep 0.2; done
  if running "$p"; then fail "$label (pid $p) was still running 30s after its stdin reached end of file"; fi
  wait "$p" 2>/dev/null || true
  unset "pid[$label]"
}
# The probes a clean stop is waited out with, each over the stream's consumers:
#   stop_landed SESSION    the listener has acted on the DELETE the session's plugin sent as it
#                          ended — the registration is gone and so is the session's consumer
#   consumer_held SESSION  the stream carries the session's consumer again
#   no_session_consumer    the stream carries a consumer for neither session this run is running;
#                          one of a session an earlier window SIGKILLed is left out, since nothing
#                          deregistered it and the sweep takes it an hour on
stop_landed() {
  local names
  if registered shared "$1"; then return 1; fi
  stream_consumers "the clean stop of $1" names
  [[ " $names " != *" s-$1 "* ]]
}
consumer_held() {
  local names
  stream_consumers "the consumer of $1" names
  [[ " $names " == *" s-$1 "* ]]
}
no_session_consumer() {
  local names label
  stream_consumers "both sessions stopped" names
  for label in pi cc; do
    [[ " $names " != *" s-${sid[$label]} "* ]] || return 1
  done
}

declare -A disruption_name=([a]=session-restart [b]=nats-cut [c]=listener-shared [d]=listener-dispatch
  [e]=dispatch-kill [f]=none [g]=pi-clean-stop [h]=brand-new-session)
run_window() {
  local d=$1 via=dispatch
  begin "window $d (${disruption_name[$d]})"
  case $d in
  a)
    kill_label pi KILL
    close_fd pi
    kill_label cc KILL
    close_fd cc
    if registered shared "${sid[pi]}" && registered shared "${sid[cc]}"; then
      note "both sessions SIGKILLed; their registrations stay until they lapse"
    else
      note "both sessions SIGKILLed; a registration went with its process"
    fi
    publish_dispatch a
    publish_rest a "$via"
    sleep 3
    if [[ -n "$resume_plugins_from" ]]; then
      use_plugins "$pi_plugin_after" "$claude_plugin_after"
      write_mcp_config
      note "upgrade: both sessions resume on this run's pi-envoy and claude-envoy, after the window's events were stored"
    fi
    start_pi "${transcript[pi]}"
    start_cc resume
    ;;
  b)
    kill_label proxy-pi KILL
    kill_label proxy-cc KILL
    wait_until 20 sessions_cut || fail "natsd still shows a session subscribed 20s after its proxy was cut"
    note "both proxies cut; natsd shows neither session's agent or relay subscription"
    publish_dispatch b
    publish_rest b "$via"
    sleep 3
    start_proxy proxy-pi
    start_proxy proxy-cc
    note "both proxies back"
    ;;
  c)
    kill_label listener-shared KILL
    note "listener shared SIGKILLed"
    publish_dispatch c
    publish_rest c "$via"
    sleep 3
    start_listener shared
    ;;
  d)
    kill_label listener-dispatch KILL
    via=shared
    note "listener dispatch SIGKILLed; the listener sends go to shared"
    publish_dispatch d
    publish_rest d "$via"
    sleep 3
    start_listener dispatch
    ;;
  e)
    # Dispatch's own NATS connection is cut first, so its outbox cannot publish what the writes
    # commit: those events are committed before the kill and can only be published after the
    # restart, whatever the race between the outbox and the kill would otherwise decide.
    kill_label proxy-dispatch KILL
    publish_dispatch e
    kill_label dispatch KILL
    note "Dispatch's NATS connection cut, its writes made, and Dispatch SIGKILLed right after they returned"
    publish_rest e "$via"
    sleep 3
    start_proxy proxy-dispatch
    local restarted
    restarted=$(date -u +%Y-%m-%dT%H:%M:%S.%3NZ)
    start_dispatch
    settle e
    note "Dispatch restarted at ${restarted}; the stream stored window e's comments at:"
    stored_comments | jq -r --slurpfile ev "$events" '. as $s | select(any($ev[]; .disruption == "e" and .kind == "issue" and .marker == $s.marker))
      | "   \(.marker) stream seq \(.seq), stored \(.stored)"' ||
      note "could not read the stream (see $work/logs/stored-comments.log)"
    return 0
    ;;
  f)
    publish_dispatch f
    publish_rest f "$via"
    ;;
  g)
    # The clean stop dispatch://INFRA-2365 is about: Oh My Pi ends on its stdin's end of file,
    # pi-envoy deregisters the session, and the listener removes the registration and deletes the
    # session's consumer with it. The Claude Code session stays up throughout, so every event of
    # this window has one session that is there to take it live and one that is not. The resumed
    # session is given a consumer again, at the floor its delete recorded, so what the stream
    # stored while it was down reaches it once.
    local names="" was="${sid[pi]}"
    stream_consumers "window g, before the clean stop" names
    note "window g: the stream's consumers before the clean stop [${names}]"
    [[ " $names " == *" s-${was} "* ]] ||
      fail "the stream carries no consumer s-${was} for the Oh My Pi session before its clean stop: [${names}]"
    stop_session_clean pi
    wait_until 60 stop_landed "$was" || true
    stream_consumers "window g, after the clean stop" names
    if registered shared "$was"; then
      note "window g: omp exited on its stdin's end of file, and ${was} is registered still; the stream's consumers [${names}]"
      fail "the clean stop left the Oh My Pi session registered: $(session_view pi)"
    fi
    note "window g: omp exited on its stdin's end of file with no signal, and the listener acted on its plugin's DELETE — ${was} is registered no longer; the stream's consumers [${names}]"
    [[ " $names " != *" s-${was} "* ]] ||
      fail "the clean stop left the consumer s-${was} on the stream: [${names}]"
    publish_dispatch g
    publish_rest g "$via"
    sleep 3
    start_pi "${transcript[pi]}"
    [[ "${sid[pi]}" == "$was" ]] ||
      fail "the resumed Oh My Pi session is ${sid[pi]}, not the ${was} it was stopped as"
    wait_until 120 consumer_held "$was" || true
    stream_consumers "window g, after the resume" names
    note "window g: ${was} resumed from its session file; the stream's consumers [${names}]"
    [[ " $names " == *" s-${was} "* ]] ||
      fail "the resumed Oh My Pi session has no consumer s-${was} on the stream: [${names}]"
    ;;
  h)
    # The brand-new session: one whose first registration follows a message already stored for it.
    # The Claude Code session is replaced by one whose id has never registered, and the window's
    # one envelope is published on that id's own agent subject before it starts; the stream
    # captures notifications.agent.>, so it holds the message while no session of that id exists.
    # The listener must give the new session's consumer the first sequence the stream holds on
    # that subject, and the session must then receive the message once. An agent subject is one
    # session's alone, so that start is never older than the session itself. This is the case
    # sjawhar/legion#2720's replay sweep covered for a brand-new session before it was deleted.
    # The publish is a direct core publish (core_publish, the publish of publish_rest's role
    # events) rather than a POST /v1/messages/send because the listener refuses a send to a
    # session it does not know, and that nothing knew the session yet is the whole point of the
    # case. Its subject is the session's own agent subject, which publish_rest never publishes on.
    #
    # It is the last window: the replacement session follows no issue or team topic, since the
    # setup prompt that made the first one follow them ran before it existed, so a window after
    # this one would publish to a session that cannot take what it sends.
    local text answer cc_file
    kill_label cc KILL
    close_fd cc
    sid[cc]=$(new_uuid)
    note "the Claude Code session was SIGKILLed; its replacement runs under ${sid[cc]}, an id that has never registered"
    next_marker
    text=$(text_for h agent "a core publish on notifications.agent.${sid[cc]}")
    answer=$(core_publish "notifications.agent.${sid[cc]}" "$text")
    record h agent core-publish cc 1 "$answer"
    note "one envelope stored on notifications.agent.${sid[cc]} before any session of that id ran: ${answer}"
    start_cc chosen
    await cc "$(err_log cc)" 300 registered shared "${sid[cc]}"
    note "cc registered for the first time under ${sid[cc]}: $(session_view cc)"
    # The transcript appears with the session's first entry, so a session that is given nothing
    # has none: the window is judged by the count in the table, never by a missing file here.
    if wait_until "$settle_s" cc_transcript; then
      cc_file=$(cc_transcript)
      add_transcript cc "$cc_file"
      note "cc transcript ${transcript[cc]}"
    else
      note "Claude Code has written no transcript for ${sid[cc]} after ${settle_s}s; the table counts what it holds at the end"
    fi
    ;;
  esac
  settle "$d"
}

IFS=, read -r -a windows <<<"$disruptions"
for d in "${windows[@]}"; do run_window "$d"; done
# The transcript of the session cc runs as now, in case it appeared since the window that started
# it; every earlier one is already in the label's list.
if cc_file=$(cc_transcript); then add_transcript cc "$cc_file"; fi

# ---- the table --------------------------------------------------------------------------------
begin table
session_delivery_shown "the windows are over"
# Dispatch's sends as listener `dispatch` recorded them: its one request line per send (listener
# send) names the envelope's source and the status it answered, and the source dispatch is taken
# from Dispatch's principal alone, so a 200 there is a send made on Dispatch's identity.
dispatch_sends=$(jq -rR 'fromjson? | select(.msg? == "listener send" and .source? == "dispatch") | .status' \
  "$work/logs/listener-dispatch.log" | sort | uniq -c | awk '{printf "%s%s status %s", (NR > 1 ? ", " : ""), $1, $2}')
note "listener dispatch's send lines with source dispatch: ${dispatch_sends:-none}"
tally
bad=0
lost_ok=1
table="$work/table.txt"
{
  printf 'build: %s\n' "$sources_table"
  printf '%-22s %-6s %-17s %-14s %4s %4s\n' disruption kind event marker pi cc
  while IFS=$'\t' read -r m d kind source sessions expected; do
    row=""
    for label in pi cc; do
      if [[ " $sessions " == *" $label "* ]]; then
        n=${count[$label:$m]:-0}
        cell=$n
        if ((n != expected)); then
          cell="${n}!"
          bad=1
        fi
        ((expected == 1)) || cell="${cell}/0"
        if [[ "$d" == a && ",$expect_lost," == *",$kind,"* ]] && ((n != 0)); then lost_ok=0; fi
      else
        cell=-
      fi
      row+=$(printf ' %4s' "$cell")
    done
    printf '%-22s %-6s %-17s %-14s%s\n' "$d ${disruption_name[$d]}" "$kind" "$source" "$m" "$row"
  done < <(jq -r '[.marker, .disruption, .kind, .source, (.sessions | join(" ")), (.expected | tostring)] | @tsv' "$events")
  printf '(a cell is the count of entries carrying the marker in that session'"'"'s transcript; "!" marks a count other than expected; "/0" marks an event its publisher refused, expected 0 times; "-" an event not meant for that session)\n'
} >"$table"
cat "$table"

# compare_issue_order: compares, for both sessions, the order the followed issue's comments
# appear in each transcript with the order the stream stored them in. It reads published_order
# (the comment markers in stream order), written_order (the same markers in the order they were
# written, one string), stream_seq (marker -> stream sequence) and first_line (label:marker -> the
# first transcript line carrying it), prints one line per session naming what it compared, and
# sets order_ok. A marker the stream does not hold and a comment missing from a transcript each
# fail it, and so does a comparison with nothing in it while the run published comments, so the
# run can never print the order as held having compared nothing.
#
# "Did this run publish a comment of the followed issue?" is asked once, as `written` being
# empty, and everything that turns on the answer hangs off that one `if`: the empty side says why
# nothing is compared, and the other side both names a published order that differs from the
# written one (Dispatch's outbox decides it, and the run does not judge it) and compares.
#
# Of the empty side the run's event record says which case it is, and only a run has one. A
# record that was read and holds no issue event is the run whose windows publish no comment at
# all (--disruptions h alone, whose one event is neither a comment nor Dispatch's): there is
# nothing to compare, and the run says so and passes. Everything else fails the run: no record
# (the function's own unit harness sets neither events nor disruptions, so both are read with a
# default), a record holding a comment no marker of which reached written_order, and a record jq
# could not read at all, which is named with jq's own complaint rather than taken for an
# exemption. The function runs under set -u, where naming an unset variable ends the shell.
compare_issue_order() {
  local m label line last shown event_record reason status
  local -a written
  read -r -a written <<<"$written_order"
  order_ok=1
  if ((${#written[@]} == 0)); then
    event_record=${events:-}
    reason=""
    status=0
    # jq -e: 0 the record holds an issue event, 1 it holds none, anything else it could not be
    # read (a malformed line, no jq at all). An absent record answers nothing, and stays at 0.
    if [[ -s "$event_record" ]]; then
      reason=$(jq -se 'any(.[]; .kind == "issue")' "$event_record" 2>&1 >/dev/null) || status=$?
    fi
    if ((status > 1)); then
      printf 'issue order: the event record %s could not be read (jq exit %s: %s), so whether this run published a comment of %s is unknown\n' \
        "$event_record" "$status" "${reason//$'\n'/ }" "$followed_issue" | tee -a "$table"
      order_ok=0
    elif ((status == 1)); then
      printf 'issue order: no window of this run (--disruptions %s) publishes a comment of %s, so there is nothing to compare\n' \
        "${disruptions:-}" "$followed_issue" | tee -a "$table"
    else
      printf 'issue order: no comment of %s was recorded, so nothing was compared\n' "$followed_issue" | tee -a "$table"
      order_ok=0
    fi
    return
  fi
  if [[ "${published_order[*]} " != "$written_order" ]]; then
    printf 'note: Dispatch published %s'"'"'s comments in another order than they were written: written %s; stored %s\n' \
      "$followed_issue" "$written_order" "${published_order[*]}" | tee -a "$table"
  fi
  for m in "${published_order[@]}"; do
    [[ -n "${stream_seq[$m]:-}" ]] || { printf 'the stream holds no comment carrying %s\n' "$m" | tee -a "$table"; order_ok=0; }
  done
  for label in pi cc; do
    last=0
    shown=""
    for m in "${published_order[@]}"; do
      line=${first_line[$label:$m]:-}
      if [[ -z "$line" ]]; then
        printf 'issue order in %s: %s (stream seq %s) is in no transcript line\n' "$label" "$m" "${stream_seq[$m]:-?}" | tee -a "$table"
        order_ok=0
        continue
      fi
      if ((line <= last)); then
        printf 'order break in %s: %s (stream seq %s, transcript line %s) after line %s\n' "$label" "$m" "${stream_seq[$m]:-?}" "$line" "$last" | tee -a "$table"
        order_ok=0
      fi
      last=$line
      shown+=" $m@seq${stream_seq[$m]:-?}:line$line"
    done
    printf 'issue order compared in %s (%s comments):%s\n' "$label" "${#published_order[@]}" "$shown" | tee -a "$table"
  done
  if ((order_ok == 1)); then
    printf 'issue order: every comment of %s appears in its stream order in both transcripts\n' "$followed_issue" | tee -a "$table"
  fi
}

# The followed issue's comments, in each transcript, in their publish order: the order the stream
# stored them in, read back from the stream. Dispatch's outbox decides that order, and
# compare_issue_order says where it differs from the order the comments were written in.
declare -A stream_seq=()
while read -r seq_no m; do
  [[ -n "$m" ]] && stream_seq[$m]=$seq_no
done < <(stored_comments | jq -r '"\(.seq) \(.marker)"')
# Only the first followed issue's comments: the order is read back from that issue's own subject,
# and --second-followed-issue's comment is stored on another (its delivery is counted like any
# other event, above). The markers are read once, in the order they were written, and sorted by
# their stream sequence for the published order; a marker the stream does not hold sorts first,
# at 0, and compare_issue_order names it.
written_order=$(jq -r 'select(.kind == "issue" and .expected == 1 and (.source | startswith("comment-"))) | .marker' "$events" | tr '\n' ' ')
published_order=()
while read -r m; do published_order+=("$m"); done < <(
  for m in $written_order; do printf '%s %s\n' "${stream_seq[$m]:-0}" "$m"; done | sort -n | cut -d' ' -f2)
compare_issue_order
printf 'transcripts: pi %s; cc %s\n' "$(transcript_list pi)" "$(transcript_list cc)" | tee -a "$table"

# Every entry carrying a marker whose count is wrong, for the reader.
if ((bad == 1)); then
  for label in pi cc; do
    while IFS=$'\t' read -r m sessions expected; do
      [[ " $sessions " == *" $label "* ]] || continue
      ((${count[$label:$m]:-0} == expected)) && continue
      printf '%s %s: count %s, expected %s; entries:\n' "$label" "$m" "${count[$label:$m]:-0}" "$expected"
      while IFS= read -r file; do
        [[ -n "$file" && -f "$file" ]] || continue
        grep -Hn -- "$m" "$file" | cut -c1-400 | sed 's/^/   /' || true
      done <<<"${transcripts[$label]:-}"
    done < <(jq -r '[.marker, (.sessions | join(" ")), (.expected | tostring)] | @tsv' "$events")
  done >"$work/wrong-counts.txt"
  note "entries behind each wrong count: $work/wrong-counts.txt"
fi

if [[ -n "$expect_lost" ]]; then
  if ((lost_ok == 1)); then
    printf 'NEGATIVE CONTROL HOLDS: every %s event of window a counted 0 in both sessions (%s)\n' "$expect_lost" "$sources_control"
    exit 0
  fi
  printf 'NEGATIVE CONTROL FAILED: an event of a kind in %s reached a session under window a (%s)\n' "$expect_lost" "$sources_control"
  exit 1
fi

# ---- the sessions stop ------------------------------------------------------------------------
# The table is printed and judged, so nothing more is published and nothing more is counted. Both
# sessions are stopped as a clean shutdown stops them, each plugin deregisters, and the listener
# deletes the consumer it answered each registration with (dispatch://INFRA-2365): the stream must
# then carry a consumer for neither of them, so a hub's consumer cap is spent on no session that
# ended. The judgement names those two session ids rather than every `s-` consumer on the stream:
# a window that SIGKILLs a session (a, b, g) leaves one that deregistered nothing, and such a
# consumer goes with the sweep's first pass after the session's record leaves the bucket, an hour
# past this run. The negative control above returns before this: a tree from before session
# consumers were deleted leaves them behind by construction, and that is what --expect-lost went
# to measure.
begin "the sessions stop"
stop_session_clean pi
stop_session_clean cc
note "both sessions stopped on their stdin's end of file, with no signal; waiting for the stream to carry no consumer of either"
wait_until 120 no_session_consumer || true
consumers_at_end=""
stream_consumers "both sessions have stopped" consumers_at_end
note "the stream's consumers once both sessions had stopped cleanly: [${consumers_at_end}]"
for label in pi cc; do
  [[ " $consumers_at_end " != *" s-${sid[$label]} "* ]] ||
    fail "the consumer of $label (s-${sid[$label]}) is on the stream after it stopped cleanly: [${consumers_at_end}]"
done
if ((bad == 0 && order_ok == 1)); then
  printf 'ENVOY SESSION DELIVERY: PASS (every event once, the issue in order)\n'
  exit 0
fi
printf 'ENVOY SESSION DELIVERY: FAIL (see the table above)\n'
exit 1
