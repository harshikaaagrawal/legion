#!/usr/bin/env bash
# Run after release from a machine connected to production Envoy and Dispatch.
# Use the requested Codex binary on PATH and an interactive terminal.
set -euo pipefail

# Once L1 has read the shared app server into baseline ("<pid> <start> <version>"), every verdict
# line names the version of that server. Print that note for SERVER instead when it is given: the
# server the smoke read, or "unknown" when it could not read one.
server_note() {
  local server="${1-${baseline:-}}"
  [[ -z "$server" ]] || printf ' (app server %s)' "${server##* }"
}
# Print an UNKNOWN line for MESSAGE and exit 2 with no app-server check: the app-server check's own
# verdict, which names SERVER when it is given, and a line that is no row's verdict.
unknown_now() { printf 'UNKNOWN %s%s\n' "$1" "$(server_note "${@:2}")" >&2; exit 2; }
unknown() {
  local message="$*"
  [[ -z "${baseline:-}" ]] || same_server "${message%% *}"
  unknown_now "$message"
}
fail() {
  local message="$*"
  [[ -z "${baseline:-}" ]] || same_server "${message%% *}"
  printf 'FAIL %s%s\n' "$message" "$(server_note)" >&2
  exit 1
}
pass() {
  local message="$*"
  same_server "${message%% *}"
  printf 'PASS %s%s\n' "$message" "$(server_note)"
}
# Read UNKNOWN for row ROW when an app server other than the one that served L1 serves it now. A row
# runs this before it prints any verdict, so such a row reads UNKNOWN whatever its checks found.
same_server() {
  local row="$1" now
  now="$(app_server)" || unknown_now "$row could not read the shared app server" unknown
  [[ "$now" == "$baseline" ]] ||
    unknown_now "$row was served by app server ${now##* } (pid ${now%% *}), not the app server ${baseline##* } (pid ${baseline%% *}) that served L1" "$now"
}

mux() { tmux -f /dev/null -L "$socket" "$@"; }
# Print the start time of process PID, field 22 of /proc/PID/stat. Return 1 for an exited process,
# including zombies, and 2 when its identity cannot be read, after a line that starts with LEAD and
# names the process as NAME.
process_start() {
  local pid="$1" lead="$2" name="$3" stat
  local -a fields
  if ! IFS= read -r stat 2>/dev/null <"/proc/$pid/stat"; then
    [[ ! -d "/proc/$pid" ]] && return 1
    printf '%s could not read %s PID %s start time\n' "$lead" "$name" "$pid" >&2
    return 2
  fi
  read -r -a fields <<<"${stat##*) }"
  [[ "${fields[0]:-}" == Z || "${fields[0]:-}" == X ]] && return 1
  if [[ ! "${fields[19]:-}" =~ ^[0-9]+$ ]]; then
    printf '%s could not identify %s PID %s\n' "$lead" "$name" "$pid" >&2
    return 2
  fi
  printf '%s\n' "${fields[19]}"
}
# Print the PID of Codex's PID record FILE, a whole number above 1.
record_pid() {
  jq -ers 'select(length == 1) | .[0].pid | select(type == "number") |
    select(. > 1 and . <= 2147483647 and . == floor)' "$1" 2>/dev/null
}

stop_updater() {
  local record="$CODEX_HOME/app-server-daemon/daemon-updater.pid"
  local pid started current status signal verified deadline
  if ! pid="$(record_pid "$record")"; then
    [[ ! -e "$record" ]] && return 0
    printf 'FAIL cleanup could not read updater PID record %s\n' "$record" >&2
    return 1
  fi
  started="$(process_start "$pid" "FAIL cleanup" updater)" || {
    status=$?
    (( status == 1 )) && return 0
    return 1
  }
  for signal in TERM KILL; do
    verified=0
    if jq -en --arg home "$CODEX_HOME" \
      --rawfile command "/proc/$pid/cmdline" --rawfile environment "/proc/$pid/environ" '
        ($command | split("\u0000")) as $argv |
        ($argv[0] | split("/") | last) == "codex" and
        $argv[1:4] == ["app-server", "daemon", "pid-update-loop"] and
        ($environment | split("\u0000") | map(select(startswith("CODEX_HOME=")))) ==
          ["CODEX_HOME=" + $home]' >/dev/null 2>&1; then
      verified=1
    fi
    # Recheck after reading argv and the environment, before either exact-PID signal.
    current="$(process_start "$pid" "FAIL cleanup" updater)" || {
      status=$?
      (( status == 1 )) && return 0
      return 1
    }
    [[ "$current" == "$started" ]] || return 0
    if (( ! verified )); then
      printf 'FAIL cleanup refused unverified native updater PID %s for %s\n' "$pid" "$CODEX_HOME" >&2
      return 1
    fi
    kill -s "$signal" -- "$pid" 2>/dev/null || true
    deadline=$((SECONDS + 5))
    while :; do
      current="$(process_start "$pid" "FAIL cleanup" updater)" || {
        status=$?
        (( status == 1 )) && return 0
        return 1
      }
      [[ "$current" == "$started" ]] || return 0
      (( SECONDS < deadline )) || break
      sleep 0.1
    done
  done
  printf 'FAIL cleanup native updater PID %s did not exit after SIGKILL\n' "$pid" >&2
  return 1
}

cleanup() {
  local status=$?
  mux kill-server 2>/dev/null || true
  codex app-server daemon stop >/dev/null 2>&1 || true
  if stop_updater; then
    rm -rf -- "$work"
  else
    printf 'FAIL cleanup kept temporary Codex home at %s\n' "$CODEX_HOME" >&2
    (( status != 0 )) || status=1
  fi
  exit "$status"
}

# Print "<pid> <start> <version>" of this home's shared app server, or return 1 when a read fails.
app_server() {
  local pid start reported
  local -a argv
  pid="$(record_pid "$CODEX_HOME/app-server-daemon/daemon.pid")" || return 1
  mapfile -d '' -t argv 2>/dev/null <"/proc/$pid/cmdline" || return 1
  [[ "${argv[1]:-}" == app-server ]] || return 1
  start="$(process_start "$pid" "The smoke" "the shared app server")" || return 1
  reported="$("/proc/$pid/exe" --version 2>/dev/null)" || return 1
  [[ "$reported" =~ ^codex-cli\ ([^[:space:]]+)$ ]] || return 1
  printf '%s %s %s\n' "$pid" "$start" "${BASH_REMATCH[1]}"
}

roster() {
  dispatch api --path /api/v1/agents | jq -ce 'if type == "array" then . else error("expected agent rows") end'
}
listed() {
  jq -e --arg id "$1" 'any(.[]; .session_id == $id)' <<<"$2" >/dev/null
}
wait_listed() {
  local deadline=$((SECONDS + 10)) rows
  while (( SECONDS <= deadline )); do
    rows="$(roster)" || return 2
    listed "$1" "$rows" && return 0
    sleep 1
  done
  return 1
}
assert_listed() {
  local row="$1" id="$2" status
  wait_listed "$id" && return 0
  status=$?
  (( status == 1 )) || unknown "$row could not read the Dispatch roster"
  fail "$row did not list $id within 10 seconds"
}
# Print every rollout under this Codex home, each path ended by a NUL.
rollouts() {
  find "$CODEX_HOME/sessions" -type f -name 'rollout-*.jsonl' -print0 2>/dev/null
}
transcript_for() {
  local dir="$1" log
  while IFS= read -r -d '' log; do
    if head -n 1 "$log" | jq -e --arg dir "$dir" \
      '.type == "session_meta" and .payload.cwd == $dir and (.payload.id | type == "string")' >/dev/null; then
      printf '%s\n' "$log"
      return
    fi
  done < <(rollouts)
  return 1
}
# Print the thread ID of rollout LOG, from the session_meta record on its first line.
thread_id() {
  head -n 1 "$1" |
    jq -er 'select(.type == "session_meta") | .payload.id |
      select(test("^[0-9a-f]{8}(-[0-9a-f]{4}){3}-[0-9a-f]{12}$"))'
}
# Print the thread ID of every rollout under this Codex home, one per line.
thread_ids() {
  local log
  while IFS= read -r -d '' log; do
    thread_id "$log" 2>/dev/null || true
  done < <(rollouts)
}
# Return 0 when one assistant reply record of rollout LOG holds NONCE; an empty NONCE matches any
# reply. Codex writes a reply as a response_item message in every history mode, as an agent_message
# event in legacy mode and as an item_completed AgentMessage in paginated mode. Text that a user, a
# developer message, a tool or another agent wrote never matches, nor does reasoning: the Envoy
# message that carries the nonce reaches the thread as a user message.
heard() {
  jq -e -Rs --arg nonce "$2" '
    def reply:
      if .type == "response_item" and .payload.type == "message" and .payload.role == "assistant" then
        [.payload.content[] | select(.type == "output_text") | .text] | join("")
      elif .type == "event_msg" and .payload.type == "agent_message" then
        .payload.message
      elif .type == "event_msg" and .payload.type == "item_completed" and
        .payload.item.type == "AgentMessage" then
        [.payload.item.content[] | select(.type == "Text") | .text] | join("")
      else
        empty
      end;
    split("\n") | any(.[] | fromjson? | reply? | strings; contains($nonce))' "$1" >/dev/null
}
# Print the verdict of the thread whose rollout is LOG: UNKNOWN when no reply of LOG can be read, a
# missing or unreadable LOG among them; else FAIL when no reply holds OWN, the thread's own nonce,
# or one holds OTHER, the nonce sent to another thread; else PASS. A thread's rollout holds a reply
# once it has answered its first prompt, so a rollout the smoke can read never reads UNKNOWN in L2
# or L5.
reply_verdict() {
  local log="$1" own="$2" other="${3:-}"
  # jq names a file it cannot open: that is no reply to read, not a delivery that failed.
  if ! heard "$log" "" 2>/dev/null; then
    echo UNKNOWN
  elif ! heard "$log" "$own" || { [[ -n "$other" ]] && heard "$log" "$other"; }; then
    echo FAIL
  else
    echo PASS
  fi
}
# Print L2's verdict from FIRST and SECOND, its threads' verdicts. FAIL comes first: one thread's
# failure shows that isolation broke, whatever the other thread's reply reads.
pair_verdict() {
  local first="$1" second="$2"
  if [[ "$first" == FAIL || "$second" == FAIL ]]; then
    echo FAIL
  elif [[ "$first" == PASS && "$second" == PASS ]]; then
    echo PASS
  elif [[ "$first" == PASS ]]; then
    echo UNKNOWN second
  elif [[ "$second" == PASS ]]; then
    echo UNKNOWN first
  else
    echo UNKNOWN both
  fi
}
# Print the one rollout whose thread is not in KNOWN_IDS (one ID per line) and that holds an
# assistant reply. Return 1 when there is none and 2 when there is more than one.
new_thread() {
  local known="$1" log id found=""
  while IFS= read -r -d '' log; do
    id="$(thread_id "$log" 2>/dev/null)" || continue
    grep -Fxq -- "$id" <<<"$known" && continue
    heard "$log" "" || continue
    [[ -z "$found" ]] || return 2
    found="$log"
  done < <(rollouts)
  [[ -n "$found" ]] || return 1
  printf '%s\n' "$found"
}
operator() {
  printf '%s\n' "$*"
  read -r -p "Press Enter here when ready. " || unknown_now "Operator input ended"
}

# Sourcing this script defines its functions and runs nothing.
[[ ${BASH_SOURCE[0]} == "$0" ]] || return 0

version="${CODEX_SMOKE_VERSION:-0.171.0}"
model="${CODEX_SMOKE_MODEL:-gpt-5.5}"
no_hold="${CODEX_SMOKE_NO_HOLD:-0}"
[[ "$no_hold" == 0 || "$no_hold" == 1 ]] || unknown "CODEX_SMOKE_NO_HOLD must be 0 or 1"

for tool in codex dispatch jq tmux; do
  command -v "$tool" >/dev/null || unknown "$tool is required"
done
[[ "$(codex --version)" == "codex-cli $version" ]] || unknown "Use Codex CLI $version"
[[ -t 0 ]] || unknown "Run from an interactive terminal"
[[ "$(uname -s)" == Linux && -r /proc/self/stat && -r /proc/self/cmdline && -r /proc/self/environ ]] ||
  unknown "Linux with readable /proc process files is required to read the shared app server and for updater cleanup"

work="$(mktemp -d)"
export CODEX_HOME="$work/codex"
mkdir -p "$CODEX_HOME" "$work"/{first,second,overview}
socket="envoy-smoke-${work##*.}"
trap cleanup EXIT
trap 'exit 2' INT TERM
# Codex's managed updater installs the newest release about 5 minutes after the shared app server
# starts and restarts the server on it, so later rows would run on another version. With automatic
# updates off, a daemon start launches no updater. CODEX_SMOKE_NO_HOLD=1 writes nothing.
if [[ "$no_hold" == 0 ]]; then
  settings="$CODEX_HOME/app-server-daemon/settings.json"
  { mkdir -p "${settings%/*}" && printf '%s\n' '{"updater":{"autoUpdateEnabled":false}}' >"$settings"; } ||
    unknown "Could not turn off automatic app-server updates in $CODEX_HOME"
fi

if [[ -n "${CODEX_SMOKE_CONFIG+x}" ]]; then
  [[ -f "$CODEX_SMOKE_CONFIG" && -r "$CODEX_SMOKE_CONFIG" ]] ||
    unknown "CODEX_SMOKE_CONFIG must name a readable file"
  cp -- "$CODEX_SMOKE_CONFIG" "$CODEX_HOME/config.toml" 2>/dev/null ||
    unknown "Could not copy CODEX_SMOKE_CONFIG into the temporary Codex home"
  codex features list >/dev/null 2>&1 ||
    unknown "Could not load CODEX_SMOKE_CONFIG as a Codex config.toml"
fi

if [[ -n "${CODEX_ENVOY_VERSION:-}" ]]; then
  command -v npm >/dev/null || unknown "npm is required to install the specified plugin release"
  market="$work/market"
  mkdir -p "$market/.agents/plugins" "$market/plugins/codex-envoy"
  archive="$(npm pack --silent --pack-destination "$work" "@sjawhar/codex-envoy@${CODEX_ENVOY_VERSION}")" ||
    unknown "Could not download codex-envoy ${CODEX_ENVOY_VERSION}"
  tar -xf "$work/$archive" --strip-components=1 -C "$market/plugins/codex-envoy" ||
    unknown "Could not unpack codex-envoy ${CODEX_ENVOY_VERSION}"
  cat >"$market/.agents/plugins/marketplace.json" <<'EOF'
{"name":"envoy-smoke","plugins":[{"name":"codex-envoy","source":{"source":"local","path":"./plugins/codex-envoy"}}]}
EOF
  codex plugin marketplace add "$market" || unknown "Could not configure the local marketplace"
  codex plugin add codex-envoy@envoy-smoke || unknown "Could not install the specified codex-envoy release"
else
  codex plugin marketplace add cybermonklabs/legion || unknown "Could not configure the Legion marketplace"
  codex plugin add codex-envoy@legion-plugins || unknown "Could not install the published codex-envoy release"
fi

if [[ -z "${CODEX_SMOKE_CONFIG+x}" ]] && ! codex login status >/dev/null 2>&1; then
  codex login || unknown "Could not sign in to Codex"
fi

roster >/dev/null || unknown "Could not read the Dispatch roster"
mux new-session -d -s probe -n first -c "$work/first" codex -m "$model"
mux new-window -t probe -n second -c "$work/second" codex -m "$model"
printf 'Attach from another terminal with tmux -L %q attach -t probe\n' "$socket"
operator "In the first and second windows, trust the plugin hooks and send a first prompt. Wait for each answer."
# Both threads have answered, so the shared app server runs. Every later row must run on it.
served="$(app_server)" || unknown_now "L1 could not read the shared app server" unknown
[[ "${served##* }" == "$version" ]] || unknown_now "L1 the shared app server is Codex ${served##* }, not $version" "$served"
baseline="$served"
first_log="$(transcript_for "$work/first")" || unknown "L1 has no transcript for the first window"
second_log="$(transcript_for "$work/second")" || unknown "L1 has no transcript for the second window"
first_id="$(thread_id "$first_log")" || unknown "L1 could not read the first thread ID"
second_id="$(thread_id "$second_log")" || unknown "L1 could not read the second thread ID"
[[ "$first_id" != "$second_id" ]] || fail "L1 both terminals wrote the same thread ID"
l1_failed=()
for id in "$first_id" "$second_id"; do
  if wait_listed "$id"; then
    continue
  elif [[ "$?" == 1 ]]; then
    l1_failed+=("$id")
  else
    unknown "L1 could not read the Dispatch roster"
  fi
done
(( ${#l1_failed[@]} == 0 )) || fail "L1 missing threads ${l1_failed[*]}"
pass "L1 listed $first_id and $second_id"

# Sending stays in the operator's Oh My Pi session. This script only observes Codex and Dispatch.
seed="${work##*.}"
nonce_first="envoy-first-$seed"
nonce_second="envoy-second-$seed"
first_target="$first_id"
second_target="$second_id"
if [[ "${CODEX_SMOKE_MISROUTE_SECOND:-0}" == 1 ]]; then second_target="$first_id"; fi
operator "From an Oh My Pi session send 'Reply with $nonce_first' to $first_target and 'Reply with $nonce_second' to $second_target. Wait for the replies."
# The misroute control reads FAIL, not UNKNOWN: the second thread's rollout holds its reply to the
# first prompt of L1, and not its nonce.
first_verdict="$(reply_verdict "$first_log" "$nonce_first" "$nonce_second")"
second_verdict="$(reply_verdict "$second_log" "$nonce_second" "$nonce_first")"
case "$(pair_verdict "$first_verdict" "$second_verdict")" in
  PASS) ;;
  FAIL) fail "L2 the replies did not contain only their own message nonce" ;;
  "UNKNOWN both") unknown "L2 could not read a reply of either thread, $first_id or $second_id" ;;
  "UNKNOWN first") unknown "L2 could not read a reply of the first thread $first_id" ;;
  "UNKNOWN second") unknown "L2 could not read a reply of the second thread $second_id" ;;
esac
pass "L2 each thread replied to its own message"

mux kill-window -t probe:first
deadline=$((SECONDS + 70))
while :; do
  rows="$(roster)" || unknown "L3 could not read the Dispatch roster"
  listed "$second_id" "$rows" || fail "L3 the second thread disappeared"
  listed "$first_id" "$rows" || break
  (( SECONDS < deadline )) || fail "L3 the first thread still appeared after 70 seconds"
  sleep 1
done
pass "L3 the first thread stopped and the second stayed listed"

mux new-window -t probe -n resumed -c "$work/first" codex resume -m "$model" "$first_id"
operator "In the resumed window, send one prompt and wait for its answer."
assert_listed L4 "$first_id"
pass "L4 the resumed thread is listed under $first_id"

model_config="$(jq -rn --arg model "$model" '"model=" + ($model | tojson)')"
known_threads="$(thread_ids)"
mux new-window -t probe -n overview -c "$work/overview" codex agents -c "$model_config"
operator "In the overview window, press n and start exactly one new task. The command center can start it in the directory of the selected task. Send it a first prompt and wait for the answer."
overview_log="$(new_thread "$known_threads")" || case $? in
  2) unknown "L5 found more than one new thread; start exactly one task in the overview window" ;;
  *) unknown "L5 found no new thread that codex agents started" ;;
esac
overview_id="$(thread_id "$overview_log")" || unknown "L5 could not read the thread ID"
assert_listed L5 "$overview_id"
nonce_overview="envoy-overview-$seed"
operator "From Oh My Pi send 'Reply with $nonce_overview' to $overview_id. Wait for its reply."
case "$(reply_verdict "$overview_log" "$nonce_overview")" in
  PASS) ;;
  FAIL) fail "L5 the overview thread did not reply to its message" ;;
  *) unknown "L5 could not read a reply of the overview thread $overview_id" ;;
esac
pass "L5 the overview thread received its message"
