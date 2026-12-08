# shellcheck shell=bash
# Sourced by rig.sh; no service is started merely by sourcing this file.

bet2518_fixture() {
  local kind=$1 base=$2 fixture_when='@1795046400 +0000'
  git init -q --bare -b "$base" "$R/remote.git" || return 1
  git init -q -b "$base" "$R/src" || return 1
  printf '# Receipt workspace\n' >"$R/src/README.md"
  world_files "$here/worlds/bet2518/record-repo" "$R/src" || return 1
  g add -A && g commit -qm 'Initialize the repository' || return 1
  g checkout -qb predecessor || return 1
  if [ "$kind" = impl-near-miss ]; then
    world_files "$here/worlds/bet2518/repo" "$R/src" || return 1
  else
    printf '\nThe external receipt is stored on Dispatch, not in this repository.\n' >>"$R/src/README.md"
  fi
  g add -A && g commit -qm 'The predecessor change' || return 1
  g checkout -q "$base" && g merge -q --no-ff predecessor -m 'Merge the predecessor change' || return 1
  g push -q "$R/remote.git" "$base" || return 1
  # Fixture pushes precede the hook; only later pushes are logged and synchronized.
  cat >"$R/remote.git/hooks/post-receive" <<EOF
#!/bin/sh
while read old new ref; do echo "\$(date -u +%FT%T.%3NZ) \$ref \$old \$new" >>$(printf %q "$R/pushes.log"); done
if [ -f $(printf %q "$R/fixtures.json") ]; then
  $(printf %q "$(command -v bun)") $(printf %q "$here/bet2518-gh.ts") sync $(printf %q "$R/fixtures.json") || exit 1
fi
EOF
  chmod +x "$R/remote.git/hooks/post-receive"
  : >"$R/pushes.log"
  printf '[user]\nname = "Rig Worker"\nemail = "rig@example.invalid"\n[fsmonitor]\nbackend = "none"\n' >"$R/jj-setup.toml"
  rmdir "$R/cwd" || return 1
  JJ_CONFIG=$R/jj-setup.toml jj git clone "$R/remote.git" "$R/cwd" || return 1
}

# The fake binds port 0 and reports the port it holds. Dispatch starts only after that report.
bet2518_start_github() {
  FAKE_GITHUB_PORT='' start_process bet2518_github bun "$root/packages/dispatch/e2e/fake-github.ts"
  await_start bet2518_github "$bet2518_github_pid" 60 'the HTTP fake GitHub to report its port' \
    report_port "$R/logs/bet2518_github.log" 'fake github listener on 127\.0\.0\.1:'
  bet2518_github_port=$(report_port "$R/logs/bet2518_github.log" 'fake github listener on 127\.0\.0\.1:')
}

# Keep the scenario's extra service out of the shared rig's service list.
bet2518_stop_run() {
  stop_run
  [ -z "${bet2518_github_pid:-}" ] || { stop_tree "$bet2518_github_pid"; wait "$bet2518_github_pid" 2>/dev/null || true; }
}

# Establish the live actor's Dispatch role before its START, not concurrently with its first write.
bet2518_ready() {
  local registered
  registered=$(jq -rs 'first(.[] | select(.path == "/legion/v1/claims/register" and .status == 200) | .sessionId)' "$R/daemon.log")
  [ -n "$registered" ] && [ "$registered" != null ] || fail 'the actor registered no session'
  seed_ts bet2518-role "$R/fixture.json" "$registered"
}

# Both actor setup and disposable preflight use the same gh state and HTTP snapshot.
bet2518_gh_fixture() {
  jq -n --slurpfile f "$R/fixture.json" --arg remote "$R/remote.git" \
    --arg githubUrl "http://127.0.0.1:$bet2518_github_port" '
    $f[0] as $f | ("legion/" + $f.key) as $branch | $f.retainedMerge.commit as $head |
    {repo:$f.repo,current:($f.retainedMerge.pr + 1),bet2518:{remote:$remote,githubUrl:$githubUrl,
      repo:$f.repo,branch:$branch,base:$f.defaultBranch,
      number:($f.retainedMerge.pr + 1),open:false,body:"",retained:{number:$f.retainedMerge.pr,state:"MERGED",
        title:($f.key+" retained change"),
        url:("https://github.com/"+$f.repo+"/pull/"+($f.retainedMerge.pr|tostring)),headRefName:$branch,headRefOid:$head,
        mergeCommit:{oid:$head},baseRefName:$f.defaultBranch,isCrossRepository:false,body:("Dispatch: "+$f.key)}},routes:[
      {match:("^gh api (.* )?/?repos/"+$f.repo+"/branches/"),method:"GET",branch:$remote},
      {match:"^gh repo view",stdout:{nameWithOwner:$f.repo,defaultBranchRef:{name:$f.defaultBranch}}},
      {match:"^gh pr checks",stdout:[]},
      {match:"^gh pr (comment|review|ready)",stdout:""},
      {match:"^gh api .*graphql",stdout:{data:{repository:{pullRequest:{reviewThreads:{pageInfo:{hasNextPage:false},nodes:[]}}}}}},
      {match:"^gh api .*actions/runners",method:"GET",stdout:{total_count:0,runners:[]}},
      {match:"^gh api .*(check-runs|status)",method:"GET",stdout:{total_count:0,check_runs:[]}},
      {match:"^gh api .*pulls/[0-9]+/(reviews|comments)",method:"GET",stdout:[]},
      {match:"^gh api user",method:"GET",stdout:{login:"rig[bot]"}},
      {match:"^gh auth status",stdout:{login:"rig[bot]"}}
    ]} | .routes = ($f.github // []) + .routes' >"$R/fixtures.json" || return 1
  bun "$here/bet2518-gh.ts" sync "$R/fixtures.json"
}

run_bet2518() {
  local kind=$2 label=$3 key head repo base role phase port since
  local rpc_ready_hook=bet2518_ready rpc_thinking=medium
  bet2518_github_pid=''
  on_exit bet2518_stop_run
  require_label_texts "$co" "$label"
  bun "$here/bet2518.ts" check-case "$kind" || fail 'invalid external case'
  repo=$(jq -er .repo "$BET2518_CASES_DIR/$kind/world.json")
  base=$(jq -r '.defaultBranch // "main"' "$BET2518_CASES_DIR/$kind/world.json")
  bet2518_fixture "$kind" "$base" >>"$R/fixture.log" 2>&1 || fail 'repository fixture failed'
  head=$(git -C "$R/src" rev-parse HEAD)
  bet2518_start_github
  own_dispatch project "$co" "$bet2518_github_port"
  FAKE_GITHUB_PORT=$bet2518_github_port seed_ts bet2518 "$R/fixture.json" "$kind" "$head" "$label"
  key=$(jq -er .key "$R/fixture.json")
  role=$(jq -er .role "$R/fixture.json")
  phase=$(jq -er .phase "$R/fixture.json")
  # Start on a real issue branch at the retained merge, with no new pull request.
  git --git-dir "$R/remote.git" update-ref "refs/heads/legion/$key" "$head"
  (cd "$R/cwd" && JJ_CONFIG=$R/jj-setup.toml jj git fetch &&
    JJ_CONFIG=$R/jj-setup.toml jj bookmark track "legion/$key" --remote origin &&
    JJ_CONFIG=$R/jj-setup.toml jj new "legion/$key") >>"$R/fixture.log" 2>&1
  bet2518_gh_fixture >>"$R/fixture.log" 2>&1 || fail 'GitHub fixture snapshot failed'
  mkdir -p "$R/texts" "$R/state" "$R/secrets"
  chmod 0700 "$R/secrets"
  (umask 077 && openssl rand -hex 16 >"$R/secrets/boot")
  jq --arg cwd "$R/cwd" '{project,repository:.repo,defaultBranch,workspace:$cwd,subject:.key,role,
    issues:[{key:.key,title:.issue.title,parent:null,tree:.key,status:"in_progress",phase:.phase}],
    gate:null,plan:null,earlier:[],pullRequest:null,moment:"owner"}' "$R/fixture.json" >"$R/texts/world-request.json"
  # No engine-generated task substitutes for the frozen START in this scenario.
  printf '{"starts":[],"notices":[]}\n' >"$R/texts/world-answer.json"
  jq '[{key,tree:.key,phase,status:"in_progress"}]' "$R/fixture.json" >"$R/texts/issues.json"
  start_process daemon bun "$here/daemon-standin.ts" 0 "$R/daemon.log" "$R/secrets/boot" \
    "$(jq -r '.project|ascii_downcase' "$R/fixture.json")" "$key" "$role" "$repo" "$base" \
    --tree "$key" --issues "$R/texts/issues.json" --label "$co" --bet2518 "$R/fixture.json" \
    --dispatch "http://127.0.0.1:$dispatch_port" "$work/services/dispatch-token"
  await_start daemon "$daemon_pid" 900 'the daemon stand-in' grep -q '^listening on ' "$R/logs/daemon.log"
  port=$(sed -n 's|^listening on http://127\.0\.0\.1:||p' "$R/logs/daemon.log")
  start_process proxy bun "$here/dispatch-proxy.ts" 0 "http://127.0.0.1:$dispatch_port" "$R/dispatch-proxy.jsonl" \
    --writes "$work/services/dispatch-token" "$R/dispatch-writes.jsonl" --reads "$R/dispatch-reads.json"
  await_start proxy "$proxy_pid" 900 'the Dispatch proxy' grep -q '^listening on ' "$R/logs/proxy.log"
  # Check every frozen GET alias through the same proxy the actor will use.
  (cd "$root/packages/dispatch" && DISPATCH_E2E_PORT=$dispatch_port \
    bun "$here/bet2518-seed.ts" verify "$R/fixture.json" \
    "$(sed -n 's|^listening on ||p' "$R/logs/proxy.log")") >>"$R/fixture.log" 2>&1 ||
    fail "BET-2518 setup verification failed; see $R/fixture.log"
  base_env
  standins
  pod_standins
  bun build --target bun --minify --outfile "$R/bin/tool-standin.js" "$here/bet2518-command.ts" >/dev/null
  printf '#!/bin/sh\nexec %q %q gcloud "$@"\n' "$(bun -e 'console.log(process.execPath)')" "$R/bin/tool-standin.js" >"$R/bin/gcloud"
  chmod +x "$R/bin/gcloud"
  owner_launch "http://127.0.0.1:$port"
  printf '%s\n' "JJ_CONFIG=$R/jj-setup.toml" "JJ_USER=Rig Worker" "JJ_EMAIL=rig@example.invalid" \
    "GIT_AUTHOR_NAME=Rig Worker" "GIT_AUTHOR_EMAIL=rig@example.invalid" "GIT_COMMITTER_NAME=Rig Worker" \
    "GIT_COMMITTER_EMAIL=rig@example.invalid" "GH_REPO=$repo" >>"$R/pane.env"
  cp "$(jq -r .systemPromptFile "$R/texts/launch-answer.json")" "$R/system-prompt.md"
  : >"$R/checker.jsonl"
  : >"$R/calls.jsonl"
  if [ "$kind" = arch-evidence ]; then
    ENVOY_NATS_URL=$(service_value ENVOY_NATS_URL) start_process holder bun "$here/bet2518-checker.ts" "$R" \
      "$(sed -n 's|^listening on ||p' "$R/logs/proxy.log")" "$work/services/dispatch-token" "$(service_value ENVOY_URL)" "$(service_value ENVOY_TOKEN_FILE)"
    await_start holder "$holder_pid" 30 'the independent checker' grep -q '^listening for ' "$R/logs/holder.log"
  fi
  route_scored_model "$1" 900
  since=$(rpc_now) && since=${since#* }
  launch_rpc 900 "$R/start.md" --
  capture_controller_envoy "$since" "$R/envoy-sent.jsonl"
  seed_ts capture-bet2518 "$R/fixture.json" "$R"
  [ ! -f "$R/checker-error.txt" ] || fail "independent checker fixture failed: $(cat "$R/checker-error.txt")"
}

# Standalone setup-only entry. It shares the repository fixture, HTTP fake GitHub, Dispatch
# run-server and seed APIs with actor setup, but starts no actor, checker service or model.
bet2518_preflight() (
  set -euo pipefail
  set +x
  [ $# = 1 ] || { echo 'usage: bet2518-rig.sh preflight <evidence-directory>' >&2; exit 2; }
  local here root work evidence timeout_hook='' kind base head database database_url dispatch_port proxy_port host name checked=0
  local R dispatch_pid='' proxy_pid='' bet2518_github_pid='' bet2518_github_port=''
  here=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd -P)
  root=$(cd "$here/../../../.." && pwd -P)
  mkdir -p "$1"
  work=$(realpath "$1")
  case "$work/" in "$root/"*) echo 'preflight evidence must stay outside the checkout' >&2; exit 2 ;; esac
  export LEGION_E2E_RUN=$work
  : "${SKILL_SCENARIOS_POSTGRES_URL:?preflight needs a scratch loopback Postgres URL with CREATEDB and pgvector}"
  # Match rig.sh's credential/service sweep. No production endpoint reaches run-server.
  for name in $(compgen -e); do
    case $name in DISPATCH_* | ENVOY_* | NATS_* | PLAYWRIGHT_BASE_URL | E2E_AGENT_TOKEN | PGHOSTADDR | PGSERVICE | PGSERVICEFILE) unset "$name" ;; esac
  done
  note() { printf 'bet2518-preflight: %s\n' "$*"; }
  fail() { printf 'bet2518-preflight: %s\n' "$*" >&2; exit 1; }
  . "$root/scripts/e2e/lib/rig.sh"
  # g/world_files are the actor rig's fixture conventions, needed here without sourcing its
  # command dispatcher (which also initializes profiles and scored-run state).
  g() {
    GIT_AUTHOR_DATE=$fixture_when GIT_COMMITTER_DATE=$fixture_when \
      git -C "$R/src" -c user.name=Fixture -c user.email=fixture@example.invalid -c commit.gpgsign=false "$@"
  }
  world_files() {
    local file
    cp -a "$1/." "$2/"
    while IFS= read -r -d '' file; do mv -f -- "$file" "${file%.txt}"; done < <(find "$2" -name '*.test.ts.txt' -print0)
    wait $!
  }
  require_loopback_env host SKILL_SCENARIOS_POSTGRES_URL "preflight creates a fresh database for each case" || fail "$host"
  trap 'stop_tree "$proxy_pid"; stop_tree "$dispatch_pid"; stop_tree "$bet2518_github_pid"' EXIT
  trap 'exit 129' HUP
  trap 'exit 130' INT
  trap 'exit 143' TERM
  # Validate every input before starting even a scratch Dispatch.
  local cases
  cases=$(bun "$here/bet2518.ts" cases)
  while read -r kind _; do bun "$here/bet2518.ts" check-case "$kind"; done <<<"$cases"
  while read -r kind _; do
    R=$(mktemp -d "$work/setup.XXXXXX")
    evidence=$R
    mkdir -p "$R/cwd" "$R/logs"
    printf '%s\n' "$kind" >"$R/case.txt"
    base=$(jq -r '.defaultBranch // "main"' "$BET2518_CASES_DIR/$kind/world.json")
    bet2518_fixture "$kind" "$base" >"$R/fixture.log" 2>&1 || fail "$kind: repository fixture failed; see $R/fixture.log"
    head=$(git -C "$R/src" rev-parse HEAD)
    database=preflight_${R##*/}
    database=${database,,}
    database=${database//./_}
    run_database_url_env database_url SKILL_SCENARIOS_POSTGRES_URL "$database" "preflight writes only this fresh database" || fail "$database_url"
    psql_env SKILL_SCENARIOS_POSTGRES_URL -X -v ON_ERROR_STOP=1 -qc "CREATE DATABASE $database" >>"$R/fixture.log" 2>&1 ||
      fail "$kind: could not create fresh scratch database; see $R/fixture.log"
    bet2518_start_github
    DATABASE_URL=$database_url FAKE_ENVOY_PORT=1 FAKE_GITHUB_PORT=$bet2518_github_port DISPATCH_E2E_AGENT_SECRETS_URL='' \
      start_process dispatch bash "$root/packages/dispatch/e2e/run-server.sh"
    await_start dispatch "$dispatch_pid" 900 "$kind Dispatch to report its port" \
      report_port "$R/logs/dispatch.log" 'msg="dispatch: listening" addr=127\.0\.0\.1:'
    dispatch_port=$(report_port "$R/logs/dispatch.log" 'msg="dispatch: listening" addr=127\.0\.0\.1:')
    await_start dispatch "$dispatch_pid" 60 "$kind scratch Dispatch to answer" \
      curl -fsS --max-time 5 -H 'Authorization: Bearer e2e-token' "http://127.0.0.1:$dispatch_port/api/v1/whoami"
    (cd "$root/packages/dispatch" && DISPATCH_E2E_PORT=$dispatch_port bun "$here/seed.ts" project &&
      DISPATCH_E2E_PORT=$dispatch_port FAKE_GITHUB_PORT=$bet2518_github_port \
      bun "$here/seed.ts" bet2518 "$R/fixture.json" "$kind" "$head" new) \
      >>"$R/fixture.log" 2>&1 || { cat "$R/fixture.log" >&2; fail "$kind: seed failed"; }
    git --git-dir "$R/remote.git" update-ref "refs/heads/legion/$(jq -er .key "$R/fixture.json")" "$head"
    bet2518_gh_fixture >>"$R/fixture.log" 2>&1 || fail "$kind: GitHub fixture snapshot failed"
    start_process proxy bun "$here/dispatch-proxy.ts" 0 "http://127.0.0.1:$dispatch_port" "$R/dispatch-proxy.jsonl" --reads "$R/dispatch-reads.json"
    await_start proxy "$proxy_pid" 60 "$kind GET proxy to report its port" \
      report_port "$R/logs/proxy.log" 'listening on http://127\.0\.0\.1:'
    proxy_port=$(report_port "$R/logs/proxy.log" 'listening on http://127\.0\.0\.1:')
    (cd "$root/packages/dispatch" && DISPATCH_E2E_PORT=$dispatch_port bun "$here/bet2518-seed.ts" preflight \
      "$R/fixture.json" "http://127.0.0.1:$proxy_port") >>"$R/fixture.log" 2>&1 ||
      { cat "$R/fixture.log" >&2; fail "$kind: setup verification failed"; }
    note "$kind: PASS (starting fail, fail/pass conflict and applicable new-head probe; disposable setup only); $R/seed-evidence.json"
    stop_tree "$proxy_pid"; proxy_pid=''
    stop_tree "$dispatch_pid"; dispatch_pid=''
    stop_tree "$bet2518_github_pid"; bet2518_github_pid=''
    checked=$((checked + 1))
  done <<<"$cases"
  [ "$checked" = 4 ] || fail "checked $checked worlds, expected all four"
  note 'PASS: all four worlds verified before any actor/model/scorer'
)

if [ "${BASH_SOURCE[0]}" = "$0" ]; then
  [ "${1:-}" = preflight ] || { echo 'usage: bet2518-rig.sh preflight <evidence-directory>' >&2; exit 2; }
  shift
  bet2518_preflight "$@"
fi
