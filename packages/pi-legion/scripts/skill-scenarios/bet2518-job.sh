#!/usr/bin/env bash
# Runs only inside a builds-bet Job. The parent provides cases, commit and output transport.
set -euo pipefail
preflight_only=0
if [ $# = 1 ] && [ "$1" = preflight ]; then
  preflight_only=1
else
  [ $# = 3 ] || { echo 'usage: bet2518-job.sh preflight | <case> <old|new|ctl> <count>' >&2; exit 2; }
  case_name=$1 label=$2 count=$3
  case $case_name in impl-record | arch-evidence | tester-check | impl-near-miss) ;; *) exit 2 ;; esac
  case $label in old | new | ctl) ;; *) exit 2 ;; esac
  [[ $count =~ ^[1-9][0-9]{0,8}$ ]] || exit 2
fi
: "${BET2518_COMMIT:?set the side branch commit the parent pushed}"
: "${BET2518_CASES_DIR:?mount the external frozen cases directory}"
[[ $BET2518_COMMIT =~ ^[0-9a-f]{40}$ ]] || exit 2
here=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd -P)
root=$(cd "$here/../../../.." && pwd -P)
export TMPDIR=/scratch/tmp XDG_CACHE_HOME=/scratch/cache BUN_INSTALL_CACHE_DIR=/scratch/cache/bun
export GOCACHE=/scratch/cache/go-build GOPATH=/scratch/cache/go
mkdir -p "$TMPDIR" "$XDG_CACHE_HOME" /scratch/out
cd "$root"
git fetch origin "$BET2518_COMMIT" a28e45060da25a728d72016f478d9ae1c6783778 b379b2f6ad2f8b1915460e2c06851b80136aa97f
git checkout --detach "$BET2518_COMMIT"
# No experiment name or arm in any path the actor sees.
job=$(mktemp -d "$TMPDIR/job.XXXXXX")
export SKILL_SCENARIOS_WORK=$job/work
mkdir -p "$job/bin" "$SKILL_SCENARIOS_WORK"
export SKILL_SCENARIOS_POSTGRES_URL='postgres://legion_test@127.0.0.1:5433/legion_test?sslmode=disable'
export LEGION_TEST_PG_DSN=$SKILL_SCENARIOS_POSTGRES_URL
export LEGION_TESTPG_DIR=/scratch/testpg LEGION_TESTPG_LOG=/scratch/testpg/server.log
legion-testpg ensure
(cd "$root/packages/envoy" && go build -o "$job/bin/natsd" ./internal/testnats/cmd/natsd)
"$job/bin/natsd" -js -p 4222 -m 8222 -sd "$job/nats" >"$job/nats.log" 2>&1 &
nats_pid=$!
trap 'kill "$nats_pid" 2>/dev/null || true; wait "$nats_pid" 2>/dev/null || true' EXIT
ready=0
for ((i=0;i<120;i++)); do
  if curl -fsS http://127.0.0.1:8222/healthz >"$job/nats-health.json" 2>/dev/null; then ready=1; break; fi
  sleep 0.5
done
[ "$ready" = 1 ] || { cat "$job/nats.log" >&2; exit 1; }
export SKILL_SCENARIOS_NATS_URL=nats://127.0.0.1:4222
# Seed and inspect all four fresh worlds before installing any actor profile or model route.
# Stand-in models are not a setup check: this path calls neither an actor nor a scorer.
bun install --frozen-lockfile >"$job/preflight-install.log" 2>&1 || {
  cat "$job/preflight-install.log" >&2; exit 1;
}
preflight_status=0
bash "$here/bet2518-rig.sh" preflight "$job/preflight" || preflight_status=$?
cp -a "$job/preflight" /scratch/out/preflight
[ "$preflight_status" = 0 ] || exit "$preflight_status"
[ "$preflight_only" = 0 ] || exit 0
# Match install-omp and rig.sh pinned_omp_sha256: verify the full archive before extraction.
pin=$(<"$root/.omp-pin")
part='[A-Za-z0-9._-]+'
if ! [[ $pin =~ ^github:($part)/($part)@($part)$ ]] || [[ $pin == *..* ]]; then
  echo "invalid .omp-pin: $pin" >&2
  exit 1
fi
owner=${BASH_REMATCH[1]} repo=${BASH_REMATCH[2]} version=${BASH_REMATCH[3]}
digest=$(sed -n 's/^ARG OMP_SHA256=//p' "$root/packages/daemon/docker/worker.Dockerfile")
[[ $digest =~ ^[0-9a-f]{64}$ ]] || { echo 'worker.Dockerfile has no valid OMP_SHA256' >&2; exit 1; }
omp_dir=$job/omp omp_archive=$job/omp.tar.gz
mkdir -p "$omp_dir"
curl -fsSL --retry 3 --retry-all-errors --retry-delay 10 --max-time 40 -o "$omp_archive" \
  "https://github.com/$owner/$repo/releases/download/v$version/omp-v$version-linux-x64.tar.gz"
got=$(sha256sum "$omp_archive")
got=${got%% *}
if [ "$got" != "$digest" ]; then
  echo "archive of $pin has sha256 $got, expected OMP_SHA256 $digest; refusing extraction" >&2
  exit 1
fi
tar -xzf "$omp_archive" -C "$omp_dir" --strip-components=1 --no-same-owner
rm -f "$omp_archive"
export SKILL_SCENARIOS_OMP=$omp_dir/bin/omp
: "${SKILL_SCENARIOS_GATEWAY_URL:?set the Job's model gateway root}"
: "${BET2518_MODEL_AUDIENCE:?set the Job's model token audience}"
export SKILL_SCENARIOS_GATEWAY_URL
export SKILL_SCENARIOS_MODEL_KEY_COMMAND=$job/bin/model-token
{
  printf '#!/usr/bin/env bash\naudience=%q\n' "$BET2518_MODEL_AUDIENCE"
  cat <<'EOF'
exec curl -fsS -G -H 'Metadata-Flavor: Google' --data-urlencode "audience=$audience" --data-urlencode 'format=full' 'http://metadata.google.internal/computeMetadata/v1/instance/service-accounts/default/identity'
EOF
} >"$SKILL_SCENARIOS_MODEL_KEY_COMMAND"
chmod 0700 "$SKILL_SCENARIOS_MODEL_KEY_COMMAND"
if [ "${SKILL_SCENARIOS_MODEL:-}" != standin ]; then
  [ "${SKILL_SCENARIOS_MODEL_ID:-}" = claude-opus-5-5 ] || { echo 'all arms require SKILL_SCENARIOS_MODEL_ID=claude-opus-5-5' >&2; exit 2; }
fi
export SKILL_SCENARIOS_TIMEOUT=900 SKILL_SCENARIOS_TURN_TIMEOUT=900
export SKILL_SCENARIOS_LAUNCHES=$count SKILL_SCENARIOS_BET2518_CASE=$case_name
# scored-job.sh owns the provider-file code, installs, label trees and profiles. No new route.
status=0
bash "$here/scored-job.sh" bet2518 "$label" --case "$case_name" --count "$count" || status=$?
scored=0 rig_errors=0
for mapped in "$SKILL_SCENARIOS_WORK/maps/runs/bet2518-$case_name-$label-"*; do
  [ -d "$mapped" ] || continue
  name=${mapped##*/}
  dir=$(readlink -f "$mapped")
  if [ -f "$dir/row.json" ] && [ "$(jq -r .outcome "$dir/row.json")" = scored ]; then
    # Both judged and pending rows fill the fixed actor budget.
    scored=$((scored + 1))
  else
    rig_errors=$((rig_errors + 1))
  fi
  [ ! -f "$dir/judge-input.md" ] || cp "$dir/judge-input.md" "/scratch/out/$name.judge-input.md"
  # Use the rig store's credential exclusions. Never follow a symlink out of the run.
  tar -czf "/scratch/out/$name.tar.gz" --exclude='*/home' --exclude='*/secrets' --exclude='*/pane.env' \
    --exclude='*/texts/launch-request.json' --exclude='*/texts/launch-answer.json' \
    --exclude='*/rpc.in' -C "${dir%/*}" "${dir##*/}"
  [ ! -f "$SKILL_SCENARIOS_WORK/maps/built-from/$name" ] || \
    cp "$SKILL_SCENARIOS_WORK/maps/built-from/$name" "/scratch/out/$name.built-from"
done
if [ "$rig_errors" -gt 0 ] || [ "$scored" -ne "$count" ]; then
  echo "BET-2518 collection incomplete: $scored/$count scored or pending rows; $rig_errors rig-error or missing rows" >&2
  status=1
fi
exit "$status"
