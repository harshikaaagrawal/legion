#!/usr/bin/env bash
# Run one real-Codex case on the pinned builds. A missing prerequisite is UNKNOWN (2).
set -euo pipefail

usage() {
  echo 'Usage: check-codex-shared.sh {listed|terminals|delivered|isolated|ended|resumed|single-mcp|concurrent-start|first-prompt|ephemeral-first|stopped|own-process} [--no-trust] [--plugin-ref COMMIT]'
}

die() {
  echo "UNKNOWN: $*" >&2
  exit 2
}

case ${1:-} in
  -h|--help) usage; exit 0 ;;
  listed|terminals|delivered|isolated|ended|resumed|single-mcp|concurrent-start|first-prompt|ephemeral-first|stopped|own-process) case_name=$1; shift ;;
  *) usage >&2; exit 2 ;;
esac

no_trust=0
plugin_ref=''
while (( $# )); do
  case $1 in
    --no-trust) no_trust=1; shift ;;
    --plugin-ref)
      (( $# >= 2 )) || die '--plugin-ref needs a commit'
      plugin_ref=$2
      shift 2
      ;;
    *) usage >&2; exit 2 ;;
  esac
done
if (( no_trust )) && [[ $case_name == terminals || $case_name == own-process ]]; then
  die '--no-trust applies to cases driven through the shared app-server control socket'
fi

[[ -n ${LEGION_TEST_PG_DSN:-} ]] || die 'set LEGION_TEST_PG_DSN to a test Postgres server'
# The shared fixture creates and drops its own database on this test server.
export DISPATCH_TEST_DATABASE_URL=$LEGION_TEST_PG_DSN
for tool in bun npm go git tar; do
  command -v "$tool" >/dev/null || die "$tool is missing from PATH"
done
if [[ $case_name == terminals || $case_name == own-process || $case_name == ended || $case_name == resumed ]]; then
  command -v tmux >/dev/null || die 'tmux is missing from PATH'
fi
[[ $(uname -sm) == 'Linux x86_64' ]] || die 'only the Linux x64 npm builds are pinned'

package_root=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd)
repo=$(cd -- "$package_root/../.." && pwd)
scratch=$(mktemp -d "${TMPDIR:-/tmp}/codex-shared.XXXXXXXX")
trap 'rm -rf -- "$scratch"' EXIT

source=$package_root
if [[ -n $plugin_ref ]]; then
  commit=$(git -C "$repo" rev-parse --verify --end-of-options "$plugin_ref^{commit}") ||
    die "cannot resolve plugin commit $plugin_ref"
  mkdir "$scratch/source"
  git -C "$repo" archive "$commit" | tar -xf - -C "$scratch/source" ||
    die "cannot archive plugin commit $commit"
  if ! (cd "$scratch/source" && bun install --frozen-lockfile) >&2; then
    die "cannot install the dependencies of plugin commit $commit"
  fi
  source=$scratch/source/packages/claude-envoy
  printf 'Plugin source commit %s\n' "$commit"
fi

install_codex() {
  local version=$1 npm_pin native_pin prefix=$scratch/codex-$1 recorded binary
  case $version in
    0.164.0)
      npm_pin=sha512-TWj7UGyPRe3Pj/A3ddNAxs1te3a/W/xAd+J0LHrrFTmsSfahGMOLF/vn88D3QCIgAT3B1rm1y/Z3NYE0rx6cZQ==
      native_pin=sha512-XLAoaWsGOT2khzl+P4FYDPTkzAr9W0VFXFaVkqlFdkM0soa1gH/4S0wSD57Ek3HHwkirAEGz2/Mwehseh+l5Mg==
      ;;
    0.170.0)
      npm_pin=sha512-dwoughgqjiik++CFaNkjQ5y6pJO6LUzu5P1z8Hy4LUeJ+aIYcX/QO1P5rOQnHmBG4agOM7Y+hc4LtVo/a4GFiw==
      native_pin=sha512-6cCZJaZL17tiTAvhd1Pirt8vsV1dP8CfG94+IHygUO4m24oYLQrIInJJLyKzcMv/uUonbu1dF2JmcXhA/s5bsg==
      ;;
    0.171.0)
      npm_pin=sha512-1IOFzL2Xg86tLdw6kDo3GoKbkQENgQi7TI6rlEvN132R7ngSw7SNOIQoTcnKzSZZ8kf9N9GynCweSoaFbqk2Eg==
      native_pin=sha512-l66NZkQgdk2C3pbcfULDz42yEUB581MVA6I+Y43Wp4OIqEy73HCdmZ0GTjeAHY2ycuH4N00d9VsLrwT1jxshTw==
      ;;
    0.172.0)
      npm_pin=sha512-yHf/6wbw4Zvha2M2ylDhDrU9FgfKLYgV6xSzSjlz3gxQNsiVLkXo+fPGwBqvP0A5geLtZs9wAbq+1v7+ZVWJ0g==
      native_pin=sha512-YJq6Wz3PFXV5LZ0OQc3/o+gpM3pLmQ/8n8uM2zF/m0O/8zED+uSPT8Ln1KGRrqR8Q6eon9YdWlhueAunVTZ+eg==
      ;;
    0.173.0)
      npm_pin=sha512-DmeLXq5gNEktKqi4k3/VolB8oS5g36gtGbd5Oovuwj7wk5pRbtRb90KOvtUz4+2nZPh2GKC0apNxkVyYz/OD1A==
      native_pin=sha512-1iXZmfXdp3fWRIAeqrExaXVubw695SpJS/HEMM7dfwTVkUdbGK1fVLkQIFT68HNwOAUkHZpvjEDargiRzNfBAg==
      ;;
    0.174.0)
      npm_pin=sha512-lPOTUPn9688OtXstkfYbllzTrvOjdQQO5n6Z9k6+H6R4G8Yn6ZIJULBlDoDCEmZkQkRhJB0eohT2i7PjjYjxTQ==
      native_pin=sha512-QLkH+KleMFfkEZpVojdhbJkjSKpVi01CHu43KM8aeQ/prbp+6q1184cs061kFRdpSVI94xnKG85+iVfXAj0L8Q==
      ;;
    0.154.0)
      npm_pin=sha512-FV/x1OHXYv/ifjf3mXj9ThTTAWcUZN6cGIRQRhRxkKNOPuImu1WW0c8ev1vUkE9XGH90dEnYG1tBjIkxRikg0w==
      native_pin=sha512-a4FI3A8sGtwGrOqltrPbrS2hajrHQG591EwmRfiRoLMb10VxdBtUGW4gu6IJVYENiYGA7k3P4jlRHEoCZU/s9Q==
      ;;
    *) die "Codex $version has no integrity pin" ;;
  esac

  if ! npm install --prefix "$prefix" --registry https://registry.npmjs.org \
    --no-save --no-audit --no-fund --ignore-scripts --loglevel=error --fetch-retries=0 \
    "@openai/codex@$version" >"$scratch/npm-$version.log" 2>&1; then
    cat "$scratch/npm-$version.log" >&2
    die "npm did not install Codex $version"
  fi
  recorded=$(bun -e '
    const packages = (await Bun.file(process.argv[1]).json()).packages ?? {};
    console.log(packages["node_modules/@openai/codex"]?.integrity,
      packages["node_modules/@openai/codex-linux-x64"]?.integrity);
  ' "$prefix/node_modules/.package-lock.json") || die "npm recorded no integrity for Codex $version"
  [[ $recorded == "$npm_pin $native_pin" ]] || die "Codex $version does not match its npm integrity pins"

  local installed=("$prefix"/node_modules/@openai/codex-linux-x64/vendor/*/bin/codex)
  binary=${installed[0]}
  [[ -x $binary ]] || die "npm left no Codex $version binary"
  local printed
  printed=$("$binary" --version 2>/dev/null) || die "the Codex $version binary does not print its version"
  [[ $printed == "codex-cli $version" ]] || die "Codex $version printed '$printed'"
  printf '%s\n' "$binary"
}

old_binary=''
versions=(0.164.0 0.170.0 0.171.0 0.172.0 0.173.0 0.174.0)
if [[ $case_name == own-process ]]; then
  old_binary=$(install_codex 0.154.0)
elif [[ $case_name == single-mcp || $case_name == concurrent-start ]]; then
  versions=(0.172.0 0.173.0 0.174.0)
fi

# Run the case's test $2 on $binary, writing its output to the log file $1.
run_case() {
  (
    cd "$package_root"
    LEGION_TEST_CODEX_SHARED_CASE=$2 \
    LEGION_TEST_CODEX_SHARED_BINARY=$binary \
    LEGION_TEST_CODEX_SHARED_OLD_BINARY=$old_binary \
    LEGION_TEST_CODEX_SHARED_SOURCE=$source \
    LEGION_TEST_CODEX_SHARED_NO_TRUST=$no_trust \
      bun test --timeout=480000 --preload @legion/test-fixtures/row-deadline \
        tests/codex-shared-real.test.ts \
        --test-name-pattern " $2$"
  ) >"$1" 2>&1
}

# Run the case's test $2 into the log file $1, set $result to its exit status, and print the log.
run_shown() {
  result=0
  run_case "$1" "$2" || result=$?
  sed "s/^/Codex $version | /" "$1"
}

# Judge the log $1 of a run that exited $2, setting $outcome to UNKNOWN, completed or FAIL. A run
# that printed CODEX_SHARED_VERSION_UNKNOWN counts for no version. A run prints it, failed or not,
# when a Codex version other than the one under test served it or the version that served it could
# not be read; a shared case prints it when it passed with no plugin server, and one that failed
# with no plugin server prints none and stays FAIL.
judge() {
  if grep -qE 'CODEX_SHARED_SETUP_FAILED|CODEX_SHARED_STOP_HANG|CODEX_SHARED_ORDER_UNKNOWN|CODEX_SHARED_HELD_UNKNOWN|CODEX_SHARED_VERSION_UNKNOWN|^[[:space:]]*[1-9][0-9]* skip' "$1"; then
    outcome=UNKNOWN
  elif (( $2 == 0 )) && grep -qE '^[[:space:]]*1 pass[[:space:]]*$' "$1" && \
    grep -qE '^[[:space:]]*0 fail[[:space:]]*$' "$1"; then
    outcome=completed
  else
    outcome=FAIL
  fi
}

# Print ` (served by <versions>)`: the sorted distinct Codex versions that the CODEX_SHARED_SERVED_BY
# lines of the logs $@ name, or `unknown` when they name none.
served_by() {
  local served=''
  if (( $# )); then
    served=$(sed -nE 's/^CODEX_SHARED_SERVED_BY (codex-cli )?([^:]+):.*$/\2/p' -- "$@" | sort -uV | paste -sd, -)
  fi
  served=${served//,/, }
  printf ' (served by %s)' "${served:-unknown}"
}

# Run test $1 of the `stopped` case on Codex $version and judge it, setting $outcome and adding the
# log of its judged attempt to $judged_logs. Its order is after-owner (B starts once A's first turn
# has ended and its owner entry is published) or together (B starts before A's first prompt and
# both first prompts go at once), and a `-held` test runs that order Held: each separate standby
# waits until the app server has exited.
# A run makes at most four attempts, and only its last attempt is judged. An attempt that did not
# confirm the Together order (CODEX_SHARED_ORDER_UNKNOWN), or a Held attempt whose rows had all
# left before the exit (CODEX_SHARED_HELD_UNKNOWN), is attempted again; the test prints these
# only when every check of the attempt passed, so a failure is never attempted again. Codex's own
# daemon stop hang (CODEX_SHARED_STOP_HANG) is attempted again once: a second hang in the run
# ends it, as UNKNOWN. An attempt that counts for no version (CODEX_SHARED_VERSION_UNKNOWN: passed
# or failed, another Codex version served it or the version that served it could not be read; or it
# passed with no plugin server) is judged at once, as UNKNOWN, even when it also printed one of the
# reasons above. An attempt that failed with no plugin server prints no such marker.
run_stopped() {
  local test_name=$1 label=after-owner attempt=1 hangs=0 log why
  if [[ $test_name == stopped-together* ]]; then label=together; fi
  if [[ $test_name == *-held ]]; then label+=', held'; fi
  while :; do
    log=$scratch/$version-$test_name-$attempt.log
    run_shown "$log" "$test_name"
    why=''
    if (( result != 0 )) && ! grep -q CODEX_SHARED_VERSION_UNKNOWN "$log"; then
      if grep -q CODEX_SHARED_STOP_HANG "$log"; then
        hangs=$((hangs + 1))
        if (( hangs < 2 )); then why="Codex's own daemon stop hung"; fi
      elif grep -q CODEX_SHARED_ORDER_UNKNOWN "$log"; then
        why='the attempt did not confirm the Together order'
      elif grep -q CODEX_SHARED_HELD_UNKNOWN "$log"; then
        why="every row had left before the app server's exit"
      fi
    fi
    if [[ -z $why ]] || (( attempt == 4 )); then break; fi
    echo "UNKNOWN Codex $version $label attempt $attempt: $why; making another attempt"
    attempt=$((attempt + 1))
  done
  judge "$log" "$result"
  judged_logs+=("$log")
  if [[ $outcome == completed ]]; then
    echo "Codex $version completed stopped ($label)$(served_by "$log")"
  else
    echo "$outcome Codex $version stopped ($label)$(served_by "$log")"
  fi
}

verdict=0
for version in "${versions[@]}"; do
  if ! binary=$(install_codex "$version"); then
    echo "UNKNOWN Codex $version $case_name$(served_by)"
    if (( verdict == 0 )); then verdict=2; fi
    continue
  fi
  if [[ $case_name == stopped ]]; then
    # Four runs on every version, each order as it is and Held: the version fails if any run
    # fails, else it is UNKNOWN if any run is UNKNOWN.
    version_outcome=completed
    judged_logs=()
    for test_name in stopped stopped-together stopped-held stopped-together-held; do
      run_stopped "$test_name"
      if [[ $outcome == FAIL ]]; then
        version_outcome=FAIL
      elif [[ $outcome == UNKNOWN && $version_outcome == completed ]]; then
        version_outcome=UNKNOWN
      fi
    done
    outcome=$version_outcome
  else
    log=$scratch/$version.log
    judged_logs=("$log")
    run_shown "$log" "$case_name"
    judge "$log" "$result"
  fi
  served=$(served_by "${judged_logs[@]}")
  if [[ $outcome == UNKNOWN ]]; then
    echo "UNKNOWN Codex $version $case_name$served"
    if (( verdict == 0 )); then verdict=2; fi
  elif [[ $outcome == completed ]]; then
    echo "Codex $version completed $case_name$served"
  else
    echo "FAIL Codex $version $case_name$served"
    verdict=1
  fi
done
if (( verdict == 0 )); then
  echo "PASS $case_name on Codex ${versions[*]}${old_binary:+ and 0.154.0 (interactive)}"
fi
exit "$verdict"
