#!/usr/bin/env bash
# .github/actions/install-model-tools/install.sh [--java] <tools dir>
#
# The action beside this script runs it in CI. To install the tools yourself, pass a directory of your choice.
# To install, use Linux (x86_64 or aarch64) with GNU coreutils, bash 4.2 or later, curl, tar, and Python 3 with PyYAML.
# This script installs Quint and its Rust evaluator. With --java, it also installs the Temurin JRE and Apalache.
# Each tool comes from its row of .github/ci-tools.yaml through ci_tools_fetch, which checks the pinned digest.
# Quint downloads its evaluator and Apalache without checking a checksum when it cannot find them.
# This script puts them where Quint looks: $QUINT_HOME/rust-evaluator-v<version>
# and $QUINT_HOME/apalache-dist-<version>/apalache.
#
# Standard output holds only NAME=value lines (QUINT, QUINT_VERSION, QUINT_HOME,
# QUINT_EVALUATOR_VERSION, and with --java JAVA_HOME and APALACHE_VERSION), so a caller can append
# it to $GITHUB_ENV; every other line goes to standard error. A row already installed from the
# same digest is not fetched again. This script never runs Java.
set -euo pipefail

with_java=false
if [[ ${1:-} == --java ]]; then
  with_java=true
  shift
fi
if [[ $# != 1 || -z ${1:-} || $1 == --* || $1 == *$'\n'* || $1 == *$'\r'* ]]; then
  printf 'Usage: %s [--java] <tools dir>\n' "$0" >&2
  exit 2
fi

if [[ $(uname -s) != Linux ]]; then
  printf 'install-model-tools: Linux is required\n' >&2
  exit 1
fi
if (( BASH_VERSINFO[0] < 4 || (BASH_VERSINFO[0] == 4 && BASH_VERSINFO[1] < 2) )); then
  printf 'install-model-tools: bash 4.2 or later is required\n' >&2
  exit 1
fi

missing=()
for command_name in curl sha256sum tar python3; do
  if ! command -v "$command_name" >/dev/null 2>&1; then
    missing+=("$command_name")
  fi
done
if command -v python3 >/dev/null 2>&1 && ! python3 -B -c 'import yaml' >/dev/null 2>&1; then
  missing+=('PyYAML (python3 import yaml)')
fi
if [[ -n ${missing[0]-} ]]; then
  printf 'install-model-tools: missing prerequisites: %s\n' "${missing[*]}" >&2
  exit 1
fi

machine=$(uname -m)
case "$machine" in
  x86_64)
    quint_row=quint
    evaluator_row=quint-evaluator
    jre_row=temurin-jre
    ;;
  aarch64)
    quint_row=quint-aarch64
    evaluator_row=quint-evaluator-aarch64
    jre_row=temurin-jre-aarch64
    ;;
  *)
    printf 'install-model-tools: .github/ci-tools.yaml has no Quint row for %s\n' "$machine" >&2
    exit 1
    ;;
esac
apalache_row=apalache

script_dir=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)
# Check and fetch from the same checkout manifest, not from the helper's test override.
export CI_TOOLS_MANIFEST="$script_dir/../../ci-tools.yaml"
# shellcheck source=.github/scripts/ci-tools.sh
source "$script_dir/../../scripts/ci-tools.sh"
pairing_stderr=$(mktemp)
trap 'rm -f -- "$pairing_stderr"' EXIT
if ! pairing=$(ci_tools_check_quint_pairing "$CI_TOOLS_MANIFEST" 2>"$pairing_stderr"); then
  printf 'install-model-tools: cannot check the Quint release pairing\n' >&2
  cat -- "$pairing_stderr" >&2
  exit 1
fi
rm -f -- "$pairing_stderr"
trap - EXIT
if [[ -n $pairing ]]; then
  while IFS=$'\t' read -r _ _ problem; do
    printf 'install-model-tools: %s: %s\n' "$CI_TOOLS_MANIFEST" "$problem" >&2
  done <<<"$pairing"
  exit 1
fi

mkdir -p -m 0755 -- "$1"
tools_dir=$(cd -- "$1" && pwd -P)
quint_home="$tools_dir/quint-home"

# Install one row. The staging directory and destination share a parent so the final move
# publishes the complete payload and its marker in one rename.
install_row() (
  local row=$1 version=$2 dest=$3 executable=$4 required_file=${5:-}
  local digest marker stage payload
  digest=$(ci_tools_digest "$row")
  marker=".ci-tools-$row"
  complete_install() {
    [[ -x "$1/$executable" && ( -z "$required_file" || -f "$1/$required_file" ) ]]
  }
  log_install() {
    printf 'install-model-tools: %s %s sha256 %s: %s\n' "$row" "$version" "$digest" "$1" >&2
  }
  if [[ -f "$dest/$marker" && $(<"$dest/$marker") == "$digest" ]] && complete_install "$dest"; then
    log_install 'existing-install, already installed; nothing to install'
    return 0
  fi

  mkdir -p -- "${dest%/*}"
  stage=$(mktemp -d "${dest%/*}/.$row.XXXXXX")
  trap 'rm -rf -- "$stage"' EXIT
  ci_tools_fetch "$row" "$stage/asset" >&2 || return

  payload="$stage/payload"
  mkdir -- "$payload"
  if [[ $row == "$quint_row" ]]; then
    chmod 0755 -- "$stage/asset"
    mv -- "$stage/asset" "$payload/quint"
  else
    tar -xzf "$stage/asset" -C "$payload"
    if [[ $row == "$jre_row" ]]; then
      local top=("$payload"/jdk-*-jre)
      if [[ ${#top[@]} != 1 || ! -d ${top[0]} ]]; then
        log_install 'expected one JRE directory'
        return 1
      fi
      payload=${top[0]}
    fi
  fi
  if ! complete_install "$payload"; then
    log_install 'release asset is missing the expected files'
    return 1
  fi
  printf '%s\n' "$digest" > "$payload/$marker"
  rm -rf -- "$dest"
  mv -T -- "$payload" "$dest"
)

# Read rows in this shell so command substitutions and install_row inherit the cache.
ci_tools_digest "$quint_row" >/dev/null
ci_tools_digest "$evaluator_row" >/dev/null
quint_version=$(ci_tools_field "$quint_row" version)
evaluator_version=$(ci_tools_field "$evaluator_row" version)
quint_dir="$tools_dir/quint-$quint_version"
install_row "$quint_row" "$quint_version" "$quint_dir" quint
install_row "$evaluator_row" "$evaluator_version" "$quint_home/rust-evaluator-v$evaluator_version" quint_evaluator

if [[ $with_java == true ]]; then
  ci_tools_digest "$jre_row" >/dev/null
  ci_tools_digest "$apalache_row" >/dev/null
  jre_version=$(ci_tools_field "$jre_row" version)
  apalache_version=$(ci_tools_field "$apalache_row" version)
  java_home="$tools_dir/jre-$jre_version"
  install_row "$jre_row" "$jre_version" "$java_home" bin/java
  install_row "$apalache_row" "$apalache_version" "$quint_home/apalache-dist-$apalache_version" \
    apalache/bin/apalache-mc apalache/lib/apalache.jar
fi

printf 'QUINT=%s\nQUINT_VERSION=%s\nQUINT_HOME=%s\nQUINT_EVALUATOR_VERSION=%s\n' \
  "$quint_dir/quint" "$quint_version" "$quint_home" "$evaluator_version"
if [[ $with_java == true ]]; then
  printf 'JAVA_HOME=%s\nAPALACHE_VERSION=%s\n' "$java_home" "$apalache_version"
fi
