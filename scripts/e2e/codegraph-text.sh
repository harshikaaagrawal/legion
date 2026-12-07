#!/usr/bin/env bash
# The live proof that CodeGraph shows the launcher's warm-up rule, not index maintenance advice,
# to a Legion role session and its deep-worker. Oh My Pi calls the real plugin and the image's
# CodeGraph CLI against a scratch index with one changed file; all model requests go to a stand-in.
#
# Needs a Legion issue pod or a host laid out as the worker image is: the pinned Oh My Pi
# (LEGION_OMP_PATH), bun with this repository's node_modules, the image's CodeGraph CLI at
# /opt/codegraph/bin/codegraph, git, and a loopback port for its model stand-in; with --tree it takes
# an installed @bopstack/pi-codegraph directory, and with --installed the worker image's own
# installed plugin tree under /opt/omp-plugins and its deployed legion profile under
# /home/legion/.omp/profiles/legion, which no GitHub-hosted runner carries.
# TMPDIR must be set to an absolute directory outside /tmp, HOME, this repository checkout and
# LEGION_WORKSPACE. --keep keeps and prints the scratch directory, including requests.json. Exit 0
# on a pass, 1 on a failed setup or check, 2 on bad arguments.
#
# Usage: bash scripts/e2e/codegraph-text.sh (--tree <dir> | --installed) [--keep]
set -euo pipefail

root=$(cd "$(dirname "$0")/../.." && pwd)
for tool in bun git flock; do
  if ! command -v "$tool" >/dev/null; then
    printf 'fail setup: %s is not on PATH\n' "$tool" >&2
    exit 1
  fi
done
if [[ ${LEGION_OMP_PATH:-} != /* || ! -f $LEGION_OMP_PATH || ! -x $LEGION_OMP_PATH ]]; then
  echo 'fail setup: LEGION_OMP_PATH must name an absolute executable file' >&2
  exit 1
fi
if [[ ! -x /opt/codegraph/bin/codegraph || ! -d $root/node_modules ]]; then
  echo "fail setup: need /opt/codegraph/bin/codegraph and the checkout's node_modules (run bun install)" >&2
  exit 1
fi
# Resolve a relative --tree from the caller's directory, not the repository root.
export CODEGRAPH_TEXT_CALLER_DIR="$PWD"
cd "$root"
exec bun scripts/e2e/codegraph-text.ts "$@"
