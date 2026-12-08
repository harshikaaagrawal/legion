#!/usr/bin/env bash
# Prove Dispatch's delivery rank and the daemon's admission line on isolated PostgreSQL databases and JetStream.
# See scripts/e2e/docs/delivery-rank.md for prerequisites, evidence and step selection.
set -euo pipefail

root=$(cd "$(dirname "$0")/../.." && pwd)
export LEGION_E2E_REPO_ROOT="$root"
export DELIVERY_RANK_BASE_COMMIT=''
if [ "$#" -ne 0 ]; then
  if [ "$#" -ne 2 ] || [ "$1" != --base-commit ] || [ -z "$2" ]; then
    echo 'FAIL prerequisites: usage: delivery-rank.sh [--base-commit <rev>]' >&2
    echo 'delivery rank e2e: FAIL at prerequisites' >&2
    exit 2
  fi
  export DELIVERY_RANK_BASE_COMMIT="$2"
fi
export GOMAXPROCS=2
export GOFLAGS="${GOFLAGS:+$GOFLAGS }-p=1"
# shellcheck source-path=SCRIPTDIR source=lib/live-daemon-proof.sh
. "$root/scripts/e2e/lib/live-daemon-proof.sh"
live_daemon_proof 'delivery rank' delivery-rank TestDeliveryRankLive "${DELIVERY_RANK_EVIDENCE_DIR:-}"
