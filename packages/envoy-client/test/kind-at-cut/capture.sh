#!/usr/bin/env bash
# Run outside bun test, with the caller's LEGION_PROOF_DEADLINE_MS.
# The supplied stamped build is started as-is. This script builds nothing.
usage() {
  printf '%s\n' 'usage: capture.sh --server <stamped-build-dir> --out <dir>' >&2
  exit 2
}
server=
out=
while (($#)); do
  case "$1" in
    --server) (($# >= 2)) || usage; server=$2; shift 2 ;;
    --out) (($# >= 2)) || usage; out=$2; shift 2 ;;
    *) usage ;;
  esac
done
[[ -n "$server" && -n "$out" ]] || usage
here=$(CDPATH='' cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd -P) || exit 1
work=$(mktemp -d "${TMPDIR:-/tmp}/kind-at-cut.XXXXXXXX") || exit 1
trap 'rm -rf -- "$work"' EXIT
child=
stopping=
# Stops the capture with SIGTERM, which capture.ts answers with its one stop, and keeps $1 as this
# script's status.
stop_capture() {
  trap '' INT TERM
  stopping=$1
  if [[ -n "$child" ]]; then
    kill -TERM "$child" 2>/dev/null
    wait "$child"
    child=
  fi
}
trap 'stop_capture 130' INT
trap 'stop_capture 143' TERM
[[ -z "$stopping" ]] || exit "$stopping"
bun "$here/capture.ts" --server "$server" --out "$out" --work "$work" &
child=$!
# A signal that came before $! named the child found nothing to stop.
if [[ -n "$stopping" ]]; then
  stop_capture "$stopping"
fi
status=0
if [[ -n "$child" ]]; then
  wait "$child"
  status=$?
fi
exit "${stopping:-$status}"
