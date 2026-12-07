#!/usr/bin/env bash
# ci-ok's four classes of a router's jobs, read off each job's own `if:` by ci-ok-classes.jq
# (its header says how), printed as one JSON object: selected_by, pull_request_only,
# merge_group_only, always_run and unclassified. With --outputs, the same five as step outputs, one
# `name=<JSON>` line each, for `>> "$GITHUB_OUTPUT"`.
#
# The ci-ok job runs it before its verdict, and ci-ok-report.sh before the verdict it posts; both
# hand the four classes to ci-ok.sh. No list of the classes is written in ci.yaml: a job's `if:`
# is the one place that says what selects it.
#
# Exits non-zero, printing nothing on standard output, when the file cannot be read as YAML or
# CI_OK_EXEMPT is not a JSON array.
#
# Run from anywhere: .github/scripts/ci-ok-classes.sh <workflow> [--outputs]
# Its tests are in ci-ok-report.test.sh, which ci.yaml's test job runs.
set -euo pipefail
shopt -s inherit_errexit

if [ $# -lt 1 ] || [ $# -gt 2 ] || { [ $# -eq 2 ] && [ "$2" != --outputs ]; }; then
  echo "ci-ok-classes.sh: usage: ci-ok-classes.sh <workflow> [--outputs]" >&2
  exit 2
fi
script_dir=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
document=$(yq -o=json '.' "$1")
classes=$(jq -c -f "$script_dir/ci-ok-classes.jq" <<<"$document")
if [ $# -eq 2 ]; then
  jq -r 'to_entries[] | "\(.key)=\(.value | tojson)"' <<<"$classes"
else
  printf '%s\n' "$classes"
fi
