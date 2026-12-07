#!/usr/bin/env bash
# dispatch-modules-mode prints the check that the lint job's step "Dispatch reaches Envoy through
# public packages" (.github/workflows/ci-job-lint.yaml) runs first: `check --exact` or `check`, the
# arguments of `go run ./cmd/dispatch-modules` in packages/envoy
# (.github/ci-notes/ci.md#dispatch-reaches-envoy-through-public-packages).
#
# check holds the committed lint rules, the lint's package list and the baseline to what the module
# notes decide. check --exact also holds them to the bytes `write` makes. The choice:
#   * pull_request, a move: the diff from the first parent of the commit the run checked out adds a
#     file tools/moves/registry/<id>/manifest.json, and that commit holds
#     tools/moves/registry/registry_test.go, whose TestRegistryMoves holds each registry directory
#     a head adds to its map applied to its merge base (tools/moves/README.md). check: a move's map
#     renames the generated entries and runs no write, so its bytes may differ from write's where
#     its decisions do not.
#   * pull_request, no move, and that diff changes packages/envoy/.golangci-boundaries.yml or
#     packages/envoy/internal/dispatch/tables/lint-packages.txt: check --exact.
#   * pull_request, any other change: check.
#   * merge_group and every other event: check.
# A manifest's name alone is no move: without registry_test.go at the head nothing holds the tree
# to the map, and a pull request that adds a manifest would skip check --exact.
#
# On a pull request the commit the run checked out is GitHub's merge commit, whose first parent is
# the base it merges onto. actions/checkout leaves the run's tree one commit deep, so the script
# fetches that commit with its parents through fetch-depth-if-shallow.sh --depth=2, as
# edited-migrations-base.sh does. When it cannot fetch or read the first parent, it prints an
# ::error and exits 2, a choice that could not be made: it never falls back to check, which would
# let a change to an output pass on its decisions alone. Any other command that fails exits with
# that command's status, so the step fails closed.
#
# Its input: GITHUB_EVENT_NAME, the event, as Actions sets it. Stdout holds `check --exact` or
# `check` and nothing else. Every message goes to stderr: the line that names the choice and why,
# a refusal as an ::error line, and git's own output.
#
# Run inside the checkout: .github/scripts/dispatch-modules-mode.sh
# Its tests are in dispatch-modules-mode.test.sh, which ci.yaml's test job runs.
set -euo pipefail
shopt -s inherit_errexit

script_dir=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
event=${GITHUB_EVENT_NAME:?GITHUB_EVENT_NAME must name the event}

if [ "$event" != pull_request ]; then
  echo "dispatch-modules mode: check: this $event run is no pull request, and only a pull request's change to an output is held to write's bytes" >&2
  echo check
  exit 0
fi

# The paths below are the repository's, whichever directory of the checkout the script runs from.
cd "$(git rev-parse --show-toplevel)"
config=packages/envoy/.golangci-boundaries.yml
list=packages/envoy/internal/dispatch/tables/lint-packages.txt
registry_test=tools/moves/registry/registry_test.go

head=$(git rev-parse --verify 'HEAD^{commit}')
unknown="so whether the change is a move, or changes $config or $list, is unknown"
if ! "$script_dir/fetch-depth-if-shallow.sh" --depth=2 --no-tags origin "$head" >&2; then
  echo "::error file=.github/scripts/dispatch-modules-mode.sh::the fetch of $head, the commit this pull_request run checked out, with its first parent failed, $unknown" >&2
  exit 2
fi
if ! parent=$(git rev-parse --verify --quiet "$head^1^{commit}"); then
  echo "::error file=.github/scripts/dispatch-modules-mode.sh::$head, the commit this pull_request run checked out, has no first parent this checkout can read, $unknown" >&2
  exit 2
fi

manifests=$(git diff --name-only --no-renames --diff-filter=A "$parent" "$head" -- ':(glob)tools/moves/registry/*/manifest.json')
outputs=$(git diff --name-only --no-renames "$parent" "$head" -- "$config" "$list")
held=$(git ls-tree --name-only "$head" -- "$registry_test")
change="this pull_request run's change from $parent, the first parent of $head,"

if [ -n "$manifests" ] && [ -n "$held" ]; then
  echo "dispatch-modules mode: check: $change is a move: it adds ${manifests//$'\n'/, } and the head holds $registry_test" >&2
  echo check
elif [ -n "$outputs" ]; then
  if [ -n "$manifests" ]; then
    move="it adds ${manifests//$'\n'/, } but the head holds no $registry_test, so it is no move"
  else
    move="it adds no tools/moves/registry/<id>/manifest.json, so it is no move"
  fi
  echo "dispatch-modules mode: check --exact: $change changes ${outputs//$'\n'/ and }, and $move" >&2
  echo check --exact
else
  echo "dispatch-modules mode: check: $change changes neither $config nor $list" >&2
  echo check
fi
