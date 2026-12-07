#!/usr/bin/env bash
set -euo pipefail
shopt -s inherit_errexit

script_dir=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
check_script="$script_dir/check-action-pins.sh"
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT

# shellcheck source=.github/scripts/test-lib.sh
source "$script_dir/test-lib.sh"

# colon is the colon of a path:line that the check under test prints. It is built at run
# time so that this file's text holds no path followed by a colon and a line number, which
# ci_citations.py refuses wherever it stands under .github.
colon=':'

SHA=fbc6f3992d24b796d5a048ff273f7fcc4a7b6c09

fixture() {
  local root="$work/$1"
  if [ -e "$root" ]; then
    echo "  FAIL: the fixture name '$1' is already taken by an earlier case" >&2
    return 1
  fi
  mkdir -p "$root/.github/scripts" "$root/.github/workflows"
  ln -s "$check_script" "$root/.github/scripts/check-action-pins.sh"
  echo "$root"
}

run_check() {
  local root=$1
  set +e
  out=$(cd "$root" && "./.github/scripts/check-action-pins.sh" 2>&1)
  status=$?
  set -e
}

echo "case: every remote uses, in a workflow and a composite action, is pinned to a commit SHA"
root=$(fixture green)
cat > "$root/.github/workflows/ci.yaml" <<YAML
name: CI
on: push
jobs:
  build:
    runs-on: ubuntu-24.04
    steps:
      - uses: actions/checkout@${SHA} # v5.1.0
      - uses: ./.github/actions/local
YAML
mkdir -p "$root/.github/actions/local"
cat > "$root/.github/actions/local/action.yml" <<YAML
name: Local
runs:
  using: composite
  steps:
    - uses: oven-sh/setup-bun@${SHA} # v2.2.0
YAML
run_check "$root"
check "exits 0" "$(is "$status" 0)"
check "says what it covered" "$(contains "$out" 'every remote action across 2 files is pinned')"
check "and that no step uses setup-go" "$(contains "$out" 'and no step uses actions/setup-go$')"
check "and names no admitted call, with no such call in the tree" \
  "$(contains "$out" '^every remote action across 2 files is pinned to a commit SHA, and no step uses actions/setup-go$')"

echo "case: a floating tag fails"
root=$(fixture tag)
cat > "$root/.github/workflows/ci.yaml" <<'YAML'
name: CI
on: push
jobs:
  build:
    runs-on: ubuntu-24.04
    steps:
      - uses: actions/checkout@v5
YAML
run_check "$root"
check "exits 1" "$(is "$status" 1)"
check "names the file, line and ref" \
  "$(contains "$out" ".github/workflows/ci.yaml${colon}7: 'actions/checkout@v5' is pinned to 'v5', not a 40-character commit SHA")"

echo "case: a short SHA fails"
root=$(fixture short-sha)
cat > "$root/.github/workflows/ci.yaml" <<'YAML'
name: CI
on: push
jobs:
  build:
    runs-on: ubuntu-24.04
    steps:
      - uses: actions/checkout@fbc6f39
YAML
run_check "$root"
check "exits 1" "$(is "$status" 1)"
check "names it" "$(contains "$out" "'actions/checkout@fbc6f39' is pinned to 'fbc6f39'")"

echo "case: an upper-case SHA fails"
root=$(fixture upper-sha)
cat > "$root/.github/workflows/ci.yaml" <<YAML
name: CI
on: push
jobs:
  build:
    runs-on: ubuntu-24.04
    steps:
      - uses: actions/checkout@${SHA^^}
YAML
run_check "$root"
check "exits 1" "$(is "$status" 1)"
check "names it" "$(contains "$out" ", not a 40-character commit SHA")"

echo "case: a ref-less uses fails"
root=$(fixture refless)
cat > "$root/.github/workflows/ci.yaml" <<'YAML'
name: CI
on: push
jobs:
  build:
    runs-on: ubuntu-24.04
    steps:
      - uses: actions/checkout
YAML
run_check "$root"
check "exits 1" "$(is "$status" 1)"
check "says there is no ref to pin" "$(contains "$out" 'names no ref')"

echo "case: a local path and a Docker reference are out of scope"
root=$(fixture local-and-docker)
cat > "$root/.github/workflows/ci.yaml" <<'YAML'
name: CI
on: push
jobs:
  build:
    runs-on: ubuntu-24.04
    steps:
      - uses: ./.github/actions/local
      - uses: docker://alpine:3.19
YAML
run_check "$root"
check "exits 0" "$(is "$status" 0)"

echo "case: a reusable-workflow call at job level is checked too"
root=$(fixture job-uses)
cat > "$root/.github/workflows/ci.yaml" <<'YAML'
name: CI
on: push
jobs:
  build:
    uses: octo-org/octo-repo/.github/workflows/build.yaml@v1
YAML
run_check "$root"
check "exits 1" "$(is "$status" 1)"
check "names the job-level call" "$(contains "$out" "octo-org/octo-repo/.github/workflows/build.yaml@v1' is pinned to 'v1'")"

results_caller() {
  local root=$1 file=$2 uses=$3
  printf 'name: CI results push\non: push\njobs:\n  ci-results:\n    uses: %s\n' "$uses" > "$root/.github/workflows/$file"
}

echo "case: ci-results-push.yaml's job calling ci-results.yaml at main, the one admitted call, passes"
root=$(fixture results-call-main)
results_caller "$root" ci-results-push.yaml cybermonklabs/legion/.github/workflows/ci-results.yaml@main
run_check "$root"
check "exits 0" "$(is "$status" 0)"
check "says what it covered" "$(contains "$out" 'every remote action across 1 files is pinned')"
check "names the admitted call, its file and its uses" \
  "$(contains "$out" "^every remote action across 1 files is pinned to a commit SHA but the one admitted call ('cybermonklabs/legion/.github/workflows/ci-results.yaml@main' in .github/workflows/ci-results-push.yaml), and no step uses actions/setup-go\$")"

echo "case: another workflow file calling ci-results.yaml at main fails"
root=$(fixture results-call-other-file)
results_caller "$root" ci.yaml cybermonklabs/legion/.github/workflows/ci-results.yaml@main
run_check "$root"
check "exits 1" "$(is "$status" 1)"
check "names the file and the uses" \
  "$(contains "$out" "^::error::.github/workflows/ci.yaml${colon}5: 'cybermonklabs/legion/.github/workflows/ci-results.yaml@main' is pinned to 'main', not a 40-character commit SHA")"

echo "case: ci-results-push.yaml calling another file of this repository at main fails"
root=$(fixture results-call-other-workflow)
results_caller "$root" ci-results-push.yaml cybermonklabs/legion/.github/workflows/ci.yaml@main
run_check "$root"
check "exits 1" "$(is "$status" 1)"
check "names the file and the uses" \
  "$(contains "$out" "^::error::.github/workflows/ci-results-push.yaml${colon}5: 'cybermonklabs/legion/.github/workflows/ci.yaml@main' is pinned to 'main', not a 40-character commit SHA")"

for ref in develop v1; do
  echo "case: ci-results-push.yaml calling ci-results.yaml at '$ref' fails"
  root=$(fixture "results-call-at-$ref")
  results_caller "$root" ci-results-push.yaml "cybermonklabs/legion/.github/workflows/ci-results.yaml@$ref"
  run_check "$root"
  check "exits 1" "$(is "$status" 1)"
  check "names the file and the uses" \
    "$(contains "$out" "^::error::.github/workflows/ci-results-push.yaml${colon}5: 'cybermonklabs/legion/.github/workflows/ci-results.yaml@$ref' is pinned to '$ref', not a 40-character commit SHA")"
done

echo "case: a step of ci-results-push.yaml using another repository's action at a floating ref fails"
root=$(fixture results-call-step)
cat > "$root/.github/workflows/ci-results-push.yaml" <<'YAML'
name: CI results push
on: push
jobs:
  ci-results:
    uses: cybermonklabs/legion/.github/workflows/ci-results.yaml@main
  other:
    runs-on: ubuntu-24.04
    steps:
      - uses: actions/checkout@v4
YAML
run_check "$root"
check "exits 1" "$(is "$status" 1)"
check "names the file and the uses" \
  "$(contains "$out" "^::error::.github/workflows/ci-results-push.yaml${colon}9: 'actions/checkout@v4' is pinned to 'v4', not a 40-character commit SHA")"
check "counts that one alone" "$(contains "$out" '^1 remote action(s) not pinned to a commit SHA')"
check "and not the admitted call" "$(is "$(contains "$out" 'ci-results.yaml@main')" false)"

echo "case: a file that cannot be parsed as YAML"
root=$(fixture bad-yaml)
printf 'name: CI\non: [push\n' > "$root/.github/workflows/ci.yaml"
run_check "$root"
check "exits 1" "$(is "$status" 1)"
check "names the file, without a traceback" "$(contains "$out" 'is not valid YAML')"
check "no traceback" "$(is "$(contains "$out" 'Traceback')" false)"

setup_go_workflow() {
  local root=$1 inputs=$2
  {
    printf 'name: CI\non: push\njobs:\n  build:\n    runs-on: ubuntu-24.04\n    steps:\n'
    printf '      - uses: actions/setup-go@%s # v7.0.0\n' "$SHA"
    if [ -n "$inputs" ]; then printf '        with:\n%s\n' "$inputs"; fi
  } > "$root/.github/workflows/ci.yaml"
}

echo "case: a setup-go step with both inputs, in a workflow and in a composite action, passes"
root=$(fixture setup-go-green)
setup_go_workflow "$root" "          go-version-file: go.mod
          go-download-base-url: https://go.dev/dl
          token: ''"
mkdir -p "$root/.github/actions/local"
cat > "$root/.github/actions/local/action.yml" <<YAML
name: Local
runs:
  using: composite
  steps:
    - uses: actions/setup-go@${SHA} # v7.0.0
      with:
        go-version-file: go.mod
        go-download-base-url: https://go.dev/dl
        token: ""
YAML
run_check "$root"
check "exits 0" "$(is "$status" 0)"
check "counts both setup-go steps" "$(contains "$out" 'and all 2 actions/setup-go steps read Go from go.dev$')"

echo "case: a planted setup-go step with neither input fails by name"
root=$(fixture setup-go-neither)
setup_go_workflow "$root" "          go-version-file: go.mod
          cache: false"
run_check "$root"
check "exits 1" "$(is "$status" 1)"
check "names the file, the line and both inputs" \
  "$(contains "$out" "^::error::.github/workflows/ci.yaml${colon}7: 'actions/setup-go@$SHA' lacks go-download-base-url: https://go.dev/dl and token: '' under with:")"
check "says why" "$(contains "$out" "reads Go's version list through the GitHub API with the job's GITHUB_TOKEN")"
check "counts it" "$(contains "$out" '1 of 1 actions/setup-go step(s) not reading Go from go.dev')"

echo "case: a setup-go step with no with: at all fails"
root=$(fixture setup-go-no-with)
setup_go_workflow "$root" ""
run_check "$root"
check "exits 1" "$(is "$status" 1)"
check "names both inputs" "$(contains "$out" "ci.yaml${colon}7: 'actions/setup-go@$SHA' lacks go-download-base-url: https://go.dev/dl and token: ''")"

echo "case: the base URL alone fails, since setup-go would send the job's token to go.dev"
root=$(fixture setup-go-no-token)
setup_go_workflow "$root" "          go-version-file: go.mod
          go-download-base-url: https://go.dev/dl"
run_check "$root"
check "exits 1" "$(is "$status" 1)"
check "names the token alone" "$(contains "$out" "ci.yaml${colon}7: 'actions/setup-go@$SHA' lacks token: '' under with:")"

echo "case: the job's token named in place of the empty one fails"
root=$(fixture setup-go-github-token)
setup_go_workflow "$root" "          go-version-file: go.mod
          go-download-base-url: https://go.dev/dl
          token: \${{ github.token }}"
run_check "$root"
check "exits 1" "$(is "$status" 1)"
check "names the token" "$(contains "$out" "lacks token: '' under with:")"
check "prints no input value" "$(is "$(contains "$out" 'github.token')" false)"

echo "case: another base URL fails"
root=$(fixture setup-go-mirror)
setup_go_workflow "$root" "          go-version-file: go.mod
          go-download-base-url: https://mirror.example/go
          token: ''"
run_check "$root"
check "exits 1" "$(is "$status" 1)"
check "names the base URL alone" "$(contains "$out" "ci.yaml${colon}7: 'actions/setup-go@$SHA' lacks go-download-base-url: https://go.dev/dl under with:")"
check "prints no input value" "$(is "$(contains "$out" 'mirror.example')" false)"

echo "case: a composite action's setup-go step is held to the rule too"
root=$(fixture setup-go-composite)
mkdir -p "$root/.github/actions/local"
cat > "$root/.github/actions/local/action.yml" <<YAML
name: Local
runs:
  using: composite
  steps:
    - uses: actions/setup-go@${SHA} # v7.0.0
      with:
        go-version-file: go.mod
YAML
run_check "$root"
check "exits 1" "$(is "$status" 1)"
check "names the action file and line" "$(contains "$out" ".github/actions/local/action.yml:5: 'actions/setup-go@$SHA' lacks go-download-base-url")"

# A setup-go step spelled with the case GitHub ignores, on line 7, with no inputs: GitHub resolves
# `Actions/setup-go@<sha>` and `actions/Setup-Go@<sha>` to the same action, so the rule holds
# either spelling to the two inputs.
for spelling in Actions/setup-go actions/Setup-Go; do
  echo "case: '$spelling', a spelling GitHub resolves to actions/setup-go, is held to the rule"
  root=$(fixture "setup-go-case-${spelling//\//-}")
  cat > "$root/.github/workflows/ci.yaml" <<YAML
name: CI
on: push
jobs:
  build:
    runs-on: ubuntu-24.04
    steps:
      - uses: ${spelling}@${SHA} # v7.0.0
        with:
          go-version-file: go.mod
YAML
  run_check "$root"
  check "exits 1" "$(is "$status" 1)"
  check "names the step as written" \
    "$(contains "$out" "^::error::.github/workflows/ci.yaml${colon}7: '$spelling@$SHA' lacks go-download-base-url: https://go.dev/dl and token: '' under with:")"
done

# A composite action with a setup-go step and no inputs, at .github/actions/<dir>/go/action.yml:
# a workflow can call one committed under vendor/ or .venv/ like any other.
for dir in vendor .venv; do
  echo "case: a composite action under a $dir directory is read"
  root=$(fixture "setup-go-under-$dir")
  mkdir -p "$root/.github/actions/$dir/go"
  cat > "$root/.github/actions/$dir/go/action.yml" <<YAML
name: Go
runs:
  using: composite
  steps:
    - uses: actions/setup-go@${SHA} # v7.0.0
      with:
        go-version-file: go.mod
YAML
  run_check "$root"
  check "exits 1" "$(is "$status" 1)"
  check "names the action file and line" \
    "$(contains "$out" "^::error::.github/actions/$dir/go/action.yml:5: 'actions/setup-go@$SHA' lacks go-download-base-url")"
done

echo "case: node_modules, which .gitignore keeps out of every checkout, is still not read"
root=$(fixture setup-go-node-modules)
mkdir -p "$root/node_modules/some-package"
cat > "$root/node_modules/some-package/action.yml" <<'YAML'
name: A dependency's own action
runs:
  using: composite
  steps:
    - uses: actions/setup-go@v7
YAML
run_check "$root"
check "exits 0" "$(is "$status" 0)"
check "reads no file there" "$(contains "$out" 'every remote action across 0 files is pinned to a commit SHA, and no step uses actions/setup-go$')"

# buildx_workflow <root> <inputs>: .github/workflows/ci.yaml with one job, build, whose one step
# uses docker/setup-buildx-action, in the file's seventh line, with <inputs> under with: (and no
# with: when empty).
buildx_workflow() {
  local root=$1 inputs=$2
  {
    printf 'name: CI\non: push\njobs:\n  build:\n    runs-on: ubuntu-24.04\n    steps:\n'
    printf '      - uses: docker/setup-buildx-action@%s # v4.4.1\n' "$SHA"
    if [ -n "$inputs" ]; then printf '        with:\n%s\n' "$inputs"; fi
  } > "$root/.github/workflows/ci.yaml"
}

echo "case: a buildx step that leaves cleanup out is refused, naming the file and the job"
root=$(fixture buildx-no-cleanup)
buildx_workflow "$root" "          driver-opts: provenance-add-gha=false"
run_check "$root"
check "exits 1" "$(is "$status" 1)"
check "names the file, the line, the step and the job" \
  "$(contains "$out" "^::error::.github/workflows/ci.yaml${colon}7: 'docker/setup-buildx-action@$SHA' in job build lacks cleanup: false under with:")"
check "says why" "$(contains "$out" "the Post step's builder teardown")"
check "counts it" "$(contains "$out" '1 of 1 docker/setup-buildx-action step(s) not setting cleanup: false')"
root=$(fixture buildx-no-with)
buildx_workflow "$root" ""
run_check "$root"
check "a buildx step with no with: at all fails" "$(is "$status" 1)"
check "  and is named" \
  "$(contains "$out" "^::error::.github/workflows/ci.yaml${colon}7: 'docker/setup-buildx-action@$SHA' in job build lacks cleanup: false under with:")"

echo "case: a buildx step with cleanup: false passes"
root=$(fixture buildx-cleanup-false)
buildx_workflow "$root" "          cleanup: false
          driver-opts: provenance-add-gha=false"
run_check "$root"
check "exits 0" "$(is "$status" 0)"
check "counts the buildx step it held to the rule" "$(contains "$out" 'all 1 docker/setup-buildx-action steps set cleanup: false')"

# GitHub hands every with: value to the action as a string, and the action reads cleanup through
# core.getBooleanInput, which reads the string 'false' as false, as it reads YAML's false.
echo "case: a buildx step with cleanup: 'false', a quoted string the action reads as false, passes"
root=$(fixture buildx-cleanup-quoted-false)
buildx_workflow "$root" "          cleanup: 'false'"
run_check "$root"
check "exits 0" "$(is "$status" 0)"
check "counts the buildx step it held to the rule" "$(contains "$out" 'all 1 docker/setup-buildx-action steps set cleanup: false')"

echo "case: a buildx step with cleanup: true is refused"
root=$(fixture buildx-cleanup-true)
buildx_workflow "$root" "          cleanup: true"
run_check "$root"
check "exits 1" "$(is "$status" 1)"
check "names the file, the line, the step and the job" \
  "$(contains "$out" "^::error::.github/workflows/ci.yaml${colon}7: 'docker/setup-buildx-action@$SHA' in job build lacks cleanup: false under with:")"

# YAML 1.1 collapses plain no/off to False. The checker must require an accepted false literal.
echo "case: a buildx step with cleanup: no is refused rather than treated as false"
root=$(fixture buildx-cleanup-no)
buildx_workflow "$root" "          cleanup: no"
run_check "$root"
check "exits 1" "$(is "$status" 1)"
check "names the file, the line, the step and the job" \
  "$(contains "$out" "^::error::.github/workflows/ci.yaml${colon}7: 'docker/setup-buildx-action@$SHA' in job build lacks cleanup: false under with:")"

# buildx_alias_workflow <root> <inputs>: .github/workflows/ci.yaml whose job build holds the
# buildx step as the anchor &image_buildx, its uses: in the file's eighth line, with <inputs>
# under with:, and whose job merge-window runs it again as the alias *image_buildx, as
# .github/workflows/release-envoy-listener.yaml does.
buildx_alias_workflow() {
  local root=$1 inputs=$2
  {
    printf 'name: CI\non: push\njobs:\n  build:\n    runs-on: ubuntu-24.04\n    steps:\n'
    printf '      - &image_buildx\n        uses: docker/setup-buildx-action@%s # v4.4.1\n' "$SHA"
    printf '        with:\n%s\n' "$inputs"
    printf '  merge-window:\n    runs-on: ubuntu-24.04\n    steps:\n      - *image_buildx\n'
  } > "$root/.github/workflows/ci.yaml"
}

echo "case: an anchored buildx step aliased in a second job is read in both"
root=$(fixture buildx-alias)
buildx_alias_workflow "$root" "          driver-opts: provenance-add-gha=false"
run_check "$root"
check "exits 1" "$(is "$status" 1)"
check "names the anchor's job" \
  "$(contains "$out" "^::error::.github/workflows/ci.yaml${colon}8: 'docker/setup-buildx-action@$SHA' in job build lacks cleanup: false under with:")"
check "and the alias's job" \
  "$(contains "$out" "^::error::.github/workflows/ci.yaml${colon}8: 'docker/setup-buildx-action@$SHA' in job merge-window lacks cleanup: false under with:")"
check "counts both steps" "$(contains "$out" '2 of 2 docker/setup-buildx-action step(s) not setting cleanup: false')"
root=$(fixture buildx-alias-cleanup-false)
buildx_alias_workflow "$root" "          cleanup: false
          driver-opts: provenance-add-gha=false"
run_check "$root"
check "with cleanup: false on the anchor it passes" "$(is "$status" 0)"
check "  counting both steps" "$(contains "$out" 'all 2 docker/setup-buildx-action steps set cleanup: false')"

# buildx_action <root> <inputs>: the composite action .github/actions/buildx/action.yml, whose one
# step uses docker/setup-buildx-action, in the file's fifth line, with <inputs> under with:.
buildx_action() {
  local root=$1 inputs=$2
  mkdir -p "$root/.github/actions/buildx"
  {
    printf 'name: Buildx\nruns:\n  using: composite\n  steps:\n'
    printf '    - uses: docker/setup-buildx-action@%s # v4.4.1\n' "$SHA"
    printf '      with:\n%s\n' "$inputs"
  } > "$root/.github/actions/buildx/action.yml"
}

echo "case: a composite action's buildx step is held to the rule too"
root=$(fixture buildx-composite)
buildx_action "$root" "        driver-opts: provenance-add-gha=false"
run_check "$root"
check "exits 1" "$(is "$status" 1)"
check "names the action file, the line and the step" \
  "$(contains "$out" "^::error::.github/actions/buildx/action.yml${colon}5: 'docker/setup-buildx-action@$SHA' lacks cleanup: false under with:")"
root=$(fixture buildx-composite-cleanup-false)
buildx_action "$root" "        cleanup: false"
run_check "$root"
check "with cleanup: false it passes" "$(is "$status" 0)"
check "  counting the step" "$(contains "$out" 'all 1 docker/setup-buildx-action steps set cleanup: false')"

summary "check-action-pins.sh"
