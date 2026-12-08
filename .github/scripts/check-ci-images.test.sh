#!/usr/bin/env bash
# Tests for `check-ci-images.sh`: one red case per rule it enforces, under the mode that owns
# that refusal, one per ground of its exception list, and the repository's own tree in the
# package mode, which is the one mode a case of it is left for.
#
# Each case builds a miniature repository under a temporary directory and symlinks the real
# script, the path model its sweep walks the tree with (workflow_paths.py) and the reference
# grammar it reads a reference with (ci_images.py), into it, so the code under test is the code
# CI runs, not a copy that can drift: the script resolves its root from its own path
# (`cd "$(dirname "$0")/../.."`), which the symlink puts at the fixture root.
# A fixture holds every file CI's reach names, because the check fails on a reach file that is
# gone.
#
# NO CASE REACHES THE NETWORK. Every case but one reads the package through
# CI_IMAGES_MANIFEST_HEAD: when that variable is set, the check runs the command it names once
# per try of each row's read and reads what the command prints — the HTTP status code of the
# manifest HEAD, and after it the recipe label the check names (its second argument) of the
# image at that digest, where the stand-in answers for one, or else a line naming the transport
# error that try ended in. Most cases set it to `head.sh` below, which answers 200 for every
# digest but the ones MISSING names, 404 for those, and the label LABELS pairs with a digest;
# the mode case and the transport cases set it to `spy.sh`, which logs each digest it is asked
# about and answers each try of a digest from a list where SPY_ANSWERS gives one. The proxy case
# leaves the variable unset, so the check reads through urllib as it does in CI, behind an
# https_proxy naming `proxy.py` below on 127.0.0.1, which answers for ghcr.io itself and
# forwards nothing.
# So the two checks that read ghcr.io are driven by a case, and nothing is pulled.
#
# EVERY CASE NAMES ITS MODE. The check takes one mode: `tree` runs the checks that read the
# files of the tree, and `package` runs the two that read ghcr.io. Each case runs under the
# mode that owns its refusal, and one case holds each mode to its own half — the tree mode runs
# the stand-in for the network never, and the package mode passes a tree the tree mode refuses.
#
# Run from anywhere: .github/scripts/check-ci-images.test.sh
# CI runs it in ci.yaml's test job.
set -euo pipefail
# Every fixture is built inside `root=$(fixture …)`, and bash does not carry errexit into a
# command substitution on its own: without this, a tree that failed to build is used anyway and
# the case reports on whatever is there.
shopt -s inherit_errexit

script_dir=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
check_script="$script_dir/check-ci-images.sh"
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT

# shellcheck source=.github/scripts/test-lib.sh
source "$script_dir/test-lib.sh"

# colon is the colon of a path:line that the check under test prints. It is built at run
# time so that this file's text holds no path followed by a colon and a line number, which
# ci_citations.py refuses wherever it stands under .github.
colon=':'

# The digests the fixtures use. Made up: nothing pulls them, and what each case reads is the row
# they match.
NATS=sha256:0a1b2c3d4e5f60710a1b2c3d4e5f60710a1b2c3d4e5f60710a1b2c3d4e5f6071
BUN=sha256:1b2c3d4e5f6071821b2c3d4e5f6071821b2c3d4e5f6071821b2c3d4e5f607182
BUN_SLIM=sha256:2c3d4e5f607182932c3d4e5f607182932c3d4e5f607182932c3d4e5f60718293
GOLANG=sha256:3d4e5f60718293a43d4e5f60718293a43d4e5f60718293a43d4e5f60718293a4
GOLANG_NEXT=sha256:5f60718293a4b5c65f60718293a4b5c65f60718293a4b5c65f60718293a4b5c6
UNKNOWN=sha256:9f8e7d6c5b4a30219f8e7d6c5b4a30219f8e7d6c5b4a30219f8e7d6c5b4a3021
BROWSER=sha256:60718293a4b5c6d760718293a4b5c6d760718293a4b5c6d760718293a4b5c6d7
PGVECTOR_TEXTSEARCH=sha256:718293a4b5c6d7e8718293a4b5c6d7e8718293a4b5c6d7e8718293a4b5c6d7e8
PGVECTOR_DOCKERFILE=.github/pgvector-textsearch/pgvector-textsearch.Dockerfile
BUILT_WORKFLOW=.github/workflows/ci-image-build.yaml
PGVECTOR_LABEL=legion.pgvector-textsearch-image.source-sha256
BROWSER_LABEL=legion.browser-image.source-sha256
REGISTRY=ghcr.io/cybermonklabs/legion/ci

# The stand-in for the package's reads: the package holds every digest but the ones MISSING
# names, and the image at a digest LABELS pairs a sha256 with carries that sha256 in the label
# the check asks for, which is what rule 10 holds a built row's build recipe to. LABELS is
# `<digest>:<label>=<sha256>`, space separated, or `<digest>=<sha256>` for the browser image's
# label. `<digest>:<label>:<platform>=<sha256>` answers for just one platform. A digest and
# label it does not name is answered with the status alone, which is an
# answer for the manifest and not for a label, and which rule 10 refuses for a `built` row
# rather than passing it over — so every case below whose package holds a built row names that
# row's label.
head_script="$work/head.sh"
cat > "$head_script" <<'SH'
#!/usr/bin/env bash
status=200
case " ${MISSING:-} " in
  *" $1 "*) status=404 ;;
esac
label=
for pair in ${LABELS:-}; do
  case "$pair" in
    "$1:${2-}"=*) label=" ${pair#*=}" ;;
    "$1:${2-}:${3-}"=*) label=" ${pair#*=}" ;;
    "$1="*) if [ "${2-}" = legion.browser-image.source-sha256 ]; then label=" ${pair#*=}"; fi ;;
  esac
done
echo "$status$label"
SH
chmod +x "$head_script"

# The spy the mode case and the transport cases drive the check with. It writes each digest it
# was asked about to $SPY_LOG, which is how a case counts the reads the check made: the check
# reads ghcr.io through this seam alone, so a run that leaves the log empty made no network
# read. It answers 200, unless $SPY_ANSWERS holds a file named for the digest: then the digest's
# Nth try gets that file's Nth line, and every try after its last line gets the last line. A
# line is what the seam reads: an HTTP status code, or the name of a transport error.
spy_script="$work/spy.sh"
cat > "$spy_script" <<'SH'
#!/usr/bin/env bash
printf '%s\n' "$1" >> "${SPY_LOG:?}"
answers="${SPY_ANSWERS:-}/$1"
if [ -z "${SPY_ANSWERS:-}" ] || [ ! -f "$answers" ]; then
  echo 200
  exit 0
fi
try=$(grep -cxF -- "$1" "$SPY_LOG")
line=$(sed -n "${try}p" "$answers")
echo "${line:-$(sed -n '$p' "$answers")}"
SH
chmod +x "$spy_script"

# fixture <name>: a tree that passes — the rows, the pins, and every file of CI's reach, each
# naming a digest the rows hold. Echoes the fixture root. Each case names its own tree: two
# cases sharing a name would share a tree, so a repeated name is refused here rather than
# surfacing as the `ln -s` below failing.
fixture() {
  local root="$work/$1"
  if [ -e "$root" ]; then
    echo "  FAIL: the fixture name '$1' is already taken by an earlier case" >&2
    return 1
  fi
  mkdir -p "$root/.github/scripts" "$root/.github/workflows" "$root/.github/docker" \
    "$root/.github/actions/pull-test-images" \
    "$root/.github/pgvector-textsearch" \
    "$root/packages/envoy/docker" "$root/packages/envoy/infra/host/heldportwrapper" \
    "$root/packages/daemon/docker" "$root/packages/daemon/internal/testnats" \
    "$root/packages/daemon/internal/ompsessions" \
    "$root/packages/envoy/internal/testnats" "$root/packages/envoy/internal/testpg" \
    "$root/packages/envoy/internal/tests3" "$root/packages/envoy-client/test" \
    "$root/scripts/e2e/lib" "$root/packages/dispatch/e2e" \
    "$root/packages/pi-legion/scripts/skill-scenarios" "$root/packages/envoy/deploy/scripts" \
    "$root/tools/quality/internal/tools"
  ln -s "$check_script" "$root/.github/scripts/check-ci-images.sh"
  ln -s "$script_dir/workflow_paths.py" "$root/.github/scripts/workflow_paths.py"
  ln -s "$script_dir/ci_images.py" "$root/.github/scripts/ci_images.py"
  echo "1.3.14" > "$root/.bun-version"
  cat > "$root/.github/ci-images.yaml" <<YAML
registry: $REGISTRY

images:
  - upstream: docker.io/library/nats:2.10
    tag: nats-2.10-0a1b2c3d
    digest: $NATS
  - upstream: docker.io/oven/bun:1.3.14
    tag: bun-1.3.14-1b2c3d4e
    digest: $BUN
  - upstream: docker.io/oven/bun:1.3.14-slim
    tag: bun-1.3.14-slim-2c3d4e5f
    digest: $BUN_SLIM
  - upstream: docker.io/library/golang:1.25.0-alpine
    tag: golang-1.25.0-alpine-3d4e5f60
    digest: $GOLANG
YAML
  cat > "$root/.github/workflows/ci.yaml" <<YAML
name: CI
on: [push]
jobs:
  test:
    runs-on: ubuntu-24.04
    services:
      nats:
        image: $REGISTRY@$NATS
    steps:
      - uses: ./.github/actions/pull-test-images
      - run: docker pull $REGISTRY@$NATS
YAML
  # The stale-entry check rejects a fixture that leaves either smoke-job entry unused.
  cat > "$root/.github/workflows/ci-job-envoy-smoke.yaml" <<'YAML'
name: CI job envoy-smoke
on: [workflow_call]
jobs:
  envoy-smoke:
    runs-on: ubuntu-24.04
    steps:
      - run: docker run --rm "$ENVOY_SMOKE_IMAGE" ls
      - uses: ./.github/actions/pull-test-images
        with:
          images: |
            ${{ steps.base-images.outputs.images }}
YAML
  cat > "$root/.github/actions/pull-test-images/action.yml" <<'YAML'
name: Pull the images tests start
description: Pull the images the tests start.
runs:
  using: composite
  steps:
    - shell: bash
      run: |
        image=$(sed -n "s/^const Image = \"\(.*\)\"$/\1/p" "$file")
        docker pull "$image"
YAML
  # A Dockerfile a `built:` row names. Every fixture holds it, because CI's reach names it
  # and the check fails on a reach file that is gone; the row itself is the business of the
  # cases that call browser_row below.
  cat > "$root/.github/docker/browser.Dockerfile" <<YAML
FROM $REGISTRY@$NATS
RUN echo the browser host image
YAML
  # The workflow that builds that Dockerfile. Every fixture holds it too: its own text is half
  # of the build recipe rule 10 holds a `built:` row's published image to, so a tree without it
  # is a tree that rule cannot hash a row against.
  cat > "$root/$BUILT_WORKFLOW" <<'YAML'
name: Build CI Image
on: [workflow_dispatch]
jobs:
  build:
    runs-on: ubuntu-24.04
    steps:
      - run: echo the build no fixture runs
YAML
  cat > "$root/$PGVECTOR_DOCKERFILE" <<YAML
FROM $REGISTRY@$NATS
RUN echo the pgvector textsearch image
YAML
  cat > "$root/packages/envoy/docker/Dockerfile" <<YAML
FROM $REGISTRY@$GOLANG AS build
RUN go build ./...
FROM build
YAML
  cat > "$root/packages/envoy/infra/host/heldportwrapper/Dockerfile" <<'YAML'
ARG BASE
FROM ${BASE} AS base
YAML
  cat > "$root/packages/daemon/docker/worker.Dockerfile" <<YAML
ARG GO_VERSION=1.25.0
FROM $REGISTRY@$BUN_SLIM AS plugin
RUN bun install
YAML
  local go_file
  for go_file in packages/daemon/internal/testnats/nats.go \
    packages/daemon/internal/ompsessions/searchpath_test.go \
    packages/envoy/internal/testnats/nats.go packages/envoy/internal/testpg/testpg.go \
    packages/envoy/internal/tests3/seaweedfs.go \
    tools/quality/internal/tools/shellcheck.go tools/quality/internal/tools/sqruff.go; do
    cat > "$root/$go_file" <<YAML
package testimage

const Image = "$REGISTRY@$NATS"
YAML
  done
  cat > "$root/packages/envoy-client/test/nats-server.ts" <<YAML
const NATS_IMAGE = "$REGISTRY@$NATS";
export { NATS_IMAGE };
// The scanner also reads an image literal passed directly to a call.
docker("run", "--rm", "$REGISTRY@$NATS", "-js");
YAML
  cat > "$root/packages/dispatch/e2e/visual-run.sh" <<YAML
#!/bin/sh
docker run --rm --network host --cpus 2 --memory 4g $REGISTRY@$NATS \\
  node node_modules/@playwright/test/cli.js test --project=visual
YAML
  cat > "$root/.github/scripts/dispatch-browser-visual-suite.sh" <<YAML
#!/usr/bin/env bash
export DISPATCH_E2E_PG_IMAGE=$REGISTRY@$NATS
YAML
  cat > "$root/packages/pi-legion/scripts/skill-scenarios/rig.sh" <<YAML
#!/usr/bin/env bash
judge_image=$REGISTRY@$NATS
docker run --rm --init "\$judge_image" bash -c 'echo judged'
# The shape IMAGE_FROM covers in the real rig.sh: its NATS server's image, which
# scripts/e2e/lib/nats-image.sh sets.
docker run -d --name rig-nats "\$nats_image" -js >/dev/null
YAML
  cat > "$root/scripts/e2e/stage1-skeleton.sh" <<YAML
#!/usr/bin/env bash
docker run -d --name pg --cpus 2 --memory 2g \\
  -e POSTGRES_DB=legion $REGISTRY@$NATS >/dev/null
YAML
  cat > "$root/packages/envoy/deploy/scripts/compose-2.12.2_test.sh" <<YAML
# shellcheck shell=bash
compose_2_12_image=$REGISTRY@$NATS
container=\$(docker create "\$compose_2_12_image")
YAML
  # The real lib's kind_sandbox_on_kind runs the kind proofs' driver containers on kind_busybox,
  # which the same file assigns.
  cat > "$root/scripts/e2e/lib/kind-sandbox.sh" <<YAML
# shellcheck shell=bash
kind_busybox=$REGISTRY@$NATS
docker run --rm --network kind "\$kind_busybox" true
YAML
  # The shape IMAGE_FROM covers in the real issue-pod-start-kind.sh: its volume removal's image,
  # which scripts/e2e/lib/kind-sandbox.sh sets.
  cat > "$root/scripts/e2e/issue-pod-start-kind.sh" <<YAML
#!/usr/bin/env bash
docker run --rm --cpus 1 --memory 256m "\$kind_busybox" true
YAML
  # The shape of the real tar-pin.sh: each container's image is a variable the same file assigns
  # a literal reference to.
  cat > "$root/scripts/e2e/tar-pin.sh" <<YAML
#!/usr/bin/env bash
alpine_image=$REGISTRY@$NATS
docker run --rm --cpus 1 --memory 1g "\$alpine_image" true
YAML
  echo "$root"
}

# run_check <mode> <root>: runs the script under test against that tree, in that mode, setting
# `out` to its combined output and `status` to its exit code. Not a subshell, so both survive the
# call. MISSING, which the caller may set, names the digests the stand-in package does not hold,
# and LABELS the sha256 the image at a digest carries in its source label.
run_check() {
  local mode=$1 root=$2
  set +e
  out=$(CI_IMAGES_MANIFEST_HEAD="$head_script" MISSING="${MISSING:-}" LABELS="${LABELS:-}" \
    "$root/.github/scripts/check-ci-images.sh" "$mode" 2>&1)
  status=$?
  set -e
}

# run_flaky <root> <digest> <answer>...: runs the package mode against that tree with spy.sh as
# the stand-in, answering the digest's Nth try with the Nth answer and every try after them with
# the last. Sets `out` and `status` as run_check does, and `tries` to how many times the check
# asked the stand-in about the digest.
run_flaky() {
  local root=$1 digest=$2
  shift 2
  rm -rf "$work/answers"
  mkdir "$work/answers"
  printf '%s\n' "$@" > "$work/answers/$digest"
  : > "$work/spy.log"
  set +e
  out=$(CI_IMAGES_MANIFEST_HEAD="$spy_script" SPY_ANSWERS="$work/answers" \
    SPY_LOG="$work/spy.log" "$root/.github/scripts/check-ci-images.sh" package 2>&1)
  status=$?
  set -e
  tries=$(grep -cxF -- "$digest" "$work/spy.log" || true)
}

# golang_next_row <root>: appends the row a Go bump's first commit lands, the next release
# beside the one ARG GO_VERSION pins.
golang_next_row() {
  cat >> "$1/.github/ci-images.yaml" <<YAML
  - upstream: docker.io/library/golang:1.26.3-alpine
    tag: golang-1.26.3-alpine-5f607182
    digest: $GOLANG_NEXT
YAML
}

# browser_row <root>: appends the row for the image this repository builds rather than copies,
# the browser image .github/workflows/ci-image-build.yaml pushes. Its tag is the rule a built
# row's tag follows: the Dockerfile's name without the .Dockerfile suffix, then the first eight
# hex characters of the digest.
browser_row() {
  cat >> "$1/.github/ci-images.yaml" <<YAML
  - built: .github/docker/browser.Dockerfile
    tag: browser-60718293
    digest: $BROWSER
YAML
}

# browser_job <root> <digest>: appends a job that runs in a container at that digest, the shape
# every job that can launch WebKit or Firefox takes.
browser_job() {
  cat >> "$1/.github/workflows/ci.yaml" <<YAML
  browser:
    runs-on: ubuntu-24.04
    container:
      image: $REGISTRY@$2
    steps:
      - run: bun test
YAML
}

# recipe <root> [dockerfile]: the sha256 of that tree's build recipe — the
# Dockerfile's own path, every file of the directory it sits in and the build workflow — which is
# what the build stamps into the image it pushes and what rule 10 holds that label to. The rule
# is .github/scripts/ci_images.py's recipe_sha256, the one the check under test reads it with,
# because a second copy of the rule here would be a hash this test demands and no build ever
# writes; what the cases below prove is that the hash MOVES when any part of the recipe does,
# which is the whole of rule 10. The second argument is the row's Dockerfile,
# .github/docker/browser.Dockerfile where a case gives none: a case naming another file of
# that directory is what proves the hash tells two Dockerfiles of one context apart.
recipe() {
  (cd "$1" && PYTHONDONTWRITEBYTECODE=1 PYTHONPATH=.github/scripts \
    DOCKERFILE="${2:-.github/docker/browser.Dockerfile}" \
    WORKFLOW="$BUILT_WORKFLOW" python3 -c '
import os

from ci_images import recipe_sha256

print(recipe_sha256(os.environ["DOCKERFILE"], os.environ["WORKFLOW"]))
')
}

echo "case: a tree whose every image is a row of .github/ci-images.yaml"
root=$(fixture green)
run_check tree "$root"
check "the tree mode exits 0" "$(is "$status" 0)"
check "says how many rows it read" "$(contains "$out" 'holds 4 row(s);')"
check "counts the reach" "$(contains "$out" "reference(s) in .* file(s) of CI's reach")"
run_check package "$root"
check "the package mode exits 0" "$(is "$status" 0)"
check "says what the package holds" "$(contains "$out" 'holds 4 row(s), 4 of them in the package')"

echo "case: each mode runs its own half"
root=$(fixture mode-halves)
cat > "$root/packages/envoy/internal/testpg/testpg.go" <<'YAML'
package testpg

const Image = "docker.io/pgvector/pgvector:pg17"
YAML
spy_log="$work/spy.log"
: > "$spy_log"
set +e
out=$(CI_IMAGES_MANIFEST_HEAD="$spy_script" SPY_LOG="$spy_log" \
  "$root/.github/scripts/check-ci-images.sh" tree 2>&1)
status=$?
set -e
check "the tree mode refuses the reference" "$(is "$status" 1)"
check "naming the registry it found" "$(contains "$out" 'this string names docker.io/pgvector/pgvector')"
check "and reads the package for no row" "$(is "$(wc -l < "$spy_log")" 0)"

set +e
out=$(CI_IMAGES_MANIFEST_HEAD="$spy_script" SPY_LOG="$spy_log" \
  "$root/.github/scripts/check-ci-images.sh" package 2>&1)
status=$?
set -e
check "the package mode passes the same tree" "$(is "$status" 0)"
check "naming that reference nowhere" "$(is "$(contains "$out" 'docker.io/pgvector')" false)"
check "and reads the package once per row" "$(is "$(wc -l < "$spy_log")" 4)"

echo "case: rule 1 — a row this check cannot read"
root=$(fixture row-no-tag)
sed -i '/tag: nats-2.10-0a1b2c3d/d' "$root/.github/ci-images.yaml"
run_check tree "$root"
check "a row with no tag fails" "$(is "$status" 1)"
check "says why a tag is needed" "$(contains "$out" 'a package version nothing names')"
check "names the row" "$(contains "$out" 'the row for docker.io/library/nats:2.10 has no tag')"

root=$(fixture row-empty-tag)
sed -i 's/tag: nats-2.10-0a1b2c3d/tag: ""/' "$root/.github/ci-images.yaml"
run_check tree "$root"
check "an empty tag fails too" "$(is "$status" 1)"
check "names the row" "$(contains "$out" 'has no tag')"

root=$(fixture row-bad-digest)
sed -i "s|digest: $NATS|digest: sha256:notadigest|" "$root/.github/ci-images.yaml"
run_check tree "$root"
check "a digest that is not 64 hex characters fails" "$(is "$status" 1)"
check "says what to run" "$(contains "$out" 'crane digest docker.io/library/nats:2.10')"

echo "case: rule 2 — two rows naming one digest, or one tag"
root=$(fixture duplicate-digest)
cat >> "$root/.github/ci-images.yaml" <<YAML
  - upstream: docker.io/library/nats:2.11
    tag: nats-2.11-0a1b2c3d
    digest: $NATS
YAML
run_check tree "$root"
check "a second row on one digest fails" "$(is "$status" 1)"
check "says why one digest is one row" "$(contains "$out" 'one digest names one row')"

root=$(fixture duplicate-tag)
cat >> "$root/.github/ci-images.yaml" <<YAML
  - upstream: docker.io/library/nats:2.11
    tag: nats-2.10-0a1b2c3d
    digest: $UNKNOWN
YAML
run_check tree "$root"
check "a second row on one tag fails" "$(is "$status" 1)"
check "says the copy would move the tag" "$(contains "$out" 'would move the tag off the first')"

echo "case: rule 2 — a tag that is not the one its row's upstream and digest give it"
# The whole string is read. The eight characters at its end are what makes a shared tag
# impossible: without them the nats row's tag is the tag every digest that image ever has can
# take, and a later copy moves it off the digest this tree's consumers pin.
root=$(fixture tag-without-digest)
sed -i 's/tag: nats-2.10-0a1b2c3d/tag: nats-2.10/' "$root/.github/ci-images.yaml"
run_check tree "$root"
check "a tag without those characters fails" "$(is "$status" 1)"
check "names the tag it read" "$(contains "$out" 'tag nats-2.10 is not nats-2.10-0a1b2c3d')"
check "and the tag the row should carry" "$(contains "$out" 'Name this row nats-2.10-0a1b2c3d')"

root=$(fixture tag-suffix-alone)
sed -i 's/tag: nats-2.10-0a1b2c3d/tag: anything-0a1b2c3d/' "$root/.github/ci-images.yaml"
run_check tree "$root"
check "a tag that ends with them and names another image fails" "$(is "$status" 1)"
check "naming the whole tag the rule gives it" \
  "$(contains "$out" 'tag anything-0a1b2c3d is not nats-2.10-0a1b2c3d')"

root=$(fixture tag-without-digest-untagged-upstream)
cat >> "$root/.github/ci-images.yaml" <<YAML
  - upstream: docker.io/library/ubuntu@$UNKNOWN
    tag: ubuntu
    digest: $UNKNOWN
YAML
run_check tree "$root"
check "a row whose upstream names no tag fails the same way" "$(is "$status" 1)"
check "and is named the digest alone" "$(contains "$out" 'Name this row ubuntu-9f8e7d6c')"

echo "case: a row this repository builds, and the job that runs in it"
# A built row carries the Dockerfile it is built from where a copied row carries its upstream.
# Nothing copies it — .github/workflows/ci-image-build.yaml pushes it — but the package holds it
# like any other row, so the package mode reads it like any other row.
root=$(fixture built-row)
browser_row "$root"
browser_job "$root" "$BROWSER"
run_check tree "$root"
check "the tree mode exits 0" "$(is "$status" 0)"
check "counts the built row with the rest" "$(contains "$out" 'holds 5 row(s);')"
LABELS="$BROWSER=$(recipe "$root")" run_check package "$root"
check "the package mode exits 0" "$(is "$status" 0)"
check "and reports it held like the others" \
  "$(contains "$out" 'holds 5 row(s), 5 of them in the package')"

echo "case: rules 8 and 10 — the pgvector-textsearch recipe and its own label"
root=$(fixture pgvector-textsearch)
browser_row "$root"
outputs=$(cd "$root" && python3 .github/scripts/ci_images.py "$PGVECTOR_DOCKERFILE" "${PGVECTOR_DOCKERFILE%/*}")
check "the first push has no pgvector-textsearch row" "$(contains "$outputs" '^digest=$')"
check "the workflow selects the requested Dockerfile's image key" "$(contains "$outputs" '^image-key=pgvector-textsearch$')"
check "the workflow reads the selected Dockerfile's label" "$(contains "$outputs" "^label=$PGVECTOR_LABEL$")"
check "pgvector-textsearch builds on amd64 and arm64" "$(contains "$outputs" '^platforms=\["linux/amd64", "linux/arm64"\]$')"
browser_outputs=$(cd "$root" && python3 .github/scripts/ci_images.py .github/docker/browser.Dockerfile .github/docker)
check "the browser still builds on amd64 alone" "$(contains "$browser_outputs" '^platforms=\["linux/amd64"\]$')"
cat >> "$root/.github/ci-images.yaml" <<YAML
  - built: ./$PGVECTOR_DOCKERFILE
    tag: pgvector-textsearch-718293a4
    digest: $PGVECTOR_TEXTSEARCH
YAML
run_check tree "$root"
check "rule 8 accepts both Dockerfiles" "$(is "$status" 0)"
published=$(recipe "$root" "$PGVECTOR_DOCKERFILE")
outputs=$(cd "$root" && python3 .github/scripts/ci_images.py "$PGVECTOR_DOCKERFILE" "${PGVECTOR_DOCKERFILE%/*}")
check "the workflow reads the row regardless of a leading ./" "$(contains "$outputs" "^digest=$PGVECTOR_TEXTSEARCH$")"
check "the workflow computes its own recipe hash" "$(contains "$outputs" "^source=$published$")"
labels="$BROWSER:$BROWSER_LABEL=$(recipe "$root")"
LABELS="$labels $PGVECTOR_TEXTSEARCH:$PGVECTOR_LABEL=$published $PGVECTOR_TEXTSEARCH:$BROWSER_LABEL=wrong" \
  run_check package "$root"
check "rule 10 reads each Dockerfile's own recipe label" "$(is "$status" 0)"
check "both built rows were compared" "$(contains "$out" '2 built row(s) at the build recipe this tree holds')"
LABELS="$labels $PGVECTOR_TEXTSEARCH:$BROWSER_LABEL=$published" run_check package "$root"
check "the browser label alone cannot satisfy rule 10 for pgvector-textsearch" "$(is "$status" 1)"
check "the refusal names the missing label" "$(contains "$out" "no $PGVECTOR_LABEL label")"

printf '\n# changed shared publisher\n' >> "$root/$BUILT_WORKFLOW"
edited=$(recipe "$root" "$PGVECTOR_DOCKERFILE")
LABELS="$labels $PGVECTOR_TEXTSEARCH:$PGVECTOR_LABEL=$published" run_check package "$root"
check "a change to the shared workflow invalidates both rows" "$(is "$status" 1)"
check "the refusal hashes the shared workflow for pgvector-textsearch" \
  "$(contains "$out" "$BUILT_WORKFLOW hash to sha256 $edited")"
check "the refusal hashes the shared workflow for browser as well" \
  "$(contains "$out" "$BUILT_WORKFLOW hash to sha256 $(recipe "$root")")"

echo "case: rule 8 — a built row naming a Dockerfile the build workflow does not build"
# .github/workflows/ci-image-build.yaml builds the Dockerfiles ci_images.py's BUILT_IMAGES
# registers. A row built from another file is a row nothing pushes, so no image of the package
# was pushed from it and rule 10 below refuses it over the network — the case after this one is
# that refusal — while the tree alone says the same, so the tree mode is where it is said on
# every change.
root=$(fixture built-other-dockerfile)
cp "$root/.github/docker/browser.Dockerfile" "$root/.github/docker/other.Dockerfile"
cat >> "$root/.github/ci-images.yaml" <<YAML
  - built: .github/docker/other.Dockerfile
    tag: other-60718293
    digest: $BROWSER
YAML
browser_job "$root" "$BROWSER"
run_check tree "$root"
check "fails" "$(is "$status" 1)"
check "names the file the row gives and the files that workflow builds" \
  "$(contains "$out" 'this row is built from .github/docker/other.Dockerfile, and .github/workflows/ci-image-build.yaml builds only the Dockerfiles')"
check "and says nothing builds the row" "$(contains "$out" 'so nothing builds this row')"

echo "case: rule 10 — two Dockerfiles of one directory are two recipes"
# What rule 8 says rule 10 does, done. The two files share a context directory, so the files
# hashed are the same files and the workflow is the same workflow: the Dockerfile's own path is
# what tells the two recipes apart, folded into the hash by .github/scripts/ci_images.py's
# recipe_sha256. Without it this row would carry the very sha256 the published browser image's
# label holds. The package mode refuses the row before it hashes, because BUILT_IMAGES
# registers no label for that file; the hash check is what keeps a later registration of it
# from passing on the browser image's sha256.
root=$(fixture built-two-dockerfiles)
cp "$root/.github/docker/browser.Dockerfile" "$root/.github/docker/other.Dockerfile"
cat >> "$root/.github/ci-images.yaml" <<YAML
  - built: .github/docker/other.Dockerfile
    tag: other-60718293
    digest: $BROWSER
YAML
browser_job "$root" "$BROWSER"
published=$(recipe "$root")
other=$(recipe "$root" .github/docker/other.Dockerfile)
check "the two Dockerfiles of one directory hash to two recipes" \
  "$(is "$(is "$published" "$other")" false)"
LABELS="$BROWSER=$published" run_check package "$root"
check "fails" "$(is "$status" 1)"
check "the package mode refuses the row whose Dockerfile has no registered label" \
  "$(contains "$out" "is built from .github/docker/other.Dockerfile, for which .github/scripts/ci_images.py's BUILT_IMAGES registers no label")"

echo "case: rule 10 — a built row whose image was built from the recipe this tree holds"
# The build writes the recipe's own sha256 into the image it pushes — every file of the build
# context directory and the workflow that builds it — as the label this mode reads back out of
# the image the row's digest names. Here the two agree, which is what a merged bump leaves
# behind: the build pushed the edited recipe's image, and a later push moved the row onto that
# digest.
root=$(fixture built-label-matches)
browser_row "$root"
browser_job "$root" "$BROWSER"
published=$(recipe "$root")
LABELS="$BROWSER=$published" run_check package "$root"
check "the package mode exits 0" "$(is "$status" 0)"
check "and counts the built row it compared" "$(contains "$out" '1 built row(s) at the build recipe this tree holds')"

echo "case: rule 10 — a built index must carry the recipe on both platforms"
root=$(fixture built-index)
cat >> "$root/.github/ci-images.yaml" <<YAML
  - built: $PGVECTOR_DOCKERFILE
    tag: pgvector-textsearch-718293a4
    digest: $PGVECTOR_TEXTSEARCH
YAML
published=$(recipe "$root" "$PGVECTOR_DOCKERFILE")
amd64="$PGVECTOR_TEXTSEARCH:$PGVECTOR_LABEL:linux/amd64"
arm64="$PGVECTOR_TEXTSEARCH:$PGVECTOR_LABEL:linux/arm64"
LABELS="$amd64=$published $arm64=$published" run_check package "$root"
check "passes when both platforms carry the recipe" "$(is "$status" 0)"
LABELS="$amd64=$published" run_check package "$root"
check "refuses a missing arm64 child" "$(is "$status" 1)"
check "names the missing arm64 read" "$(contains "$out" "no $PGVECTOR_LABEL label after it for linux/arm64")"
LABELS="$amd64=$published $arm64=${UNKNOWN#sha256:}" run_check package "$root"
check "refuses an old arm64 child even when amd64 matches" "$(is "$status" 1)"
check "names the stale arm64 label" "$(contains "$out" "carries sha256 ${UNKNOWN#sha256:} in its $PGVECTOR_LABEL label for linux/arm64")"

echo "case: rule 10 — a built row whose image was built from another Dockerfile"
# The hole this rule closes: a one-line edit to the Dockerfile that no build pushed. The row
# still names a digest the package holds, so rule 9 passes and the tag rule passes, and every
# job pinning the row would keep running the image built before the edit.
root=$(fixture built-label-stale)
browser_row "$root"
browser_job "$root" "$BROWSER"
# The label the build wrote when it pushed: the recipe's hash before the edit below.
published=$(recipe "$root")
echo 'RUN echo a layer the published image does not carry' \
  >> "$root/.github/docker/browser.Dockerfile"
edited=$(recipe "$root")
check "the edit moved the recipe's hash" "$(is "$(is "$published" "$edited")" false)"
LABELS="$BROWSER=$published" run_check package "$root"
check "fails" "$(is "$status" 1)"
check "names the recipe and the sha256 this tree holds" \
  "$(contains "$out" "is not the image this tree's build recipe makes: the name .github/docker/browser.Dockerfile, every file of .github/docker and $BUILT_WORKFLOW hash to sha256 $edited")"
check "and the sha256 the published image carries" \
  "$(contains "$out" "the image at that digest carries sha256 $published in its legion.browser-image.source-sha256 label")"
check "and the remedy" \
  "$(contains "$out" "move this row's digest onto what it pushed")"
# The tree mode reads the same edited Dockerfile and passes: the label is on the published
# image, so no read of this tree can tell the two apart, which is why rule 10 is the package
# mode's.
run_check tree "$root"
check "and the tree mode passes the same tree" "$(is "$status" 0)"

echo "case: rule 10 — a built row whose image was built by another build workflow"
# The half a hash of the Dockerfile alone left uncovered, and the reason this rule hashes the
# recipe: the workflow's own `labels:`, `outputs:`, `platforms:`, `provenance:`, build-args and
# action pin decide the bytes that get pushed, so a change to the build step with the
# Dockerfile untouched is a change the published image does not carry. `.github/workflows/ci.yaml#browser_image` filter selects the build for it, and before this the build read the one
# file's hash, found it unchanged and pushed nothing.
root=$(fixture built-label-workflow-moved)
browser_row "$root"
browser_job "$root" "$BROWSER"
published=$(recipe "$root")
echo '      - run: echo a build input the published image was not built with' \
  >> "$root/$BUILT_WORKFLOW"
edited=$(recipe "$root")
check "the workflow edit moved the recipe's hash" "$(is "$(is "$published" "$edited")" false)"
LABELS="$BROWSER=$published" run_check package "$root"
check "fails" "$(is "$status" 1)"
check "names the recipe and the sha256 this tree holds" \
  "$(contains "$out" "is not the image this tree's build recipe makes: the name .github/docker/browser.Dockerfile, every file of .github/docker and $BUILT_WORKFLOW hash to sha256 $edited")"
check "and says a file of the recipe changed with no build behind it" \
  "$(contains "$out" "the two differ when a file of the recipe changed and no build pushed the change")"

echo "case: rule 10 — a built row whose context directory grew a file"
# The other half: the build context is the directory, not the Dockerfile, so a file added
# beside it is a file the next `COPY` can take into the image. Nothing in this tree reads it
# yet, and the hash moves all the same, because what the build receives has changed.
root=$(fixture built-label-context-grew)
browser_row "$root"
browser_job "$root" "$BROWSER"
published=$(recipe "$root")
echo 'the entrypoint a later COPY takes' > "$root/.github/docker/entrypoint.sh"
check "the new context file moved the recipe's hash" \
  "$(is "$(is "$published" "$(recipe "$root")")" false)"
LABELS="$BROWSER=$published" run_check package "$root"
check "fails" "$(is "$status" 1)"
check "naming the recipe this tree holds" \
  "$(contains "$out" "is not the image this tree's build recipe makes: the name .github/docker/browser.Dockerfile, every file of .github/docker and $BUILT_WORKFLOW hash to sha256 $(recipe "$root")")"

echo "case: rule 10 — a tree holding no build workflow"
# Half the recipe is that workflow's own text, so a tree without it is a tree this rule cannot
# hash a row against. It says so, rather than leaving a traceback where a refusal belongs.
root=$(fixture built-workflow-missing)
browser_row "$root"
browser_job "$root" "$BROWSER"
published=$(recipe "$root")
rm "$root/$BUILT_WORKFLOW"
LABELS="$BROWSER=$published" run_check package "$root"
check "fails" "$(is "$status" 1)"
check "names the workflow that is gone" \
  "$(contains "$out" "this tree holds no $BUILT_WORKFLOW, and that workflow's own text is part of the build recipe")"
check "without a traceback" "$(is "$(contains "$out" 'Traceback')" false)"

echo "case: rule 10 — a stand-in that answers for the manifest and not for the label"
# CI_IMAGES_MANIFEST_HEAD stands in for the whole of the package read, so a stand-in that
# prints a status and no label has answered half of it. Rule 10 refuses the row rather than
# passing it over: a rule a seam can turn off, with nothing but a count to say it went quiet,
# is a rule nothing holds. LABELS names no digest here, which is that stand-in.
root=$(fixture built-label-unanswered)
browser_row "$root"
browser_job "$root" "$BROWSER"
run_check package "$root"
check "fails" "$(is "$status" 1)"
check "names the stand-in and what it left out" \
  "$(contains "$out" "the CI_IMAGES_MANIFEST_HEAD stand-in .* printed a status and no legion.browser-image.source-sha256 label after it")"
check "and says how to answer for the label" \
  "$(contains "$out" "Have it print that label after the status, or unset CI_IMAGES_MANIFEST_HEAD")"
check "and holds the row to the recipe this tree holds" \
  "$(contains "$out" "is not the image this tree's build recipe makes: the name .github/docker/browser.Dockerfile, every file of .github/docker and $BUILT_WORKFLOW hash to sha256 $(recipe "$root")")"

echo "case: a row carrying both upstream: and built:"
root=$(fixture row-both-kinds)
cat >> "$root/.github/ci-images.yaml" <<YAML
  - upstream: docker.io/library/ubuntu@$UNKNOWN
    built: .github/docker/browser.Dockerfile
    tag: browser-60718293
    digest: $BROWSER
YAML
run_check tree "$root"
check "fails" "$(is "$status" 1)"
check "says a row is one kind or the other" \
  "$(contains "$out" 'this row carries both .upstream:. and .built:., and a row is one or the other')"
check "and why both cannot stand" \
  "$(contains "$out" 'two different things about where its bytes came from')"

echo "case: a row carrying neither upstream: nor built:"
root=$(fixture row-neither-kind)
cat >> "$root/.github/ci-images.yaml" <<YAML
  - tag: browser-60718293
    digest: $BROWSER
YAML
run_check tree "$root"
check "fails" "$(is "$status" 1)"
check "names both keys" "$(contains "$out" 'this row carries neither .upstream:. nor .built:.')"
check "and says what each of them is" \
  "$(contains "$out" 'the Dockerfile this repository builds the image from')"

echo "case: a built row whose tag is not its Dockerfile's name and the digest"
root=$(fixture built-tag-wrong)
browser_row "$root"
sed -i 's/tag: browser-60718293/tag: browser-image/' "$root/.github/ci-images.yaml"
run_check tree "$root"
check "fails" "$(is "$status" 1)"
check "names the tag the rule gives it" \
  "$(contains "$out" "tag browser-image is not browser-60718293, the tag this row's Dockerfile and digest give it")"
check "and what to name the row" "$(contains "$out" 'Name this row browser-60718293')"

echo "case: a built row whose Dockerfile this tree does not hold"
root=$(fixture built-file-missing)
browser_row "$root"
sed -i 's|built: .github/docker/browser.Dockerfile|built: .github/docker/gone.Dockerfile|' \
  "$root/.github/ci-images.yaml"
run_check tree "$root"
check "fails" "$(is "$status" 1)"
check "names the path it looked for" \
  "$(contains "$out" 'this row is built from .github/docker/gone.Dockerfile')"
check "and says nothing builds the row" "$(contains "$out" 'so nothing builds the row')"

echo "case: rule 3 — a version pinned elsewhere that no row carries"
root=$(fixture bun-drift)
sed -i 's|upstream: docker.io/oven/bun:1.3.14|upstream: docker.io/oven/bun:1.4.2|' \
  "$root/.github/ci-images.yaml"
run_check tree "$root"
check "a tree whose every bun row moved off the pin fails" "$(is "$status" 1)"
check "names the pin" "$(contains "$out" '.bun-version locks 1.3.14')"
check "and the row it wants" "$(contains "$out" 'no row copies oven/bun:1.3.14')"
check "and the order of a bump" "$(contains "$out" 'Raising Bun is two commits')"

root=$(fixture golang-drift)
sed -i 's|ARG GO_VERSION=1.25.0|ARG GO_VERSION=1.26.3|' \
  "$root/packages/daemon/docker/worker.Dockerfile"
run_check tree "$root"
check "a tree whose golang row is not the pinned release fails" "$(is "$status" 1)"
check "names the pin" "$(contains "$out" 'pins ARG GO_VERSION=1.26.3')"
check "and what to write" "$(contains "$out" 'golang:1.26.3-alpine')"

# The first commit of a bump: the next version's row lands, and is copied, while the pin and
# every FROM still name the version before it. An extra row is admitted for that reason.
root=$(fixture next-version-rows)
cat >> "$root/.github/ci-images.yaml" <<YAML
  - upstream: docker.io/oven/bun:1.4.2-slim
    tag: bun-1.4.2-slim-4e5f6071
    digest: sha256:4e5f60718293a4b54e5f60718293a4b54e5f60718293a4b54e5f60718293a4b5
YAML
golang_next_row "$root"
run_check tree "$root"
check "a row for the next Bun and Go, beside the pinned rows, passes" "$(is "$status" 0)"

echo "case: rule 4 — a reference on another registry"
root=$(fixture other-registry)
cat > "$root/packages/envoy/internal/testpg/testpg.go" <<YAML
package testpg

const Image = "docker.io/pgvector/pgvector@$NATS"
YAML
run_check tree "$root"
check "a docker.io reference fails" "$(is "$status" 1)"
check "names the registry it found" "$(contains "$out" 'this string names docker.io/pgvector/pgvector')"
check "and the one package" "$(contains "$out" "a copy in $REGISTRY")"

echo "case: rule 5 — a reference that is not pinned by digest"
root=$(fixture tag-not-digest)
sed -i "s|image: $REGISTRY@$NATS|image: $REGISTRY:nats-2.10-0a1b2c3d|" "$root/.github/workflows/ci.yaml"
run_check tree "$root"
check "a tagged reference fails" "$(is "$status" 1)"
check "says a tag can move" "$(contains "$out" 'a name the registry can move')"
check "names the service and its line" "$(contains "$out" "ci.yaml${colon}8: the nats service")"

root=$(fixture action-images-tag-not-digest)
cat >> "$root/.github/workflows/ci.yaml" <<YAML
      - uses: ./.github/actions/pull-test-images
        with:
          images: |
            $REGISTRY@$NATS
            $REGISTRY:nats-2.10-0a1b2c3d
YAML
run_check tree "$root"
check "a tagged literal in the action's images input fails" "$(is "$status" 1)"
check "names the action input and the unpinned line" \
  "$(contains "$out" "ci.yaml${colon}16: this pull-test-images action's images input")"
check "says a tag can move" "$(contains "$out" 'a name the registry can move')"

root=$(fixture action-images-unreadable)
cat >> "$root/.github/workflows/ci.yaml" <<'YAML'
      - uses: ./.github/actions/pull-test-images
        with:
          images: ${{ vars.TEST_IMAGE }}
YAML
run_check tree "$root"
check "an unreadable image supplied through an expression fails" "$(is "$status" 1)"
check "names the action input and asks for a digest" \
  "$(contains "$out" "ci.yaml${colon}14: this pull-test-images action's images input .*Write $REGISTRY@<digest>")"

echo "case: rule 6 — a reference whose digest no row holds"
root=$(fixture digest-unknown)
sed -i "s|$NATS|$UNKNOWN|" "$root/packages/envoy-client/test/nats-server.ts"
run_check tree "$root"
check "a digest outside the file fails" "$(is "$status" 1)"
check "names the file to add it to" "$(contains "$out" 'names a digest no row of .github/ci-images.yaml holds')"
check "and the line to edit" "$(contains "$out" "nats-server.ts${colon}1:")"

# A job's container is read from the parsed YAML, like a service's image, and rule 6 reads its
# digest against the rows whatever kind of row holds it.
root=$(fixture container-digest-unknown)
browser_job "$root" "$UNKNOWN"
run_check tree "$root"
check "a container on a digest outside the file fails" "$(is "$status" 1)"
check "names the container it read" \
  "$(contains "$out" "this job's container image names a digest no row of .github/ci-images.yaml holds")"

echo "case: rule 7 — a reference on a golang row at another version than ARG GO_VERSION"
# A bump's first commit lands the next Go's row beside the pinned one, and rule 3 admits it. A
# FROM moved onto that row before the ARG would build its stage with a Go the worker's toolchain
# stage never downloads, so every reference is read against the ARG.
root=$(fixture golang-from-off-the-arg)
golang_next_row "$root"
sed -i "s|$GOLANG|$GOLANG_NEXT|" "$root/packages/envoy/docker/Dockerfile"
run_check tree "$root"
check "a FROM on the other golang row fails" "$(is "$status" 1)"
check "names the row and the Go it copies" \
  "$(contains "$out" 'the row for docker.io/library/golang:1.26.3-alpine on line .*, which copies Go 1.26.3-alpine')"
check "and the ARG it disagrees with" "$(contains "$out" 'pins ARG GO_VERSION=1.25.0')"
check "and the line of the FROM" "$(contains "$out" "packages/envoy/docker/Dockerfile${colon}1:")"

root=$(fixture golang-from-moved-with-the-arg)
golang_next_row "$root"
sed -i "s|$GOLANG|$GOLANG_NEXT|" "$root/packages/envoy/docker/Dockerfile"
sed -i 's|ARG GO_VERSION=1.25.0|ARG GO_VERSION=1.26.3|' \
  "$root/packages/daemon/docker/worker.Dockerfile"
run_check tree "$root"
check "the ARG and the FROM moved together passes" "$(is "$status" 0)"

# The same rows, with Docker Hub's implicit `library/` left out of the golang upstreams:
# docker.io/golang:1.25.0-alpine and docker.io/library/golang:1.25.0-alpine are one image. Rule
# 3 and rule 7 read a repository of one path element under `library/`, so both rules read the
# two spellings alike. Reading the row's text instead would lose the pinned row to rule 3 and
# hide the FROM below from rule 7.
root=$(fixture golang-short-spelling)
sed -i 's|upstream: docker.io/library/golang:|upstream: docker.io/golang:|' \
  "$root/.github/ci-images.yaml"
cat >> "$root/.github/ci-images.yaml" <<YAML
  - upstream: docker.io/golang:1.26.3-alpine
    tag: golang-1.26.3-alpine-5f607182
    digest: $GOLANG_NEXT
YAML
sed -i "s|$GOLANG|$GOLANG_NEXT|" "$root/packages/envoy/docker/Dockerfile"
run_check tree "$root"
check "a FROM on the short-spelled other golang row fails" "$(is "$status" 1)"
check "names that row and the Go it copies" \
  "$(contains "$out" 'the row for docker.io/golang:1.26.3-alpine on line .*, which copies Go 1.26.3-alpine')"
check "and rule 3 reads the pinned row under its short spelling" \
  "$(is "$(contains "$out" 'no row copies library/golang')" false)"

echo "case: rule 9 — a row the package does not hold"
root=$(fixture not-published)
MISSING=$GOLANG run_check package "$root"
check "a row ghcr.io answers 404 for fails" "$(is "$status" 1)"
check "names the row and the status" "$(contains "$out" 'is not in the package: a manifest HEAD answered 404')"
check "and says what copies it" "$(contains "$out" "ci.yaml's ci-images job copies a row")"

root=$(fixture published)
MISSING=$UNKNOWN run_check package "$root"
check "a 404 on a digest no row holds changes nothing" "$(is "$status" 0)"

echo "case: a matrix flag can select one literal service image or no service"
for variant in pinned unpinned opaque; do
  root=$(fixture "conditional-service-$variant")
  case "$variant" in
    pinned) expr="\${{ matrix.model.postgres && '$REGISTRY@$NATS' || '' }}" ;;
    unpinned) expr="\${{ matrix.model.postgres && '$REGISTRY@$UNKNOWN' || '' }}" ;;
    opaque) expr="\${{ matrix.model.postgres && matrix.model.image || '' }}" ;;
  esac
  sed -i "s~image: $REGISTRY@$NATS~image: ${expr//&/\\&}~" "$root/.github/workflows/ci.yaml"
  run_check tree "$root"
  case "$variant" in
    pinned) check "the pinned literal passes" "$(is "$status" 0)" ;;
    unpinned)
      check "an unlisted digest fails" "$(is "$status" 1)"
      check "the service literal is checked against the image rows" \
        "$(contains "$out" "the nats service's image names a digest no row of .github/ci-images.yaml holds")"
      ;;
    opaque)
      check "any other expression fails" "$(is "$status" 1)"
      check "it names the unreadable service image" "$(contains "$out" "the nats service's image is .*which this check cannot read")"
      ;;
  esac
done

echo "case: rule 9 — a read that ends in a transport error is tried again"
# A timeout, a refused or reset connection, an HTTP 429 or a 5xx says ghcr.io did not answer
# that try, not what the package holds. The check tries such a read again, up to three tries,
# and a row whose every try ended that way is refused as a row it could not read, never as one
# the package lacks. A 404 is the package's answer, and is refused at the first try.
root=$(fixture transport)
run_flaky "$root" "$GOLANG" 'TimeoutError: The read operation timed out' 200
check "a timeout and then 200 passes" "$(is "$status" 0)"
check "at the second try" "$(is "$tries" 2)"
check "with the row in the package" "$(contains "$out" 'holds 4 row(s), 4 of them in the package')"

run_flaky "$root" "$GOLANG" 503 200
check "an HTTP 503 and then 200 passes" "$(is "$status" 0)"
check "at the second try" "$(is "$tries" 2)"

run_flaky "$root" "$GOLANG" 'TimeoutError: The read operation timed out'
check "a timeout at every try is refused" "$(is "$status" 1)"
check "after three tries and no more" "$(is "$tries" 3)"
check "naming the transport error and the tries" \
  "$(contains "$out" "(golang-1.25.0-alpine-3d4e5f60) could not be read: a manifest HEAD ended in a transport error at each of its 3 tries (TimeoutError: The read operation timed out)")"
check "and never as a row the package lacks" "$(is "$(contains "$out" 'is not in the package')" false)"

run_flaky "$root" "$GOLANG" 404
check "a 404 is refused" "$(is "$status" 1)"
check "at the first try" "$(is "$tries" 1)"
check "as a row the package lacks" "$(contains "$out" 'is not in the package: a manifest HEAD answered 404')"

echo "case: rule 9 — every try of a read behind an HTTPS proxy goes through a TLS tunnel"
# urllib's proxy handler rewrites the request object it is handed, so a try that reused the
# object of an earlier try would reach the proxy as a plain request, its bearer token in
# cleartext, and anyone on that path could answer 200 for the package. This case leaves
# CI_IMAGES_MANIFEST_HEAD unset and sets https_proxy to proxy.py, which answers a CONNECT to
# ghcr.io:443 with TLS under a certificate this case's own CA signs, the one CA SSL_CERT_FILE
# lets the check trust. Inside the tunnel it gives out a token, answers 200 for every manifest
# but the golang row's, and closes that one unanswered, so that HEAD is tried three times.
root=$(fixture proxy)
tls="$work/tls"
mkdir "$tls"
cat > "$tls/openssl.cnf" <<'CNF'
[req]
distinguished_name = name
prompt = no
[name]
CN = check-ci-images.test.sh
[ca]
basicConstraints = critical, CA:TRUE
keyUsage = critical, keyCertSign
subjectKeyIdentifier = hash
[ghcr]
basicConstraints = critical, CA:FALSE
keyUsage = critical, digitalSignature
extendedKeyUsage = serverAuth
subjectAltName = DNS:ghcr.io
subjectKeyIdentifier = hash
authorityKeyIdentifier = keyid
CNF
# openssl writes a line of dashes to stderr on success, so its stderr reaches the log only when
# it fails.
openssl req -x509 -config "$tls/openssl.cnf" -extensions ca -newkey ec \
  -pkeyopt ec_paramgen_curve:prime256v1 -noenc -days 1 -subj '/CN=check-ci-images.test.sh CA' \
  -keyout "$tls/ca.key" -out "$tls/ca.pem" 2> "$tls/openssl.err" \
  || { cat "$tls/openssl.err" >&2; exit 1; }
openssl req -x509 -config "$tls/openssl.cnf" -extensions ghcr -newkey ec \
  -pkeyopt ec_paramgen_curve:prime256v1 -noenc -days 1 -subj /CN=ghcr.io \
  -CA "$tls/ca.pem" -CAkey "$tls/ca.key" -keyout "$tls/ghcr.key" -out "$tls/ghcr.pem" \
  2> "$tls/openssl.err" || { cat "$tls/openssl.err" >&2; exit 1; }
# proxy.py <check> <ca> <cert> <key> <log> <dropped digest>: runs the check's package mode
# with that proxy on an ephemeral port of 127.0.0.1, prints what the check printed and exits
# with its status. The proxy lives in this process, so it ends with the run. It appends to the
# log each line it reads in the clear, and each request line it reads inside a TLS tunnel after
# `tls `.
cat > "$work/proxy.py" <<'PY'
import os
import socket
import ssl
import subprocess
import sys
import threading

check, ca, cert, key, log_path, dropped = sys.argv[1:]
context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
context.load_cert_chain(cert, key)
server = socket.create_server(("127.0.0.1", 0))
written = threading.Lock()


def log(line):
    with written, open(log_path, "a") as out:
        out.write(line + "\n")


def request_line(stream):
    line = stream.readline().decode("latin-1").rstrip("\r\n")
    while stream.readline() not in (b"\r\n", b"\n", b""):
        pass
    return line


def serve(conn):
    conn.settimeout(10)
    with conn:
        first = request_line(conn.makefile("rb"))
        log(first)
        if not first.startswith("CONNECT "):
            return
        conn.sendall(b"HTTP/1.1 200 Connection established\r\n\r\n")
        if first.split()[1] != "ghcr.io:443":
            # A tunnel to anything but ghcr.io's TLS port carries its request in the clear.
            log(request_line(conn.makefile("rb")))
            return
        with context.wrap_socket(conn, server_side=True) as tls:
            inner = request_line(tls.makefile("rb"))
            log(f"tls {inner}")
            if inner.startswith("GET /token"):
                body = b'{"token":"fixture-token"}'
                head = f"HTTP/1.1 200 OK\r\nContent-Length: {len(body)}\r\nConnection: close\r\n\r\n"
                tls.sendall(head.encode() + body)
            elif dropped not in inner:
                tls.sendall(b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\nConnection: close\r\n\r\n")
            # A close_notify, so the check reads the end of the answer rather than a cut TLS stream.
            try:
                tls.unwrap()
            except OSError:
                pass


def accept():
    while True:
        conn, _ = server.accept()
        threading.Thread(target=serve, args=(conn,), daemon=True).start()


threading.Thread(target=accept, daemon=True).start()
proxy = f"http://127.0.0.1:{server.getsockname()[1]}"
env = {
    name: value
    for name, value in os.environ.items()
    if not name.lower().endswith("_proxy")
    and name not in ("CI_IMAGES_MANIFEST_HEAD", "SSL_CERT_DIR")
}
env.update(https_proxy=proxy, HTTPS_PROXY=proxy, SSL_CERT_FILE=ca)
done = subprocess.run([check, "package"], env=env, capture_output=True, text=True, check=False)
sys.stdout.write(done.stdout + done.stderr)
sys.exit(done.returncode)
PY
proxy_log="$work/proxy.log"
set +e
out=$(python3 "$work/proxy.py" "$root/.github/scripts/check-ci-images.sh" "$tls/ca.pem" \
  "$tls/ghcr.pem" "$tls/ghcr.key" "$proxy_log" "$GOLANG" 2>&1)
status=$?
set -e
proxied=$(cat "$proxy_log")
check "a HEAD whose every try ghcr.io leaves unanswered is refused" "$(is "$status" 1)"
check "naming the transport error and the tries" \
  "$(contains "$out" "(golang-1.25.0-alpine-3d4e5f60) could not be read: a manifest HEAD ended in a transport error at each of its 3 tries (RemoteDisconnected: Remote end closed connection without response)")"
check "the token was read inside a TLS tunnel" "$(contains "$proxied" '^tls GET /token?')"
check "each of the three tries of that HEAD was read inside a TLS tunnel" \
  "$(is "$(grep -c "^tls HEAD .*$GOLANG" "$proxy_log" || true)" 3)"
# The property and not the whole line: the HTTP version a CONNECT names is the client's own.
check "every line the proxy read in the clear is a CONNECT to ghcr.io:443" \
  "$(is "$(grep -vc -e '^tls ' -e '^CONNECT ghcr\.io:443 ' "$proxy_log" || true)" 0)"
check "no plain HEAD or GET reached the proxy" \
  "$(is "$(contains "$proxied" '^\(HEAD\|GET\) ')" false)"
check "and no line names port 80" "$(is "$(contains "$proxied" ':80\([ /]\|$\)')" false)"

echo "case: a docker command whose image this check cannot read"
root=$(fixture opaque-docker)
cat > "$root/scripts/e2e/stage1-skeleton.sh" <<'YAML'
#!/usr/bin/env bash
docker run -d --name pg "$PG_IMAGE" >/dev/null
YAML
run_check tree "$root"
check "a variable from nowhere fails" "$(is "$status" 1)"
check "says what to do with it" "$(contains "$out" 'add the variable that holds it to IMAGE_FROM')"

echo "case: an IMAGE_FROM entry no docker command uses"
root=$(fixture image-from-stale)
rm -r "$root/.github/actions/pull-test-images"
run_check tree "$root"
check "fails" "$(is "$status" 1)"
check "names the variable" "$(contains "$out" 'IMAGE_FROM names image here')"
check "says what to delete" "$(contains "$out" 'Delete the entry')"

echo "case: an IMAGE_FROM expression is only part of the pull input"
root=$(fixture image-from-step-input-stale)
printf '            %s\n' "$REGISTRY@$NATS" >> "$root/.github/workflows/ci-job-envoy-smoke.yaml"
run_check tree "$root"
check "fails" "$(is "$status" 1)"
check "rejects the expression line as an unreadable image" \
  "$(contains "$out" "this pull-test-images action's images input is .*steps\.base-images\.outputs\.images.*cannot read")"
check "names the unused step input, its source, and what to delete" \
  "$(contains "$out" "ci-job-envoy-smoke\.yaml${colon}1: IMAGE_FROM names steps\.base-images\.outputs\.images here,.*step input uses it .*packages/envoy/docker/Dockerfile.*Delete the entry\.")"

echo "case: a FROM that is neither a stage nor an ARG"
root=$(fixture from-undeclared)
cat > "$root/packages/envoy/docker/Dockerfile" <<'YAML'
FROM ${NOT_AN_ARG} AS build
YAML
run_check tree "$root"
check "fails" "$(is "$status" 1)"
check "names the ARG it wanted" "$(contains "$out" 'does not declare as an ARG')"

echo "case: a FROM on an ARG whose default is a third-party image"
# A Dockerfile may name its base image through an ARG. Docker builds FROM that ARG's default
# value when no --build-arg overrides it, so the default is the image the build fetches and is a
# reference like any other. This is the shape the FROM lines had before this change
# (`ARG BUN_VERSION=1.4.4` with `FROM oven/bun:${BUN_VERSION}`), so it is the shape a return to a
# third-party registry takes.
root=$(fixture from-arg-default)
cat > "$root/packages/envoy/docker/Dockerfile" <<'YAML'
ARG BASE_IMAGE=docker.io/library/debian:trixie-slim
FROM ${BASE_IMAGE} AS build
YAML
run_check tree "$root"
check "a third-party default fails" "$(is "$status" 1)"
check "names the image the build fetches" "$(contains "$out" 'docker.io/library/debian:trixie-slim')"

echo "case: a file of the \`no CI job runs it\` ground, moved into CI's reach"
# A file with no CI job may name mirror.gcr.io. The same line in stage1-skeleton.sh,
# which the test job runs, is refused.
root=$(fixture mirror-in-reach-script)
cat > "$root/scripts/e2e/stage1-skeleton.sh" <<'YAML'
#!/usr/bin/env bash
docker run -d --name pg mirror.gcr.io/library/postgres:16 >/dev/null
YAML
run_check tree "$root"
check "fails" "$(is "$status" 1)"
check "says a CI job runs it" "$(contains "$out" 'a CI job runs this file and it names mirror.gcr.io')"
check "and names the line" "$(contains "$out" "stage1-skeleton.sh${colon}2:")"

echo "case: a file of the \`it fetches nothing\` ground, moved into CI's reach"
# packages/envoy/scripts/dev-postgres.test.sh may name mirror.gcr.io, because the job that runs
# it installs a fake docker on PATH. The same shape in a workflow of the reach is refused: there
# the docker is the runner's.
root=$(fixture mirror-in-reach-workflow)
cat >> "$root/.github/workflows/ci.yaml" <<'YAML'
      - run: docker run --rm mirror.gcr.io/library/postgres:16 pg_isready
YAML
run_check tree "$root"
check "fails" "$(is "$status" 1)"
check "says a CI job runs it" "$(contains "$out" 'a CI job runs this file and it names mirror.gcr.io')"

echo "case: a new file naming mirror.gcr.io that is in neither list"
root=$(fixture mirror-new-file)
mkdir -p "$root/docs"
printf 'Start it with mirror.gcr.io/library/redis:7.\n' > "$root/docs/caching.md"
run_check tree "$root"
check "fails" "$(is "$status" 1)"
check "names the file and the line" "$(contains "$out" 'docs/caching.md:1:')"
check "says it is in neither list" "$(contains "$out" "in neither CI's reach nor the exception list")"
check "and names both grounds" "$(contains "$out" 'no CI job runs it')"

echo "case: an exception the tree outgrew"
# An exception for controller-sweep-kind.sh is stale if the file no longer names mirror.gcr.io.
root=$(fixture exception-stale)
printf '#!/usr/bin/env bash\n' > "$root/scripts/e2e/controller-sweep-kind.sh"
run_check tree "$root"
check "fails" "$(is "$status" 1)"
check "names the file" "$(contains "$out" "scripts/e2e/controller-sweep-kind.sh${colon}1:")"
check "says what to delete" "$(contains "$out" 'Delete its line from EXCEPTIONS')"

echo "case: a file of CI's reach that is gone"
root=$(fixture reach-missing)
rm "$root/packages/envoy/internal/tests3/seaweedfs.go"
run_check tree "$root"
check "fails" "$(is "$status" 1)"
check "says the list names it" "$(contains "$out" "CI's reach names this file, and it is gone")"

echo "case: a workflow spelled .yml, which neither glob reads"
root=$(fixture workflow-yml)
cp "$root/.github/workflows/ci.yaml" "$root/.github/workflows/extra.yml"
run_check tree "$root"
check "fails" "$(is "$status" 1)"
check "says to rename it" "$(contains "$out" 'Rename it, or widen the two globs')"

echo "case: .github/ci-images.yaml itself"
root=$(fixture file-missing)
rm "$root/.github/ci-images.yaml"
run_check tree "$root"
check "a missing file fails" "$(is "$status" 1)"
check "says what it is for" "$(contains "$out" 'the one place that says which image a digest is')"

root=$(fixture registry-moved)
sed -i "s|^registry: .*|registry: ghcr.io/cybermonklabs/legion/other|" "$root/.github/ci-images.yaml"
run_check tree "$root"
check "another registry in the file itself fails" "$(is "$status" 1)"
check "names the one every consumer reads" "$(contains "$out" "every consumer names $REGISTRY")"

root=$(fixture file-unparsable)
printf 'images: [\n' > "$root/.github/ci-images.yaml"
run_check tree "$root"
check "a file that is not YAML fails" "$(is "$status" 1)"
check "names the file, without a traceback" "$(contains "$out" 'is not valid YAML')"
check "no traceback" "$(is "$(contains "$out" 'Traceback')" false)"

echo "case: a call that names no mode, and one that names both"
set +e
out=$("$check_script" 2>&1)
status=$?
set -e
check "no mode fails" "$(is "$status" 1)"
check "naming the tree mode" "$(contains "$out" 'this check takes one mode: .tree. reads the files of this tree')"
check "and the package mode" "$(contains "$out" '.package. reads ghcr.io/cybermonklabs/legion/ci')"

set +e
out=$("$check_script" tree package 2>&1)
status=$?
set -e
check "both modes in one call fails" "$(is "$status" 1)"
check "naming them" "$(contains "$out" 'this check takes one mode')"

# The package mode alone. ci.yaml's lint job runs `check-ci-images.sh tree` over this
# repository on every change (.github/workflows/ci-job-lint.yaml, "Check every image a CI job
# fetches is a row of .github/ci-images.yaml"), so a tree-mode case here would run that same
# check a second time in the same CI run. The package mode runs in a CI run too: ci.yaml's
# ci-images job runs `check-ci-images.sh package` (.github/workflows/ci-job-ci-images.yaml,
# "Check the package holds every row of .github/ci-images.yaml") on every event ci.yaml runs
# on, whenever the ci_images filter selects it, and there it reads ghcr.io itself. This case runs
# that mode over this tree's rows against a stand-in for the registry instead
# (CI_IMAGES_MANIFEST_HEAD and LABELS below), so the mode's own reading of the rows is held in
# every run of this suite, which reaches no registry.
echo "case: the repository's own tree, in the package mode"

# This tree's own `built` rows carry the digests of images this repository published, and
# rule 10 holds each image's label to the recipe this tree holds. The rows are read out of
# .github/ci-images.yaml rather than written here, so a row that moves takes this case with
# it, and the label the stand-in answers with is the hash the build stamps into what it
# pushes: each row passes here for the reason it passes in CI.
repository=$(cd "$script_dir/../.." && pwd)
built_labels=$(cd "$repository" && PYTHONDONTWRITEBYTECODE=1 PYTHONPATH=.github/scripts python3 -c '
from pathlib import Path

import yaml
from ci_images import BUILT, BUILT_WORKFLOW, built_image, recipe_sha256, row_kind

for row in yaml.safe_load(Path(".github/ci-images.yaml").read_text())["images"]:
    kind, source = row_kind(row)
    if kind == BUILT:
        label = built_image(source).label
        digest = row["digest"]
        print(f"{digest}:{label}={recipe_sha256(source, BUILT_WORKFLOW)}")
')
built_count=$(wc -w <<<"$built_labels")
set +e
out=$(CI_IMAGES_MANIFEST_HEAD="$head_script" LABELS="$built_labels" \
  "$check_script" package 2>&1)
status=$?
set -e
check "the real tree passes the package mode, with every row held" "$(is "$status" 0)"
check "says so" "$(contains "$out" "holds .* row(s), .* of them in the package")"
check "and compared every built row" \
  "$(contains "$out" "$built_count built row(s) at the build recipe this tree holds")"

summary "check-ci-images.sh"
