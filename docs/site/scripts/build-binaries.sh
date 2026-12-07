#!/usr/bin/env bash
# Builds the Go binaries the reference generators run, into the directory named as the only
# argument. scripts/generate.ts calls this before any generator and puts that directory first on
# each generator's PATH, so a generator runs `legion`, `envoy-dispatch`, `envoy-broker`,
# `agent-secrets`, `agent-secrets-helper` or `broker-refgen` by name and documents the code at this
# commit.
#
# This file is the one place the docs build names a Go module path or command package: when a
# module moves, change it here and nowhere else.
#
# Usage: docs/site/scripts/build-binaries.sh <bin dir>
set -euo pipefail

if [[ $# -ne 1 ]]; then
  echo "usage: $0 <bin dir>" >&2
  exit 2
fi
bin=$(realpath -m "$1")
root=$(cd "$(dirname "$0")/../../.." && pwd)

# The Go coordinator.
legion_module=packages/daemon
envoy_module=packages/envoy

mkdir -p "$bin"
go -C "$root/$legion_module" build -o "$bin/legion" ./cmd/legion
go -C "$root/$envoy_module" build -o "$bin/envoy-dispatch" ./cmd/dispatch
go -C "$root/$envoy_module" build -o "$bin/envoy-broker" ./cmd/cipherd
go -C "$root/$envoy_module" build -o "$bin/agent-secrets" ./cmd/cipher
go -C "$root/$envoy_module" build -o "$bin/agent-secrets-helper" ./cmd/cipher-helper
go -C "$root/$envoy_module" build -o "$bin/broker-refgen" ./cmd/cipher-refgen
echo "built legion, envoy-dispatch, envoy-broker, agent-secrets, agent-secrets-helper and broker-refgen into $bin"
