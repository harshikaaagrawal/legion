#!/usr/bin/env bash
# The live proof of the rig the daemon's live proofs run on (packages/daemon/internal/daemon/RIG.md):
# that each part the rig says it runs is the part that runs, and that the parts work together, one
# step each, before any proof reads anything through them. The rig is the whole daemon, booted by
# the function `legion start` calls over a real PostgreSQL; the Envoy listener release production
# pins, built from its own commit, with production's configured session age; a real nats-server with
# the grants production renders, each part on it as its own user; one implementer claim and the
# project's controller, each a real `legion worker-shim` around a real Oh My Pi with this
# checkout's two plugins; and a scratch Dispatch that publishes its events on the rig's NATS. The
# driver is packages/daemon/internal/daemon/rig_smoke_live_test.go, which this script builds with
# `-tags e2e` and runs on lib/live-rig.sh's run; each of its steps prints `== <step>`, what it read
# and `ok <step> (<s>s)`, or `FAIL <step> at <assertion> (<s>s)`, and the next step runs:
#
#   1. the-listener-is-the-pinned-release-with-productions-session-age
#   2. the-session-registers-and-holds-its-role
#   3. each-part-is-on-nats-as-its-own-user
#   4. the-daemon-reads-the-claim-ready-through-the-real-shim
#   5. a-role-message-reaches-the-transcript-once
#   6. the-scratch-dispatch-publishes-on-the-rigs-nats
#   7. the-daemon-restarts-on-its-port-and-the-shim-binds-again
#   8. the-front-blocks-and-lets-through-a-sessions-registrations
#   9. the-controller-runs-in-its-own-window-and-holds-its-role
#  10. the-teardown-reader-names-the-rigs-processes
#  11. a-killed-process-group-leaves-no-process
#
# Around them, lib/live-rig.sh's checks: prerequisites, pinned-listener (the listener's build and
# the grants), driver, proof (the steps above) and, after the driver exits, teardown, which reads
# that no process of the run is left. A run that passes ends with the line
#   live rig smoke e2e: PASS in <n>s (evidence: <dir>)
# and every other run with `live rig smoke e2e: FAIL at <check> after <n>s (evidence: <dir>)`.
#
# Run it from a checkout on a Linux host with go, git, jj 0.38 or later (the daemon's boot refuses
# to start without them), awk, tar, python3 and bun, after `bun install --frozen-lockfile` at the
# checkout's root, as
#   LEGION_OMP_PATH=/opt/omp/bin/omp \
#     LEGION_TEST_PG_DSN=postgres://<user>@127.0.0.1:<port>/<database>?sslmode=disable \
#     bash scripts/e2e/live-rig-smoke.sh
# Its inputs:
#   LEGION_TEST_PG_DSN            required: the PostgreSQL the daemon migrates and runs on, on a
#                                 loopback host (refused with exit 2 otherwise); this script starts
#                                 none and prints none of it.
#   LEGION_OMP_PATH               required: the Oh My Pi every pane runs, an executable.
#   LEGION_E2E_MODEL_KEY_FILE     the panes' model. With neither key named, every pane's turns go
#   LEGION_E2E_MODEL_KEY_COMMAND  to the driver's own scripted stand-in, which needs no key and no
#   LEGION_E2E_MODEL_BASE_URL     base URL. With a key named, as a file that holds it or an Oh My
#   LEGION_E2E_MODEL              Pi `!command` that prints it, they go to the model gateway at
#                                 LEGION_E2E_MODEL_BASE_URL (an issue pod's ANTHROPIC_BASE_URL when
#                                 unset), model LEGION_E2E_MODEL (the driver's default when unset).
#                                 model.txt in the evidence names the model the run took.
#   LEGION_E2E_NATS_BIN           the nats-server to run; when unset, the run installs
#                                 lib/live-daemon-proof.sh's pin with `go install`.
#   LIVE_RIG_SMOKE_EVIDENCE_DIR   the evidence directory, kept and printed (default a fresh one
#                                 under TMPDIR, or /tmp when it is unset); lib/live-rig.sh names
#                                 its files.
#   LIVE_RIG_TEST_TIMEOUT         the driver's -test.timeout (default 90m).
# The run fetches the two pinned commits from the checkout's git when it holds them, else from the
# public repository, into a git repository of its own, and writes nothing to the checkout's git.
# It needs no kube context, no tmux and no container: the panes are child process groups of the
# driver.
#
# The two controls, each a run that must fail where the part it leaves out is read:
#   --leave-out listener  the driver starts no listener and points the front at a socket it holds
#                         and never answers (LEGION_E2E_RIG_LEAVE_OUT=listener). The run fails at
#                         step 1, printing `FAIL the-listener-is-the-pinned-release-with-
#                         productions-session-age at listener-health`, and at step 2, printing
#                         `FAIL the-session-registers-and-holds-its-role at registration` with the
#                         session or the claim it waited for, and every step after them still runs.
#   --leave-out grants    pinned-listener writes no grants.json, and the driver is told its path
#                         all the same. The run fails in proof before any step: the driver's line
#                         names the grants file, which cannot be read, and LEGION_E2E_RIG_GRANTS.
# Any other argument is refused with exit 2.
set -euo pipefail

root=$(cd "$(dirname "$0")/../.." && pwd)
# The scratch Dispatch the driver starts is built from the checkout this names: the driver runs
# from the caller's directory, where testbuild finds no checkout of its own.
export LEGION_E2E_REPO_ROOT="$root"
# shellcheck source-path=SCRIPTDIR source=lib/live-rig.sh
. "$root/scripts/e2e/lib/live-rig.sh"

while [ $# -gt 0 ]; do
  case "$1" in
    --leave-out)
      case "${2:-}" in
        listener) export LEGION_E2E_RIG_LEAVE_OUT=listener ;;
        grants)
          # shellcheck disable=SC2034 # lib/live-rig.sh's pinned-listener reads it
          live_rig_render_grants=no
          ;;
        *)
          echo "FAIL setup: --leave-out takes listener or grants, not '${2:-}'" >&2
          exit 2
          ;;
      esac
      shift 2
      ;;
    *)
      echo "FAIL setup: unknown argument '$1': this script takes --leave-out listener or --leave-out grants alone" >&2
      exit 2
      ;;
  esac
done

live_rig_proof 'live rig smoke' live-rig-smoke '^TestTheRigBootsAndItsPartsWorkTogetherLive$' "${LIVE_RIG_SMOKE_EVIDENCE_DIR:-}" pass either
