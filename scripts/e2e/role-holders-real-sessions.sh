#!/usr/bin/env bash
# The live proof of v-holders-published (dispatch://INFRA-3994) with real role sessions: after each
# start of a role and each end of a claim, Dispatch's set of the issue's role sessions names each
# session that holds a role, and no other. The whole daemon is booted by the function `legion
# start` calls, over a real PostgreSQL, a real nats-server and the real Dispatch server this
# checkout builds, and every role session is a real `omp --mode rpc` under the real `legion
# worker-shim`, with this checkout's `legion` and its @sjawhar/pi-envoy and @sjawhar/pi-legion in
# an Oh My Pi profile of the run's own. The plugin registers each session and reports it ready over
# the daemon's own routes; a suspension, a stop and a fresh-session retry end the real process; a
# resume starts Oh My Pi again over the session it kept; a daemon restart leaves the processes
# running and their shims dial the new daemon.
#
# What stands in: each pane's model endpoint (one HTTP stand-in per claim, which answers each turn
# with one WAITING line, and for one step a tool call or a refusal), Envoy's listener as a pane sees
# it, GitHub's REST API, and in the fault modes a proxy between the daemon and Dispatch that holds
# or refuses a role-holder PUT. The model endpoint has no part in registering, readying,
# suspending, stopping or restarting a claim. The start of each seeded claim is held at the runtime
# until the step that drives it opens it; the process that starts then is the real one.
#
# RH_MODE picks the run, as the fake-runtime acceptance driver of INFRA-3994 picked it: "" (the
# start of a role: a tester and an implementer, a reviewer the daemon starts itself, a planner
# whose first ready the store refused with 503, a planner that readies while Dispatch is down, and
# fifty planners at once; the end of a claim: an operator suspend, an operator stop and a suspend
# and resume; and a restart after two ends whose queue failed and one whose row was queued while
# Dispatch was down), "owed" (an end whose write the daemon owes, made by the claim's next decision
# with no new request), "r4" (a restart with a PUT held in flight, a refused outbox insert, and a
# restart after the publish rows were deleted), "landed" (a refused end, a relaunch in a fresh
# session, a same-session relaunch and a claim that fails) and "stale" (a stop whose outbox insert
# the store refused, the stop asked again, and a restart). The driver is
# packages/daemon/internal/daemon/role_holders_real_sessions_live_test.go, which this script builds
# with `-tags e2e`, over packages/daemon/internal/daemon/localruntime_live_test.go. Each step prints
# `== <name>`, what it observed and `ok <name>`; each check that fails prints `CHECK FAILED:` and
# the run ends non-zero naming every failed check.
#
# The check's two negative controls are one-file overlays of the daemon (DRIVER, below): a daemon
# whose boot queues no publication (internal/daemon/workflow.go's queueRoleHoldersPublish returns at
# once) must fail mode r4, and a daemon whose end never queues a publication (internal/store's
# putClaim queues none for a claim leaving its role) must fail mode owed.
#
# Run it from a checkout on a Linux host with go, awk, bash, tar, bun, jj, git and python3, as
#   LEGION_OMP_PATH=/opt/omp/bin/omp \
#     LEGION_TEST_PG_DSN=postgres://<user>@127.0.0.1:<port>/<database>?sslmode=disable \
#     RH_MODE=<mode> bash scripts/e2e/role-holders-real-sessions.sh [DRIVER]
# LEGION_OMP_PATH and LEGION_TEST_PG_DSN mean what they mean for late-completion.sh: the Oh My Pi
# every pane runs, an absolute executable, and a loopback PostgreSQL with pgvector on which the
# driver makes Dispatch's database too. DRIVER, when given, is a test binary of the daemon package
# built with `-tags e2e` beforehand (a negative control's); without it the script builds this
# checkout's. ROLE_HOLDERS_REAL_SESSIONS_EVIDENCE_DIR (default a fresh directory under TMPDIR) keeps
# the transcript, the nats-server's log, the daemon's own, Dispatch's, each pane's and the
# driver's output. It needs no kube context, no Claude Code, no GitHub, no model route and no tmux.
# The run around the driver is lib/live-daemon-proof.sh's.
set -euo pipefail

root=$(cd "$(dirname "$0")/../.." && pwd)
if [ -z "${LEGION_OMP_PATH:-}" ]; then
  echo "FAIL setup: LEGION_OMP_PATH is required: it names the Oh My Pi every pane of this proof runs (an absolute executable path). This proof launches real agents and guesses no build." >&2
  exit 1
fi
if [ ! -x "$LEGION_OMP_PATH" ]; then
  echo "FAIL setup: LEGION_OMP_PATH ($LEGION_OMP_PATH) is not an executable file" >&2
  exit 1
fi
case "${RH_MODE:-}" in
  '' | owed | r4 | landed | stale) ;;
  *)
    echo "FAIL setup: RH_MODE ($RH_MODE) is none of \"\", owed, r4, landed, stale" >&2
    exit 2
    ;;
esac
for tool in bun jj git; do
  command -v "$tool" >/dev/null || {
    echo "FAIL setup: $tool is not on PATH" >&2
    exit 1
  }
done
[ -d "$root/node_modules" ] || {
  echo "FAIL setup: $root/node_modules is missing; run \`bun install\` at the checkout's root first" >&2
  exit 1
}
export LEGION_E2E_REPO_ROOT="$root"
export RH_MODE="${RH_MODE:-}"
# shellcheck source-path=SCRIPTDIR source=lib/live-daemon-proof.sh
. "$root/scripts/e2e/lib/live-daemon-proof.sh"
live_daemon_proof "role holders real sessions${RH_MODE:+ ($RH_MODE)}" role-holders-real-sessions \
  TestRoleHoldersRealSessionsLive \
  "${ROLE_HOLDERS_REAL_SESSIONS_EVIDENCE_DIR:-}" 40m "${1:-}"
