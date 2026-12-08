#!/usr/bin/env bash
# packages/envoy/loadtest/cluster/cluster.test.sh
#
# Run one part with `bash loadtest/cluster/cluster.test.sh <part>` or list the parts with `--parts`.
# To run every part, each alone in its own process and temporary directory, run:
# rc=0; for p in $(bash loadtest/cluster/cluster.test.sh --parts); do bash loadtest/cluster/cluster.test.sh "$p" || rc=1; done; [ "$rc" = 0 ]
# Each part ends by stopping and waiting for its remaining processes, then checking all its
# kubectl calls for `-n loadtest-test`.
#
# Proves cluster.sh's behaviour without a cluster and without a network (but for (h)'s fresh render,
# below, whose go fetches helm where no helm of the pinned version is on PATH): fakes `kubectl`,
# `gh`, `curl`, `go`, `git`, `uv`, `dispatch`,
# `hostname` and `sleep` on PATH. The fake kubectl records
# every call and answers from files the test writes (the run's pods, the lock ConfigMap, cpu.max,
# the errors an apply fails with), and runs the stored-order check's runner script on the fake
# runner's /work, where the fake go's envoy-dispatch prints a summary line; the fake curl answers
# registry manifest reads with a digest (or 404 for the refs the test lists) and serves the replay
# fixture's parts as Dispatch artifact downloads, the fake gh serves the production repository's
# two files and a commit's first parent, the fake git holds the commits whose trees the test lists,
# and the fake sleep returns at once from apply_manifest's 3 s wait.
#
# Asserts that: (a) every subcommand refuses a missing --namespace; (b) up refuses a commit that is
# not 40 hex, a commit with no image (naming its newest first-parent ancestor with one), a
# --pg-major other than 18 or one that differs from production's (naming both), stored-order flags it cannot
# build a checker from (a dispatch commit the git store lacks; a dispatch tree without the
# stored-order command and no --stored-order-source; a --stored-order-source beside a dispatch
# tree that has the command; a source that is not 40 hex, that the git store lacks or whose tree
# lacks INFRA-707's files; --stored-order-source with --stored-order-checker-commit), an overlay
# whose dispatch subcommand table lacks the registration's anchor, and a checker that does not
# compile (naming the dispatch commit, the source commit and the compiler's first error), and a
# --browsertype-commit that the git store does not hold or whose tree has no loadtest/browsertype
# (naming it), and a browsertype whose -help lists no -protect or no -person (naming the flag),
# each before any kubectl call creates anything and leaving no scratch directory,
# and refuses with exit 2 while the lock exists,
# naming the holder and the heartbeat's age, and past 15 min calling it stale and naming the down
# command; down refuses another run's lock; replay-prepare refuses a manifest whose seed is null and
# a seed check that failed (check.passed false, version_size_mismatches or
# anchors_outside_logged_block not 0), each before any kubectl call; (c) up, seed, step,
# replay-prepare, replay, db-size, collect, status, down and all run through to the end, and every
# kubectl call any of them makes, the background heartbeat and sampler included, carries
# `-n <namespace>`; every render of postgres.yaml that up and db-size apply passes the Postgres
# container `-c jit=off`; each step and replay writes pg-stats-before.json and pg-stats-after.json;
# a step's reset looks up the nats-box pod once; loadgen, envoy-dispatch and seed.json go into the
# runner only when it does not hold them, and a step's directory is removed from the runner once
# copied back; up builds the stored-order checker from the dispatch commit's own archive with
# GOWORK=off and CGO_ENABLED=0 and records its fields (dispatch_commit, built_from, overlay_source
# null, overlay_files [], registration null, renderer_matches true) and sha256; with
# --stored-order-source it copies the source's INFRA-707 files into the dispatch tree's scratch
# copy and registers the source's stored-order entry after the table opener, recording the
# overlay; with --stored-order-checker-commit it builds wholly from that commit, warns, and records
# renderer_matches false; each step and replay then runs
# stored-order --since its window start, bounded at 7200 s, with DATABASE_URL set, the password on
# no command line and
# in no recorded file, and writes stored-order.txt and stored-order.json (a clean run's counts, a
# mismatching run's, which is no step failure, and nulls for a missing summary line); a mismatching
# run exports each mismatched or refused document's rows (one psql \copy to stdout per table in the
# Postgres pod, from database dispatch, which the fake kubectl records and answers), its issue's
# events since the window start, mismatched versions' markdown, and its start-* tables from the
# template dispatch_seed into stored-order-evidence/<artifact>/, each psql call's statement_timeout
# within the export's 600 s, a failed table reported and no step failure, stored-order.json
# evidence naming each file's rows, and collect's tar parts leave it out; a clean run exports
# nothing; all runs the check on each of its steps;
# replay-prepare downloads and verifies the parts, streams the dump into the Postgres pod,
# restores it and renames it to dispatch_replay, writing replay-prepared.json and keeping the
# manifest as replay-manifest.json; a replay's loadgen run holds -source replay -replay-rate 1
# -replay-from 0 -replay-to 39m (5m under all --profile quick), runs codepaths beside the outage
# with the run's replay-residual.md, and is left out of curves; collect runs loadgen tables
# and curves over the steps in the order they ran (meta.json start, not the directory names'
# order), loadgen codepaths in each step directory, writes STORED-ORDER.md with one row per step in
# that order and the commit, and packs and uploads curves/, TABLES.md and STORED-ORDER.md as
# phase results; all with a null-seed manifest prints one line per skipped replay phase and goes
# on, and with a seeded one runs replay r16 after soak and replay r4 after db-size and 1x-db4; all
# --profile quick runs no refinement and says so, and all --profile full, given a refine.txt with
# one factor and then an empty one, runs exactly one refinement step <factor>x; (d) up retries an
# apply the namespace's ResourceQuota race refuses ("the object has been modified") 3 s later and
# goes on, stops at once on any other apply error, naming the manifest and showing the error, and
# stops after five races in a row; (c) up reads no issuer of the cluster's, mints the copy's own
# (loadgen oidc-mint with the listener's issuer, audience and principal, its token file removed),
# applies its discovery document and key set inside the namespace before the listener and waits
# for it before the listener starts, gives Dispatch the minted token from the run's Secret, and
# checks from Dispatch's container that the listener takes a send's role mark from it; (d2) up
# stops after one send, naming the answer, when the listener answers that check 403 or 401, sends
# again every 3 s while it answers 503 and stops once a 503 outlasts the check's 120 s bound (41
# sends and 40 waits of 3 s on a fake clock, none after the deadline), naming it as a listener still
# starting or one that cannot read its issuer, makes a send that did not run again 3 s later and
# goes on, stops once such sends outlast the bound, stops at a listener that names no Dispatch
# principal, naming the setting and sending nothing, stops before any manifest when the mint fails
# or answers a token of another shape, refuses before the lock a loadgen that answers no
# oidc-mint -sub, and db-size and redeploy refuse a run whose state.json holds no oidc_key before
# they change anything; (e) every manifest
# renders with no placeholder left and every
# image by digest, and a value of the wrong shape is refused (an issuer outside the namespace or
# of another namespace among them, a token, redacted, and a session that is no label value); with
# a session, the seven pods the manifests make carry it as theorem.dev/omp-session in double
# quotes and no other object does, and with an empty one none does; (f) a container restart
# between the before and after reads writes step-failed.json with kind restart; (g) the sampler
# writes an error line with no number when its exec fails, and a numeric line when it reads; (h)
# render-nats.sh refuses its vendored chart archive with one byte changed, naming it and both
# sha256s, before it runs go or writes a render, and, when go is on PATH, re-renders nats.yaml from
# the unchanged archive on a PATH with no curl and no jq, with no call that bash's search of that
# PATH could not find, equal to the committed file (else it says it skipped that). That render
# runs the helm on PATH where it answers the version render-nats.sh's HELM pins, as CI's
# .github/actions/install-helm installs it, and needs no network; otherwise it runs helm through
# `go run`, so it needs go's module proxy, or offline
# GOPROXY=file://$(go env GOMODCACHE)/cache/download with helm in the module cache; it
# fails rather than skips without one, so that a helm pin go cannot fetch fails CI; (i) the run's
# residual notes are replay-residual.md's lines, then the seed
# check's anchors by placement rule (with the share on the nearest surviving block) and its
# sign-flipped versions, a count the check lacks written as "not recorded"; (j) stored-order.json
# holds the checker's fields and a clean run's and a mismatching run's counts, and nulls (never 0)
# for a missing summary line, a timeout (exit 124) and a check not run, and renderer_matches false
# after a redeploy to another commit; (k) the evidence export takes each mismatched or
# refused document once with its mismatched versions, never a clean or failed one, and counts CSV
# records past quoted line breaks; (l) a replay step's start-* tables come from dispatch_replay, and
# a step whose reset.json names no template exports none, naming each; (c) step and replay refuse
# --typing on a run without --browsertype-commit, naming it, before anything; up
# --browsertype-commit builds browsertype with the stored-order build code and records it; step
# and replay --typing start browsertype as people (-identity-header X-Dispatch-User -person
# browsertype, neither -token-file nor -session, and no token written into the runner or printed)
# with the step's
# flags before loadgen's run and stop it with SIGTERM after the stored-order commands (their order
# in the fake kubectl's log), type into the K documents loadgen plan-docs names from the step's own
# flags, run stored-order over those documents (one --artifact each) before the run over every
# document, both within the bound, and write stored-order-typed.txt, stored-order-typed.json,
# browsertype.txt and browsertype.json (with each typed document's planned versions), a peer error
# being no step failure; collect's
# STORED-ORDER.md has the typed columns and a typing column (sent updates, or none) and its curves
# leave typing steps
# out; (m) a replay's typing documents are the most-written documents of its sub-window in the
# bundle fixture, mapped through replay_ids, and a load step's are loadgen plan-docs' documents,
# with their planned versions and a warning when the Kth has fewer than 10; (n) a read-only
# kubectl exec is retried once 5 s after a dial timeout or a refused
# or reset API server connection, never after another error, and a write is never retried; (o) the
# heartbeat renews the lock only while a command of its run is alive, so an abandoned run's lock
# goes stale; (p) stored_order_summary reads a summary line that ends with `unchecked=N` and one
# without it; (q) a step whose copy-back from the runner failed is marked failed with kind
# copy_back, keeps no truncated file of the cut stream, and leaves its files in the runner;
# (r) the sampler stops with its run's heartbeat, with the kubectl exec of every role loop, and
# removes its pidfile; (s) all refuses --keep-for without --keep, cluster.sh hold holds a run
# whose commands have all ended (its heartbeat keeps patching the lock, and status shows the
# hold's expiry), and an expired hold stops it; (t) up's refusal of a stale lock names the
# holder's pod and issue and says to confirm with that issue's holder that the run is abandoned
# before the down command it then gives; (u) a run whose state.json records another PID namespace
# refuses every command that would drive it, registering nothing and starting no daemon, while
# status still reads it and down still deletes it, saying that the daemons it cannot see stop on
# their own; (v) up applies a Postgres claim of its --pg-volume and refuses one above what the
# namespace's quota leaves beside NATS's claims, a step that starts under the free-space
# threshold sends no load, one whose free space falls under it mid-run has its runner job stopped
# by the disk watcher, both are marked failed with kind pg_disk, and each step writes pg-disk.json
# with the volume's size, the used bytes around the load, the peak, the least free and the
# out; (w) the disk watcher and the runner-job wait of a step killed outright stop at their
# next poll, recording no failure in that step's directory and stopping no runner job, however
# little free space the volume then shows, a wait past its deadline stops no job once the lock
# names another run and the step's EXIT trap then stops no browser typing and removes no
# document list
# there, while a wait with no pid and start time still stops its job while the lock is its own
# run's; (x) a step whose heap.txt alone did not come back from the runner is no
# failed step: its summary.json is here, it says in a note and in heap-missing.txt where heap.txt
# stayed, written from what the removal then did -- the runner keeps that heap.txt with the
# step's other files removed, or every file of the step when that removal failed too -- while an
# existence check that failed removes nothing there; (y) with the lock naming another run,
# nothing of this run writes into, kills in or removes from the copy those fixed names reach:
# runner_stop and runner_step_remove (runner_exec) and typing_stop stop and remove nothing,
# runner_start, runner_put, typing_start's document list and psql_write (postgres_exec) and
# stop_copy (scale_to) refuse outright, each saying which pod or deployment it left alone, a
# command whose --run names this run is refused, naming both runs, and collect, which reads this
# pod's run directory and no pod of the copy, packs and uploads that run with such a --run,
# reading not even the lock; (z) the daemons write their pidfile without reading the lock, so
# both start although every read of the lock fails, while that same failure stops up itself at
# its first write into the copy; (aa) a guarded write, kill or removal whose every read of the
# lock fails stops after 3 tries 2 s apart, touching nothing of the copy and saying so in the
# words of that last failed read, and one whose read answers after a failed try acts; the
# replay's three long writes (the seed dump streamed into postgres-0, its pg_restore, the bundle
# into the runner) go through those guarded helpers, each with a bound of its own; (bb) a poll
# whose every read of the lock failed stops nothing and records nothing, and the disk watcher
# and the runner-job wait keep polling and read the lock again at the next one, where an answer
# has them act; (cc) copy_exec, the one option parse of runner_exec and postgres_exec, takes -t
# and -i in either order and ends at the first argument that is neither; (dd) each poll of the
# disk watcher and of the runner-job wait reads the lock once and kills by that one answer, so
# neither is refused by a second read where its own answered: the watcher records the failure
# once and stops the job, whether its read answers at the first poll or after two polls of
# failures, and the wait stops its job and then keeps polling until the job records an exit
# status, SIGKILLing once a job that ignored the TERM; and a TERM that lands while the watcher
# acts is taken, not lost, with pg_disk_watch_stop killing a watcher that outlasts its bound
# and saying which step's it was; (ee) a runner pod that stops answering exec bounds the wait
# past its deadline: no SIGTERM delivered within RUNNER_STOP_GRACE_SECONDS of the deadline, no
# SIGKILL within two of them of the SIGTERM, and no exit status read within one of them of a
# SIGKILL the pod took before it went, each end the wait non-zero, naming the runner pod and
# giving no exit status, so a whole step command whose runner pod stops answering exec ends
# non-zero within that bound and its heartbeat renews the lock no more, while a TERM that lands
# between the disk watcher's failed act and its next nap leaves it without a second act, and one
# that lands inside the watcher's read of the volume leaves it without acting at all; (ff) up
# waits for each daemon it starts until that daemon writes its pidfile, however many naps a
# loaded machine holds the daemon's start for, start_daemon ends non-zero, naming the daemon's
# end, once a daemon has ended without writing it, and a shell with job control on starts a
# daemon that lives; (gg) the suite's waits end at the pool's bound for the suite, which
# envoy-go-checks' command hands it as LEGION_PROOF_DEADLINE_MS, where it is set, naming their
# fact, and only on their fact where it is not; (hh) up labels each pod it makes (six manifests
# applied and the runner pod created) with the first of OMP_SESSION_ID, DISPATCH_SESSION_ID and
# PI_SESSION_ID that is set and not empty, names it in one note and records it in state.json, and
# the pods db-size and redeploy make later carry that session whatever session runs them; with
# none set, up says so in one note, records session null and labels no pod; and it refuses a
# session that is no Kubernetes label value, naming the variable, before it creates or builds
# anything; (ii) the sampler reads each container's memory.max into memory_max (digits, max, or ""
# on an error line, which an unreadable memory.max gives), parses a block captured from the copy's
# Dispatch into one good line of its numbers, and the quiet check reads lines with it;
# up --dispatch-memory renders Dispatch's request and limit, state.json keeps it, redeploy renders
# it again and a state.json without it renders 32Gi, and up refuses 0Gi, 97Gi and 21G before it
# creates anything; drive.yaml renders; open-docs, step --open-docs and replay --open-docs run
# loadgen open-docs in the drive's Job of the run's labels, its token on an exec's standard input,
# its report and log copied back before the Job is deleted, its container sampled only while the
# Job runs and only into the step's drive-cgroup.jsonl, never the run's cgroup.jsonl, so a later
# step's cgroup-merge reads no drive; open-docs runs open-docs-series and open-docs-judge with the
# target, writes REPORT.md and exits with the judge's status, and a step or a replay starts the
# drive after its reset and before loadgen run and stops it after the load and before the
# stored-order check, a miss being a step failure of kind open_docs; collect packs the phase
# open-docs and its curves leave the drive's steps out.
set -euo pipefail

readonly -a cluster_test_parts=(refusals path all-quick all-seeded all-full typing open-docs checker-quota identity units daemons stops waits)
readonly cluster_test_part=${1-}
if [ "$#" -eq 1 ] && [ "$cluster_test_part" = --parts ]; then
  printf '%s\n' "${cluster_test_parts[@]}"
  exit 0
fi
part_known=false
for part_name in "${cluster_test_parts[@]}"; do
  [ "$part_name" != "$cluster_test_part" ] || part_known=true
done
if [ "$#" -ne 1 ] || ! "$part_known"; then
  {
    printf 'Usage: bash loadtest/cluster/cluster.test.sh <part>\nParts:\n'
    printf '%s\n' "${cluster_test_parts[@]}"
    printf '%s\n' 'Run all parts, each in its own process:' \
      'rc=0; for p in $(bash loadtest/cluster/cluster.test.sh --parts); do bash loadtest/cluster/cluster.test.sh "$p" || rc=1; done; [ "$rc" = 0 ]'
  } >&2
  exit 2
fi

# A forked subshell's /proc/<pid>/environ shows what its process was exec'd with.
# FAKE_DIR is exported after this shell starts, so it cannot identify those subshells.
# Pass on xtrace alone so a `bash -x` run traces the part without changing its children's options.
if [ ! -v CLUSTER_TEST_MARK ]; then
  export CLUSTER_TEST_MARK=$$.$EPOCHREALTIME
  reexec_bash_opts=()
  [[ $- != *x* ]] || reexec_bash_opts=(-x)
  exec bash "${reexec_bash_opts[@]}" "$0" "$@"
fi

here=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)
readonly cluster=$here/cluster.sh
readonly real_path=$PATH
real_sleep=$(PATH=$real_path command -v sleep)
# Ten seconds gives the harness's processes time to finish handling TERM; only deliberate
# stand-ins should need longer.
readonly cleanup_term_seconds=10
# Not readonly: cluster.sh's functions, which (e) to (g) source, declare a local tmp.
tmp=$(mktemp -d "${TMPDIR:-/tmp}/cluster-test.XXXXXX")
readonly outer_tmpdir=${TMPDIR:-/tmp} part_tmpdir=$tmp/scratch
# A killed cluster.sh can leave temporary files behind; keep them where the part's cleanup removes them.
mkdir -m 700 -- "$part_tmpdir"
export TMPDIR=$part_tmpdir
readonly fake=$tmp/fake bin=$tmp/bin
readonly ns=loadtest-test

# own_steps: each `cluster.sh step` of this suite still running, as "PID COMMAND LINE". The command
# line alone also names the steps of another copy of this suite running from this checkout at the
# same time; only FAKE_DIR, which every command of this one inherits, tells them apart.
own_steps() {
  local pid
  while read -r pid; do
    grep -qzxF -- "FAKE_DIR=$fake" "/proc/$pid/environ" 2>/dev/null || continue
    printf '%s %s\n' "$pid" "$(tr '\0' ' ' <"/proc/$pid/cmdline" 2>/dev/null)"
  done < <(pgrep -f -- "$cluster step --namespace $ns ")
}

# Expand the glob before grep forks so grep is not among the processes it reads.
# Poll again after TERM because a process can still make a call while it handles the signal.
part_processes_gone() {
  local action=$1 proc pid cmdline pending=0
  grep -lszxF -- "CLUSTER_TEST_MARK=$mark" /proc/[0-9]*/environ >"$scan" || true
  while IFS= read -r proc; do
    pid=${proc#/proc/}
    pid=${pid%/environ}
    [[ $pid != "$$" && $pid != "$check_pid" ]] || continue
    ((++pending))
    printf '%s\n' "$pid"
    if [ "$action" = term ]; then
      kill -TERM "$pid" 2>/dev/null || true
    elif [ "$action" = kill ]; then
      cmdline=$(tr '\0' ' ' 2>/dev/null <"/proc/$pid/cmdline") || continue
      grep -qszxF -- "CLUSTER_TEST_MARK=$mark" "$proc" || continue
      if kill -KILL "$pid" 2>/dev/null; then
        printf 'cleanup: sent KILL to pid %s after %ss of TERM grace: %s\n' \
          "$pid" "$cleanup_term_seconds" "$cmdline" >&2
      fi
    fi
  done <"$scan"
  ((pending == 0))
}

# The pidfiles and step scan stop known workloads. Other marked processes can still write
# after TERM, so wait for all of them before removing the directory they can write into.
cleanup() {
  local f pid
  for f in "$tmp"/root*/*/heartbeat.pid "$tmp"/root*/*/sampler.pid; do
    # A daemon that stopped since the glob took its pidfile with it.
    pid=$(cat -- "$f" 2>/dev/null) || continue
    kill -TERM -- "-$pid" 2>/dev/null || true
  done
  # A case that failed before its assertions could see the step end leaves the step shell (w)
  # killed, its disk watcher and its wait on the runner job behind; a cluster.sh that passes (w)
  # ends all three itself.
  while read -r pid _; do
    kill -TERM -- "$pid" 2>/dev/null || true
  done < <(own_steps)
  local mark=$CLUSTER_TEST_MARK scan=$tmp/cleanup-processes check_pid=$BASHPID
  if ! part_processes_gone term >/dev/null; then
    local action=wait now=${EPOCHREALTIME/[.,]/} deadline
    deadline=$((10#$now + cleanup_term_seconds * 1000000))
    until part_processes_gone "$action" >/dev/null; do
      now=${EPOCHREALTIME/[.,]/}
      if ((10#$now >= deadline)); then action=kill; fi
      "$real_sleep" 0.1 || true
    done
  fi
  rm -rf -- "$tmp"
}
trap cleanup EXIT

fail() {
  printf 'FAIL: %s\n' "$*" >&2
  if [ -f "$tmp/out" ]; then
    printf -- '--- last output:\n' >&2
    cat "$tmp/out" >&2
  fi
  exit 1
}
pass() { printf 'PASS: %s\n' "$*"; }
# perm_bits PATH: PATH's permission bits in octal, without the setgid, setuid or sticky digit a
# directory made under a setgid $TMPDIR inherits (every Legion pod's is): 2700 reads 700.
perm_bits() {
  local m
  m=$(stat -c %a "$1")
  ((${#m} == 4)) && m=${m#?}
  printf '%s' "$m"
}

# The suite's one wait, scripts/e2e/lib/proof-wait.sh's wait_for, which ends at once where its fact
# can no longer come, naming the fact, through fail (above), and keeps its last poll in work; and
# its guard, proof_guard_from_env, which is the pool's bound for the suite: envoy-go-checks queues
# this suite in .github/scripts/harness-pool.sh with --minutes and hands it the pool's
# HARNESS_POOL_DEADLINE_MS as LEGION_PROOF_DEADLINE_MS, the suite's start plus that bound less
# 30 s, and each wait gives up at that moment, naming its fact, before the pool ends the suite.
# Run anywhere else, with no such deadline set, the suite has no wall-time guard: each wait ends
# on its fact, and whoever runs the suite owns its hang guard. Case (gg) holds both. The
# stop_watchdog guards of cases (dd) and (ee), around calls of cluster.sh's own bounded waits, end
# at that same deadline, and there are none without it.
work=$tmp
note() { printf '%s\n' "$*"; }
# shellcheck source=scripts/e2e/lib/proof-wait.sh
source "$here/../../../../scripts/e2e/lib/proof-wait.sh"
proof_guard_from_env

mkdir -p "$fake" "$bin" "$fake/stepdir"
mkfifo "$fake/sample-hold"

cat >"$bin/kubectl" <<'EOF'
#!/usr/bin/env bash
# The fake kubectl: records each call, flags one without -n <FAKE_NS>, answers from FAKE_DIR.
set -u
printf . >>"$FAKE_DIR/kubectl-count"
printf '%s\n' "$*" >>"$FAKE_DIR/kubectl.log"
# kubectl-calls.log: one line per call, tagged with the caller's session, so a check can pair two
# calls of one cluster.sh command whatever the run's daemons (each a session of its own, setsid)
# call in between, and whatever lines one call's arguments span. Not the process group: kube and
# kube_for run kubectl under timeout, which gives each call a process group of its own. Truncated
# to stay one short write, which the kernel appends whole.
# Read the fourth field after the command name with builtins, so each call starts no parser.
# Strip through the last ") " because the command name can itself contain ") ".
IFS= read -r stat_line <"/proc/$$/stat"
IFS=' ' read -r _ _ _ call_sid _ <<<"${stat_line##*) }"
call_args=${*//$'\n'/\\n}
printf '%s\t%s\n' "$call_sid" "${call_args:0:1000}" >>"$FAKE_DIR/kubectl-calls.log"
verb="" sel="" ctr="" prev="" has_ns=false seen=false cmd=()
for a in "$@"; do
  if $seen; then
    cmd+=("$a")
  elif [ "$a" = -- ]; then
    seen=true
  else
    [ "$prev" = -n ] && [ "$a" = "$FAKE_NS" ] && has_ns=true
    [ "$prev" = -l ] && sel=$a
    [ "$prev" = -c ] && ctr=$a
    if [ -z "$verb" ] && [ "$prev" != -n ] && [[ $a != -* ]]; then verb=$a; fi
  fi
  prev=$a
done
$has_ns || printf '%s\n' "$*" >>"$FAKE_DIR/kubectl-no-ns.log"
c=${cmd[*]:-}
# JSON fixtures have no NUL bytes. read reaches EOF without dropping trailing newlines.
print_json_file() {
  local json
  {
    IFS= read -r -d '' json || :
    printf '%s' "$json"
  } <"$1"
}
# credential_reader JOB DIR LOG: the job a call that carries the copy's credentials starts here
# (runner_start -c, replay_checksum) in place of loadgen: one line per file of DIR, "JOB FILE MODE
# DIR-MODE CONTENT", appended to LOG -- what the job would read, and how the runner kept it.
# DIR-MODE is the permission bits alone: a setgid, setuid or sticky digit, which a directory made
# under a setgid $TMPDIR inherits (every Legion pod's is), is dropped, so 2700 reads 700 and 2750
# still reads 750.
# shellcheck disable=SC2016 # expanded by the runner's sh
credential_reader='d=$(stat -c %a "$2"); case $d in ????) d=${d#?} ;; esac; for f in "$2"/*; do printf "%s %s %s %s %s\n" "$1" "${f##*/}" "$(stat -c %a "$f")" "$d" "$(cat "$f")"; done >>"$3"'
# flags_name_dir DIR ARG...: every -token-file, -listener-token-file and -pg-file of the job's
# command ARG... names a file in DIR, the directory its start claims, and there is one at least:
# a job whose flags named another directory would open no file at all.
flags_name_dir() {
  local dir=$1 prev="" a n=0
  shift
  for a in "$@"; do
    case $prev in
      -token-file | -listener-token-file | -pg-file)
        ((++n))
        [ "${a%/*}" = "$dir" ] || { echo "fake kubectl exec: the start claims $dir, and its job's $prev names $a" >&2; return 1; }
        ;;
    esac
    prev=$a
  done
  ((n > 0)) || { echo "fake kubectl exec: a start given credentials gives its job no -…-file flag" >&2; return 1; }
}
case $verb in
  get)
    case "$*" in
      *"get deployment listener -o jsonpath="*ENVOY_DISPATCH_PRINCIPAL*)
        # check_dispatch_identity's read of the listener's principal: the value up applied in
        # manifests/listener.yaml, or none with FAKE_LISTENER_NO_PRINCIPAL, as a listener rendered
        # without it has.
        [ -n "${FAKE_LISTENER_NO_PRINCIPAL:-}" ] ||
          awk '$1 == "-" && $2 == "name:" && $3 == "ENVOY_DISPATCH_PRINCIPAL" { getline; print $2; exit }' "$FAKE_DIR/applied.yaml"
        ;;
      *"configmap dispatch-loadtest-lock"*)
        # FAKE_LOCK_GET_FAIL: a read of the lock fails with a refused API server connection once
        # the lock exists, so the command that takes it goes on and every read after that fails.
        # FAKE_LOCK_GET_FAIL_TIMES=N: only the first N of those reads fail (the count lives in
        # FAKE_DIR/lock-get-fails, since each call is a process of its own), and the reads after
        # them answer the lock, so a caller that reads again gets through.
        # FAKE_LOCK_GET_OK_TIMES=M: the other way round -- the first M reads after the lock
        # exists answer it (the count lives in FAKE_DIR/lock-get-oks) and every read after them
        # fails, so a caller that reads the lock twice where one read would do acts on the first
        # answer and is refused by the second.
        # FAKE_LOCK_GET_HOLD: each of those reads leaves FAKE_DIR/lock-get-started behind and goes
        # on only once the test has written FAKE_DIR/lock-get-go, so a signal the test sends once
        # the marker is there lands while the caller is inside that read, however slow the box is.
        # It waits in 0.05 s naps, which the fake sleep hands to the real one whatever
        # FAKE_FAST_SLEEP shortens, and it ends too once FAKE_DIR is gone, so a read the suite's
        # cleanup left held does not outlive it.
        if [ -n "${FAKE_LOCK_GET_FAIL:-}" ] && [ -f "$FAKE_DIR/lock.json" ]; then
          if [ -n "${FAKE_LOCK_GET_HOLD:-}" ]; then
            : >"$FAKE_DIR/lock-get-started"
            until [ -f "$FAKE_DIR/lock-get-go" ] || [ ! -d "$FAKE_DIR" ]; do sleep 0.05; done
          fi
          oks=0
          [ ! -f "$FAKE_DIR/lock-get-oks" ] || oks=$(cat "$FAKE_DIR/lock-get-oks")
          if [ -n "${FAKE_LOCK_GET_OK_TIMES:-}" ] && ((oks < FAKE_LOCK_GET_OK_TIMES)); then
            printf '%s\n' "$((oks + 1))" >"$FAKE_DIR/lock-get-oks"
            print_json_file "$FAKE_DIR/lock.json"
            exit 0
          fi
          fails=0
          [ ! -f "$FAKE_DIR/lock-get-fails" ] || fails=$(cat "$FAKE_DIR/lock-get-fails")
          if [ -z "${FAKE_LOCK_GET_FAIL_TIMES:-}" ] || ((fails < FAKE_LOCK_GET_FAIL_TIMES)); then
            printf '%s\n' "$((fails + 1))" >"$FAKE_DIR/lock-get-fails"
            echo 'The connection to the server 10.0.0.1:443 was refused - did you specify the right host or port?' >&2
            exit 1
          fi
        fi
        [ ! -f "$FAKE_DIR/lock.json" ] || print_json_file "$FAKE_DIR/lock.json"
        ;;
      *"-o json"*)
        file=$FAKE_DIR/pods.json
        if [[ $sel =~ dispatch-loadtest/role=([a-z-]+) ]]; then
          file=$FAKE_DIR/pods.role.${BASH_REMATCH[1]}.json
          [ -f "$file" ] || file=$FAKE_DIR/pods-empty.json
          if [ "${BASH_REMATCH[1]}" = drive ] && [ -n "${FAKE_DRIVE_POD_WAIT_POLLS:-}" ]; then
            polls=0
            [ ! -f "$FAKE_DIR/drive-pod-wait-polls" ] || polls=$(cat "$FAKE_DIR/drive-pod-wait-polls")
            if ((polls < FAKE_DRIVE_POD_WAIT_POLLS)); then
              printf '%s\n' "$((polls + 1))" >"$FAKE_DIR/drive-pod-wait-polls"
              file=$FAKE_DIR/pods-empty.json
            fi
          fi
        fi
        print_json_file "$file"
        ;;
      # The drive's pod while its Job lasts (the fake create below writes it, its delete removes it).
      *"-o name"*) [[ $sel != *dispatch-loadtest/role=drive ]] || [ ! -f "$FAKE_DIR/pods.role.drive.json" ] || echo pod/drive-x7k2p ;;
      *jsonpath*) printf 'runner\trunner: requests {"cpu":"8"}, limits {"cpu":"8"}\n' ;;
      *"-o wide"*) printf 'NAME     READY   STATUS\nrunner   1/1     Running\n' ;;
      *) echo "No resources found in $FAKE_NS namespace." >&2 ;;
    esac
    ;;
  create)
    input=$(cat)
    if grep -q dispatch-loadtest-lock <<<"$input"; then
      if [ -f "$FAKE_DIR/lock.json" ]; then
        echo 'Error from server (AlreadyExists): configmaps "dispatch-loadtest-lock" already exists' >&2
        exit 1
      fi
      printf '%s\n' "$input" >"$FAKE_DIR/lock.json"
    elif grep -q '^kind: Job$' <<<"$input"; then
      # The drive's Job (manifests/drive.yaml): kept in created.yaml, and its one pod, drive-x7k2p,
      # running until the Job is deleted. AlreadyExists when a previous drive Job was left behind.
      # drive-job.log holds "create LINE SECONDS": the call's line in kubectl.log and its epoch
      # second, with its fraction.
      if [ -f "$FAKE_DIR/pods.role.drive.json" ]; then
        echo 'Error from server (AlreadyExists): jobs.batch "drive" already exists' >&2
        exit 1
      fi
      printf '%s\n---\n' "$input" >>"$FAKE_DIR/created.yaml"
      jq -n '{items: [{metadata: {name: "drive-x7k2p", labels: {"dispatch-loadtest/role": "drive"}},
        spec: {nodeName: "node-2", containers: [{name: "drive", image: "example.io/x@sha256:00", resources: {}}]},
        status: {phase: "Running", containerStatuses: [{name: "drive", restartCount: 0, lastState: {}}]}}]}' >"$FAKE_DIR/pods.role.drive.json"
      printf 'create %s %s\n' "$(wc -l <"$FAKE_DIR/kubectl.log")" "$EPOCHREALTIME" >>"$FAKE_DIR/drive-job.log"
    else
      # Every other create is the runner pod's (apply_manifest runner.yaml create -f -), kept as
      # an apply's render is kept in applied.yaml.
      printf '%s\n---\n' "$input" >>"$FAKE_DIR/created.yaml"
    fi
    ;;
  apply)
    # FAKE_APPLY_FAIL=NAME: an apply of manifests/NAME (its first line is `# NAME: ...`) fails with
    # the first line left in FAKE_DIR/apply-errors, which it uses up.
    input=$(cat)
    if [ -n "${FAKE_APPLY_FAIL:-}" ] && [[ $input == "# $FAKE_APPLY_FAIL:"* ]] && [ -s "$FAKE_DIR/apply-errors" ]; then
      head -n1 "$FAKE_DIR/apply-errors" >&2
      sed -i 1d "$FAKE_DIR/apply-errors"
      exit 1
    fi
    printf '%s\n' "$input" >>"$FAKE_DIR/applied.yaml"
    printf -- '---\n' >>"$FAKE_DIR/applied.yaml"
    ;;
  delete)
    # The drive's Job, by the run's and the role's labels: its pod goes with it, and drive-job.log
    # holds "delete LINE SECONDS" as it holds the create.
    if [[ $sel == *,dispatch-loadtest/role=drive ]]; then
      rm -f "$FAKE_DIR/pods.role.drive.json"
      printf 'delete %s %s\n' "$(wc -l <"$FAKE_DIR/kubectl.log")" "$EPOCHREALTIME" >>"$FAKE_DIR/drive-job.log"
      exit 0
    fi
    if [[ $sel == *,dispatch-loadtest/role=dispatch ]]; then
      printf 'delete-dispatch %s\n' "$(wc -l <"$FAKE_DIR/kubectl.log")" >>"$FAKE_DIR/dispatch-delete.log"
      exit 0
    fi
    run=${sel#dispatch-loadtest/run=}
    if [ -f "$FAKE_DIR/lock.json" ] && [ "$(jq -r .data.run "$FAKE_DIR/lock.json")" = "$run" ]; then
      rm -f "$FAKE_DIR/lock.json"
    fi
    ;;
  exec)
    # FAKE_EXEC_ERRORS=FILE: an exec fails with FILE's first line, which it uses up.
    if [ -n "${FAKE_EXEC_ERRORS:-}" ] && [ -s "$FAKE_EXEC_ERRORS" ]; then
      head -n1 "$FAKE_EXEC_ERRORS" >&2
      sed -i 1d "$FAKE_EXEC_ERRORS"
      exit 1
    fi
    # FAKE_RUNNER_EXEC_FAIL=FILE: once FILE exists, every exec into the runner pod fails the way
    # kubectl answers an exec into a pod that has gone -- the reads of a job's .rc and .log and
    # the kill by its recorded pid alike, so nothing of that pod can be read or killed any more.
    if [ -n "${FAKE_RUNNER_EXEC_FAIL:-}" ] && [ -f "$FAKE_RUNNER_EXEC_FAIL" ] && [[ " $* " == *" exec runner "* ]]; then
      echo 'error: cannot exec into a container in a completed pod; current phase is Failed' >&2
      exit 1
    fi
    # The drive's pod, drive-x7k2p: its sampling stream gives one block of the drive's container
    # (memory.max 8Gi) and then stays open; every other exec runs here as it would there, with each
    # /work of its arguments mapped to FAKE_DIR/drive/work, which the fake cp fills. So the start
    # runs cluster.sh's own script on its standard input, and the job it starts is the run's fake
    # loadgen open-docs, whose pid, log and exit status files are the ones cluster.sh then reads and
    # signals.
    drive_re=' exec (-i )?(drive-[a-z0-9]+) -c '
    if [[ " $* " =~ $drive_re ]]; then
      if [ ! -f "$FAKE_DIR/pods.role.drive.json" ]; then
        echo "Error from server (NotFound): pods \"${BASH_REMATCH[2]}\" not found" >&2
        exit 1
      fi
      case $c in
        "sh -c while :; do"*)
          printf 'usage_usec 2000000\nthrottled_usec 0\ncpu_max 400000 100000\nmemory_current 1073741824\ninactive_file 4096\nmemory_max 8589934592\nend\n'
          if [ -z "${FAKE_SAMPLE:-}" ]; then
            while [ -d "$FAKE_DIR" ]; do
              read -r -t 1 || :
            done <>"$FAKE_DIR/sample-hold"
          fi
          exit 0
          ;;
        *"kill -TERM"*)
          [ ! -f "$FAKE_DIR/clock" ] || cat -- "$FAKE_DIR/clock" >"$FAKE_DIR/drive-term-at"
          ;;
      esac
      mkdir -p "$FAKE_DIR/drive/work"
      "${cmd[@]//\/work/$FAKE_DIR/drive/work}"
      exit $?
    fi
    case $c in
      "sh -c while :; do"*)
        if [ -n "${FAKE_EXEC_FAIL:-}" ]; then
          echo 'error: unable to upgrade connection: container not found ("envoy-dispatch")' >&2
          exit 1
        elif [ -n "${FAKE_SAMPLE:-}" ]; then
          printf 'usage_usec 123456\nthrottled_usec 0\ncpu_max 1600000 100000\nmemory_current 1048576\ninactive_file 4096\nmemory_max 34359738368\nend\n'
        else
          # Keep the idle exec stream open on a read/write FIFO without a child.
          # sample_role_once sends TERM to this PID when parse_samples stops reading.
          while [ -d "$FAKE_DIR" ]; do
            read -r -t 1 || :
          done <>"$FAKE_DIR/sample-hold"
        fi
        ;;
      # A runner job's start (runner_start). One started with the copy's credentials (-c) runs the
      # runner's own script here, on the fake runner's /work with this call's standard input, so
      # the script itself writes the credentials and its job's EXIT trap removes them; the job it
      # starts is credential_reader, in place of the loadgen command the start line names.
      # FAKE_RUNNER_EXEC_FAIL_AT_START: the pod goes away once the job runs in it, so the start is
      # the last exec of the runner that answers, and a step has nothing left but its wait.
      "sh -c name="*)
        printf '%s\n' "${cmd[*]:4}" >>"$FAKE_DIR/runner-starts"
        if [[ ${cmd[2]} == *'read -r v'* ]]; then
          mkdir -p "$FAKE_DIR/runner/work"
          # The directory the start claims is in its script (runner_start -c DIR), and it is the
          # one the job's -…-file flags name.
          [[ ${cmd[2]} =~ secrets=\'(/work/secrets/[A-Za-z0-9._-]+)\' ]] || { echo "fake kubectl exec: a start given credentials names no directory: $c" >&2; exit 1; }
          claimed=${BASH_REMATCH[1]}
          flags_name_dir "$claimed" "${cmd[@]:5}" || exit 1
          sh -c "${cmd[2]//\/work/$FAKE_DIR/runner/work}" sh "${cmd[4]}" \
            sh -c "$credential_reader" sh "${cmd[4]}" "$FAKE_DIR/runner$claimed" "$FAKE_DIR/runner-credentials" || exit $?
        fi
        [ -z "${FAKE_RUNNER_EXEC_FAIL_AT_START:-}" ] || : >"$FAKE_RUNNER_EXEC_FAIL"
        ;;
      # replay_checksum: the runner's own script too, with credential_reader and then the checksum
      # line standing in for loadgen replay-checksum.
      'sh -c secrets=$1; '*)
        if [ "${cmd[5]:-} ${cmd[6]:-}" != "/work/loadgen replay-checksum" ]; then
          echo "fake kubectl exec: unexpected command given the copy's credentials: $c" >&2
          exit 1
        fi
        flags_name_dir "${cmd[4]}" "${cmd[@]:5}" || exit 1
        mkdir -p "$FAKE_DIR/runner/work"
        sh -c "${cmd[2]//\/work/$FAKE_DIR/runner/work}" sh "$FAKE_DIR/runner${cmd[4]}" \
          sh -c "$credential_reader"' && echo "{\"issues\": 1047, \"md5\": \"fakemd5\"}"' \
          sh replay-checksum "$FAKE_DIR/runner${cmd[4]}" "$FAKE_DIR/runner-credentials"
        exit $?
        ;;
      # The job a stop names (runner_stop, runner_wait's bound, typing_stop) and, in a file of
      # its own so that every exact check of runner-stops keeps reading one job name per line,
      # the job a SIGKILL names (runner_wait past its grace).
      # FAKE_RUNNER_EXEC_FAIL_AT_STOP: the pod goes away with that signal, so the stop is the
      # last exec of the runner that answers (the TERM left this pod, and nothing after it does).
      # FAKE_RUNNER_EXEC_FAIL_AT_KILL: the same at the SIGKILL alone -- the TERM is answered and
      # the job ignores it (FAKE_RC_UNTIL_KILL), the SIGKILL reaches the job, and no exec of the
      # runner answers after it, so the exit status that SIGKILL makes the job record is one no
      # read can ever bring back.
      "sh -c pid="*)
        printf '%s\n' "${cmd[4]}" >>"$FAKE_DIR/runner-stops"
        if [[ ${cmd[2]} == *"kill -KILL"* ]]; then
          printf '%s\n' "${cmd[4]}" >>"$FAKE_DIR/runner-kills"
          [ -z "${FAKE_RUNNER_EXEC_FAIL_AT_KILL:-}" ] || : >"$FAKE_RUNNER_EXEC_FAIL"
        fi
        [ -z "${FAKE_RUNNER_EXEC_FAIL_AT_STOP:-}" ] || : >"$FAKE_RUNNER_EXEC_FAIL"
        ;;
      # replay-prepare: the dump streamed into the Postgres pod, its sha256 there, the restore.
      'sh -c cat >"$1" sh '*) cat >"$FAKE_DIR/pod-dump" ;;
      "sha256sum "*) sha256sum "$FAKE_DIR/pod-dump" ;;
      pg_restore*) printf '%s\n' "$c" >>"$FAKE_DIR/restores" ;;
      "rm -f /var/lib/postgresql/copy/replay-seed.dump") ;;
      # runner_has: the runner's file (FAKE_DIR/runner, which cp fills) when it passes the test.
      'sh -c test "$1" "$2" && sha256sum "$2" sh '*)
        f=$FAKE_DIR/runner${cmd[5]}
        test "${cmd[4]}" "$f" && sha256sum "$f" || exit 1
        ;;
      # A step's directory and copy-meta file, removed from the runner once copied back, and the
      # same with heap.txt left behind when that file alone did not come back.
      # FAKE_HEAP_KEEP_REMOVE_FAIL: that second removal fails, so every file of the step stays.
      "rm -rf /work/steps/"*) ;;
      'sh -c rm -f "/work/meta/'*)
        if [ -n "${FAKE_HEAP_KEEP_REMOVE_FAIL:-}" ]; then
          echo 'error: unable to upgrade connection: container not found ("runner")' >&2
          exit 1
        fi
        printf '%s\n' "${cmd[4]}" >>"$FAKE_DIR/runner-heap-kept"
        ;;
      # Browser typing: the step's document list removed from the runner when typing stops. No
      # call writes a credential of the copy there, so a token write would reach the catch-all
      # below and fail the call.
      "rm -f /work/typing/"*) ;;
      # A replay step: the runner's directories, the bundle copied in and verified there.
      "sh -c rm -rf /work/bundle"*) ;;
      "tar -C /work -xf -") cat >/dev/null ;;
      "/work/loadgen replay-verify-bundle "*) echo '{"files": 28}' ;;
      # check_dispatch_identity: the listener's answer to Dispatch's send marked with a role no
      # claim can name, which is the 400 naming the role, or FAKE_IDENTITY_ANSWER's (its body and
      # status, as IDENTITY_PROBE_SCRIPT prints them). The status EXIT is a send that did not run:
      # its body goes to standard error as kubectl's or curl's words, and the call exits 7. The
      # container the call names goes into identity-probes, and the fake clock's second, where a
      # test made FAKE_DIR/clock, into identity-probe-times.
      'sh -c printf "Authorization: Bearer %s\n" "$(cat "$ENVOY_ACCOUNT_TOKEN_FILE")" |'*)
        printf '%s\n' "$ctr" >>"$FAKE_DIR/identity-probes"
        [ ! -f "$FAKE_DIR/clock" ] || cat -- "$FAKE_DIR/clock" >>"$FAKE_DIR/identity-probe-times"
        # FAKE_DIR/identity-answers: answers used up first, one a line, "STATUS BODY".
        if [ -s "$FAKE_DIR/identity-answers" ]; then
          first=$(head -n1 "$FAKE_DIR/identity-answers")
          sed -i 1d "$FAKE_DIR/identity-answers"
          answer_status=${first%% *} answer_body=${first#* }
        elif [ -n "${FAKE_IDENTITY_ANSWER:-}" ]; then
          answer_status=${FAKE_IDENTITY_ANSWER##*$'\n'} answer_body=${FAKE_IDENTITY_ANSWER%$'\n'*}
        else
          answer_status=400 answer_body='{"error":"role \"-identity-probe\" is no role a claim can name","expected":["role"]}'
        fi
        if [ "$answer_status" = EXIT ]; then
          printf '%s\n' "$answer_body" >&2
          exit 7
        fi
        printf '%s\n%s' "$answer_body" "$answer_status"
        ;;
      *"/healthz")
        echo '{"ok":true,"nats":true,"schema_version":121}'
        # FAKE_QUIET: two good reads of an idle Dispatch, 40 s apart, after any quiet check's start.
        if [ -n "${FAKE_QUIET:-}" ] && [ -f "$FAKE_DIR/lock.json" ]; then
          for at in 2099-01-01T00:00:00.000000Z 2099-01-01T00:00:40.000000Z; do
            printf '{"at":"%s","role":"dispatch","pod":"dispatch-5d9c","container":"envoy-dispatch","usage_usec":5000000,"throttled_usec":0,"cpu_max":"1600000 100000","memory_current":1048576,"inactive_file":0,"memory_max":"34359738368","error":""}\n' \
              "$at" >>"$LOADTEST_CLUSTER_ROOT/$(jq -r .data.run "$FAKE_DIR/lock.json")/cgroup.jsonl"
          done
        fi
        ;;
      "nats --server nats://nats.$FAKE_NS.svc:4222 stream info "*" --json") echo '{"config":{"num_replicas":3}}' ;;
      "nats --server nats://nats.$FAKE_NS.svc:4222 stream ls --names") echo ENVOY_NOTIFICATIONS ;;
      "nats --server nats://nats.$FAKE_NS.svc:4222 kv ls --names") echo interests ;;
      "nats --server nats://nats.$FAKE_NS.svc:4222 "*) ;;
      # replay-prepare's move of an older seed's id map out of the schema loadtest. With
      # FAKE_REPLAY_OLD_IDS the restored seed holds loadtest.replay_ids and loadtest.replay_anchors
      # and no public.loadtest_replay_ids until the move has run (replay-ids-move.sql, its
      # statements, one line a run), and the move leaves no schema loadtest. Above the catch-all of
      # public.loadtest_replay_ids below, which the first read names too.
      *"to_regclass('loadtest.replay_ids') is not null and to_regclass('public.loadtest_replay_ids') is null"*)
        if [ -n "${FAKE_REPLAY_OLD_IDS:-}" ] && [ ! -f "$FAKE_DIR/replay-ids-move.sql" ]; then echo t; else echo f; fi
        ;;
      *"alter table loadtest.replay_ids set schema public"*) printf '%s\n' "${cmd[-1]}" >>"$FAKE_DIR/replay-ids-move.sql" ;;
      *"to_regnamespace('loadtest') is null"*) if [ -f "$FAKE_DIR/replay-ids-move.sql" ]; then echo t; else echo f; fi ;;
      *"public.loadtest_replay_ids"*) cat "$FAKE_DIR/replay-ids" ;;
      *"datname = 'dispatch_seed'"*) if [ -f "$FAKE_DIR/seeded" ]; then echo 1; else echo 0; fi ;;
      *"rename to dispatch_seed"*) : >"$FAKE_DIR/seeded" ;;
      *"datname = 'dispatch_replay'"*) if [ -f "$FAKE_DIR/replay-template" ]; then echo 1; else echo 0; fi ;;
      *"rename to dispatch_replay"*) : >"$FAKE_DIR/replay-template" ;;
      *"drop database if exists dispatch_replay"*) rm -f "$FAKE_DIR/replay-template" ;;
      *"to_regclass('pg_catalog.pg_stat_checkpointer')"*) echo f ;;
      *pg_stat_bgwriter*) echo '{"at": "2026-10-28T12:00:00+00:00", "bgwriter": {"buffers_clean": 0, "maxwritten_clean": 0}}' ;;
      *"select version()"*) echo 'PostgreSQL 18.6 (fake)' ;;
      *"show all"*) echo 'max_connections|800|Sets the maximum number of concurrent connections.' ;;
      *"max(version)"*) echo 121 ;;
      # The seed's counts: every key of common.sh's SEED_COUNTS_SQL (FAKE_DIR/seed-counts.sql) is
      # answered only for exactly that query, so a cluster.sh that counts less than stack.sh does
      # writes a seed.meta.json that lacks those counts; any other json_build_object read gets the
      # short object.
      *json_build_object*)
        if [ "${cmd[-1]}" = "$(<"$FAKE_DIR/seed-counts.sql")" ]; then
          echo '{"projects": 4, "issues": 1000, "comments": 2000, "artifacts": 300, "artifact_versions": 900, "ref_targets": 20, "ref_target_versions": 60, "ref_sources": 5, "artifact_refs": 40, "events": 8000}'
        else
          echo '{"projects": 4, "issues": 1000}'
        fi
        ;;
      # The stored-order evidence export: each table's CSV (a quoted field holding a line break and
      # quotes, so a record is not a line), doc_checkpoints with no row and failing for
      # 22222222-..., the issue's events, version 7's markdown as base64, and from a template
      # database (dispatch_seed or dispatch_replay) one doc_updates row and no row of the others.
      *"-d dispatch_"*"\\copy (select * from doc_updates "*) printf 'artifact_id,version,update\nfake,1,\\x01\n' ;;
      *"-d dispatch_"*"\\copy (select * from "*) printf 'artifact_id\n' ;;
      *"\\copy (select * from doc_checkpoints where artifact_id = '22222222-"*)
        echo 'ERROR:  canceling statement due to statement timeout' >&2
        exit 1
        ;;
      *"\\copy (select * from doc_checkpoints "*) printf 'artifact_id,ceiling,state\n' ;;
      *"\\copy (select * from artifacts "*) printf 'id,name\nfake,"a ""quoted""\nname"\n' ;;
      *"\\copy (select * from artifact_versions "*) printf 'number,markdown\n1,"# One\n\nbody"\n7,"# Seven ""x"""\n' ;;
      *"\\copy (select * from doc_updates "*) printf 'version,update\n1,\\x01\n2,\\x02\n3,\\x03\n' ;;
      *"\\copy (select * from doc_snapshots "*) printf 'artifact_id,name,version,state\nfake,main,3,\\x03\n' ;;
      *"\\copy (select e.* from events e "*) printf 'id,issue_key,seq,type,payload\n1,LGA-1,1,doc.updated,"{""a"":\n1}"\n2,LGA-1,2,doc.updated,{}\n' ;;
      *"encode(convert_to(markdown, 'UTF8'), 'base64')"*"number = 7 "*) printf '# Seven "x"\n\nbody\n' | base64 ;;
      # replay-prepare's migration 20261111210103 repair checks and statement.
      *"column_name = 'default_assignee'"*) [ -z "${FAKE_REPLAY_NULL_DEFAULT:-}" ] || echo 1 ;;
      *"select string_agg(key, ', ' order by key) from projects where default_assignee is null"*)
        [ -z "${FAKE_REPLAY_NULL_DEFAULT:-}" ] || [ -f "$FAKE_DIR/default-assignee-repaired" ] || echo LINUX
        ;;
      *"update projects set default_assignee = (select lower(email) from people order by email limit 1) where default_assignee is null"*)
        printf '%s\n' "${cmd[-1]}" >"$FAKE_DIR/default-assignee-repair.sql"
        : >"$FAKE_DIR/default-assignee-repaired"
        ;;
      *"select lower(email) from people order by email limit 1"*)
        [ -z "${FAKE_REPLAY_NULL_DEFAULT:-}" ] || [ "$FAKE_REPLAY_NULL_DEFAULT" = EMPTY ] || printf '%s\n' "$FAKE_REPLAY_NULL_DEFAULT"
        ;;
      psql*) ;;
      *cpuinfo*) printf 'model name\t: Fake CPU @ 2.00GHz\n' ;;
      # Dispatch's container keeps its 16-core limit; Postgres's reads FAKE_DIR/cpu.max.
      "cat /sys/fs/cgroup/cpu.max") if [ "$ctr" = envoy-dispatch ]; then echo '1600000 100000'; else cat "$FAKE_DIR/cpu.max"; fi ;;
      # The Postgres data volume (pg_disk). FAKE_PG_DF_SEQ names a file of `size used avail`
      # lines, one per read, the last repeated; with none, a 100Gi volume a tenth used.
      # FAKE_PG_DF_DELAY=S: this read takes a while -- it leaves FAKE_DIR/pg-df-started behind
      # and answers once the test has written FAKE_DIR/pg-df-go, or S seconds have passed. It
      # waits in 0.05 s naps, which the fake sleep hands to the real one whatever
      # FAKE_FAST_SLEEP shortens, so a signal sent once the marker is there lands while the
      # caller is inside this exec, with every other sleep of its loop still fast.
      "df -B1 --output=size,used,avail /var/lib/postgresql/copy")
        if [ -n "${FAKE_PG_DF_DELAY:-}" ]; then
          : >"$FAKE_DIR/pg-df-started"
          df_until=$((EPOCHSECONDS + FAKE_PG_DF_DELAY))
          until [ -f "$FAKE_DIR/pg-df-go" ] || ((EPOCHSECONDS >= df_until)); do sleep 0.05; done
        fi
        df_line='107374182400 10737418240 96636764160'
        if [ -n "${FAKE_PG_DF_SEQ:-}" ] && [ -s "$FAKE_PG_DF_SEQ" ]; then
          df_line=$(head -n1 "$FAKE_PG_DF_SEQ")
          [ "$(wc -l <"$FAKE_PG_DF_SEQ")" -le 1 ] || sed -i 1d "$FAKE_PG_DF_SEQ"
        fi
        printf '%s %s %s\n%s\n' 1B-blocks Used Avail "$df_line"
        ;;
      # browsertype's exit status (FAKE_TYPING_RC, default 0) and its peer lines: with exit 1, a
      # third peer that failed to connect.
      "cat /work/logs/typing-"*.rc) echo "${FAKE_TYPING_RC:-0}" ;;
      "cat /work/logs/typing-"*.log)
        printf 'artifact=a peer=0 sent=40 skipped=1 errors=0 error=""\nartifact=a peer=1 sent=38 skipped=0 errors=0 error=""\n'
        [ "${FAKE_TYPING_RC:-0}" = 0 ] || printf 'artifact=b peer=0 sent=0 skipped=0 errors=1 error="websocket: bad handshake"\n'
        ;;
      "cat /work/logs/"*.rc)
        # FAKE_RC_UNTIL_STOP: the job has no exit status until something stops it (the disk
        # watcher), as a job that still runs has none. At most 200 reads, so a watcher that never
        # fires fails the test instead of hanging it.
        if [ -n "${FAKE_RC_UNTIL_STOP:-}" ] && [ ! -s "$FAKE_DIR/runner-stops" ]; then
          polls=0
          [ ! -f "$FAKE_DIR/rc-polls" ] || polls=$(cat "$FAKE_DIR/rc-polls")
          if [ "$polls" -lt 200 ]; then
            echo $((polls + 1)) >"$FAKE_DIR/rc-polls"
            echo 'cat: /work/logs: No such file or directory' >&2
            exit 1
          fi
        fi
        # FAKE_RC_UNTIL_KILL: the job ignores the SIGTERM, so it records no exit status until a
        # SIGKILL reaches it (runner-kills), which is what the runner's sh wrapper does. The
        # wait polls the file on while the grace it gives the TERM runs out, so the cap here is
        # 2000 reads, again so that a wait that never kills fails the test instead of hanging it.
        if [ -n "${FAKE_RC_UNTIL_KILL:-}" ] && [ ! -s "$FAKE_DIR/runner-kills" ]; then
          polls=0
          [ ! -f "$FAKE_DIR/rc-kill-polls" ] || polls=$(cat "$FAKE_DIR/rc-kill-polls")
          if [ "$polls" -lt 2000 ]; then
            echo $((polls + 1)) >"$FAKE_DIR/rc-kill-polls"
            echo 'cat: /work/logs: No such file or directory' >&2
            exit 1
          fi
        fi
        echo 0
        ;;
      "cat /work/logs/"*) echo 'fake runner log' ;;
      "cat /work/seed.json") echo '{"projects": ["LGA"]}' ;;
      "tar -C /work/steps/"*)
        # Each step's meta.json starts now, so the steps' start order is the order they ran.
        jq --arg start "$(date -u +%Y-%m-%dT%H:%M:%S.%NZ)" '.start = $start' "$FAKE_DIR/stepdir/meta.json" >"$FAKE_DIR/meta.tmp"
        mv "$FAKE_DIR/meta.tmp" "$FAKE_DIR/stepdir/meta.json"
        # FAKE_COPY_BACK_FAIL: the stream is cut mid-file and the exec fails, as the API server's
        # cut of a 1 GB heap.txt once did. meta.json is whole and summary.json is padded with
        # incompressible bytes, so the cut falls inside it.
        if [ -n "${FAKE_COPY_BACK_FAIL:-}" ]; then
          cutdir=$FAKE_DIR/cut-stepdir
          rm -rf "$cutdir" && mkdir -p "$cutdir"
          cp "$FAKE_DIR/stepdir/meta.json" "$cutdir/meta.json"
          { printf '{"config": {"step": "fake"}, "pad": "'; head -c 100000 /dev/urandom | base64 -w0; printf '"}\n'; } >"$cutdir/summary.json"
          tar -C "$cutdir" -czf - ./meta.json ./summary.json | head -c 20000
          echo 'error: unable to upgrade connection: error dialing backend: EOF' >&2
          exit 1
        fi
        # The copy-back streams everything but heap.txt, compressed; heap.txt comes separately.
        tar -C "$FAKE_DIR/stepdir" --exclude=./heap.txt -czf - .
        ;;
      # FAKE_HEAP_EXISTS_FAIL: the read of whether the runner holds heap.txt fails, on an error
      # kube_read does not retry.
      "sh -c if test -f "*)
        if [ -n "${FAKE_HEAP_EXISTS_FAIL:-}" ]; then
          echo 'error: unable to upgrade connection: container not found ("runner")' >&2
          exit 1
        fi
        if [ -f "$FAKE_DIR/stepdir/heap.txt" ]; then echo yes; else echo no; fi
        ;;
      # FAKE_HEAP_COPY_FAIL: the heap.txt stream alone fails (every try), while every other file
      # of the step came back in the stream above.
      "gzip -1 -c /work/steps/"*)
        if [ -n "${FAKE_HEAP_COPY_FAIL:-}" ]; then
          echo 'error: unable to upgrade connection: error dialing backend: EOF' >&2
          exit 1
        fi
        gzip -1 -c "$FAKE_DIR/stepdir/heap.txt"
        ;;
      chmod* | mkdir*) ;;
      # The stored-order check: the runner's own script, on the fake runner's /work (where cp put
      # the fake envoy-dispatch), with this call's standard input and its exit status.
      "sh -c IFS= read -r DATABASE_URL;"*)
        sh -c "${cmd[2]//\/work\//$FAKE_DIR/runner/work/}" "${cmd[@]:3}"
        exit $?
        ;;
      *)
        echo "fake kubectl exec: unexpected command: $c" >&2
        exit 1
        ;;
    esac
    ;;
  logs) echo 'fake log line' ;;
  cp)
    # A copy into the runner lands under FAKE_DIR/runner, where runner_has reads it, and one into
    # the drive's pod under FAKE_DIR/drive, where that pod's execs run.
    case $5 in
      drive-*:*) dst=$FAKE_DIR/drive${5#*:} ;;
      *) dst=$FAKE_DIR/runner${5#runner:} ;;
    esac
    mkdir -p "${dst%/*}" && cp "$4" "$dst"
    ;;
  rollout)
    if [ -n "${FAKE_REPLAY_NULL_DEFAULT:-}" ] && [[ " $* " == *" rollout status deployment/dispatch "* ]] && [ ! -f "$FAKE_DIR/default-assignee-repaired" ]; then
      echo 'error: timed out waiting for the condition' >&2
      exit 1
    fi
    ;;
  scale | wait | patch) ;;
  *)
    echo "fake kubectl: unexpected call: $*" >&2
    exit 1
    ;;
esac
exit 0
EOF

cat >"$bin/gh" <<'EOF'
#!/usr/bin/env bash
# The fake gh: the production repository's two files and each commit's first parent.
printf '%s\n' "$*" >>"$FAKE_DIR/gh.log"
case $* in
  *contents/dispatch/main.go*) printf 'const (\n\tdatabaseVersion = "POSTGRES_%s"\n)\n' "${FAKE_PROD_MAJOR:-18}" ;;
  *contents/dispatch/Pulumi.prod.yaml*) printf 'config:\n  example:listenerImage: ghcr.io/cybermonklabs/legion/envoy@sha256:%064d\n' 1 ;;
  "api repos/cybermonklabs/legion/commits/"*)
    c=${2##*/}
    awk -v c="$c" '$1 == c { print $2 }' "$FAKE_DIR/parents"
    ;;
  *)
    echo "fake gh: unexpected call: $*" >&2
    exit 1
    ;;
esac
EOF

cat >"$bin/curl" <<'EOF'
#!/usr/bin/env bash
# The fake curl: a registry manifest read answers 200 with a digest, or 404 for a ref listed in
# FAKE_DIR/missing-refs; a token read answers a token; a Dispatch artifact version download (-o
# OUT) writes FAKE_DIR/parts/<slug>, after it reads the bearer header from its standard input; the
# metadata server's project id answers example-project to a read that sends Metadata-Flavor:
# Google (FAKE_METADATA_FAIL: it cannot be reached, curl's exit 7).
printf '%s\n' "$*" >>"$FAKE_DIR/curl.log"
url=${*: -1}
case $url in
  */token\?*) echo '{"token": "anonymous"}' ;;
  */api/v1/issues/*/artifacts/*/versions/*)
    cat >/dev/null
    out="" prev=""
    for a in "$@"; do
      [ "$prev" = -o ] && out=$a
      prev=$a
    done
    slug=${url#*/artifacts/}
    cp "$FAKE_DIR/parts/${slug%%/versions/*}" "$out" || exit 22
    ;;
  */manifests/*)
    ref=${url##*/manifests/}
    if grep -qxF -- "$ref" "$FAKE_DIR/missing-refs" 2>/dev/null; then
      printf 'HTTP/2 404 \r\n\r\n'
    elif [[ $ref == sha256:* ]]; then
      printf 'HTTP/2 200 \r\ndocker-content-digest: %s\r\n\r\n' "$ref"
    else
      printf 'HTTP/2 200 \r\ndocker-content-digest: sha256:%s\r\n\r\n' "$(printf '%s' "$url" | sha256sum | cut -c1-64)"
    fi
    ;;
  http://metadata.google.internal/computeMetadata/v1/project/project-id)
    [[ " $* " == *" -H Metadata-Flavor: Google "* ]] || {
      echo "fake curl: a metadata server read without Metadata-Flavor: Google: $*" >&2
      exit 22
    }
    [ -z "${FAKE_METADATA_FAIL:-}" ] || exit 7
    echo example-project
    ;;
  *)
    echo "fake curl: unexpected call: $*" >&2
    exit 22
    ;;
esac
EOF

cat >"$bin/go" <<'EOF'
#!/usr/bin/env bash
# The fake go: `go build -o PATH ./loadtest` writes a fake loadgen to PATH, `go build ... -o PATH
# ./cmd/dispatch`, in a directory that holds cmd/dispatch/storedorder.go, a fake envoy-dispatch,
# with GOWORK and CGO_ENABLED recorded in FAKE_DIR/go-dispatch.log, the tree's storedorder.go files
# in FAKE_DIR/go-dispatch-tree.log and its cmd/dispatch/subcommands.go copied to
# FAKE_DIR/go-subcommands.go (or, with FAKE_DISPATCH_BUILD_ERROR set, go's errors and exit 1), and
# `go build ... -o PATH ./loadtest/browsertype`, in a directory that holds loadtest/browsertype, a
# fake browsertype, recorded so in FAKE_DIR/go-browsertype.log.
printf '%s\n' "$*" >>"$FAKE_DIR/go.log"
out=""
prev=""
for a in "$@"; do
  [ "$prev" = -o ] && out=$a
  prev=$a
done
[ "${1:-}" = build ] && [ -n "$out" ] || {
  echo "fake go: unexpected call: $*" >&2
  exit 1
}
if [ "${*: -1}" = ./loadtest/browsertype ]; then
  [ -d loadtest/browsertype ] || {
    echo "fake go: $PWD holds no loadtest/browsertype" >&2
    exit 1
  }
  printf 'GOWORK=%s CGO_ENABLED=%s go %s\n' "${GOWORK:-}" "${CGO_ENABLED:-}" "$*" >>"$FAKE_DIR/go-browsertype.log"
  # Its -help lists -protect and -person, as INFRA-707's driver of commit 67ac05a4 does;
  # FAKE_BT_NO_PROTECT=1 builds one without -protect, as the driver before that fix, and
  # FAKE_BT_NO_PERSON=1 one without -person, as the driver before it connected as people.
  if [ -n "${FAKE_BT_NO_PROTECT:-}" ]; then
    printf '#!/usr/bin/env bash\n[ "$1" = -help ] && { echo "  -peers int"; exit 0; }\necho "fake browsertype: $*"\n' >"$out"
  elif [ -n "${FAKE_BT_NO_PERSON:-}" ]; then
    printf '#!/usr/bin/env bash\n[ "$1" = -help ] && { echo "  -protect value"; exit 0; }\necho "fake browsertype: $*"\n' >"$out"
  else
    printf '#!/usr/bin/env bash\n[ "$1" = -help ] && { echo "  -protect value"; echo "  -person string"; exit 0; }\necho "fake browsertype: $*"\n' >"$out"
  fi
  chmod +x "$out"
  exit 0
fi
if [ "${*: -1}" = ./cmd/dispatch ]; then
  [ -f cmd/dispatch/storedorder.go ] || {
    echo "fake go: $PWD holds no cmd/dispatch/storedorder.go" >&2
    exit 1
  }
  if [ -n "${FAKE_DISPATCH_BUILD_ERROR:-}" ]; then
    printf '%s\n' '# github.com/sjawhar/envoy/cmd/dispatch' 'cmd/dispatch/storedorder.go:42:9: undefined: docs.CheckStoredOrder' \
      'cmd/dispatch/storedorder.go:57:2: undefined: docs.StoredOrderReport' >&2
    exit 1
  fi
  printf 'GOWORK=%s CGO_ENABLED=%s go %s\n' "${GOWORK:-}" "${CGO_ENABLED:-}" "$*" >>"$FAKE_DIR/go-dispatch.log"
  find . -name storedorder.go | sort >"$FAKE_DIR/go-dispatch-tree.log"
  rm -f -- "$FAKE_DIR/go-subcommands.go"
  [ ! -f cmd/dispatch/subcommands.go ] || cp cmd/dispatch/subcommands.go "$FAKE_DIR/go-subcommands.go"
  cat >"$out" <<'DISPATCH'
#!/usr/bin/env bash
# The fake envoy-dispatch: stored-order records its arguments and DATABASE_URL, then answers as
# FAKE_STORED_ORDER says: clean (the default), mismatch or nosummary.
printf 'args %s\nDATABASE_URL %s\n' "$*" "${DATABASE_URL:-}" >>"$FAKE_DIR/stored-order.log"
case ${FAKE_STORED_ORDER:-clean} in
  clean)
    echo 'stored-order: 11111111-1111-4111-8111-111111111111 base=4 updates_checked=9 updates_skipped=3 versions_checked=2 versions_skipped=1 mismatches=0'
    echo 'stored-order: 22222222-2222-4222-8222-222222222222 base=0 updates_checked=5 updates_skipped=0 versions_checked=1 versions_skipped=0 mismatches=0'
    echo 'stored-order: documents=2 clean=2 mismatched=0 refused=0 failed=0'
    ;;
  mismatch)
    echo 'stored-order: 11111111-1111-4111-8111-111111111111 base=4 updates_checked=9 updates_skipped=3 versions_checked=2 versions_skipped=1 mismatches=2'
    echo 'stored-order: 11111111-1111-4111-8111-111111111111 class update=9 stored=false expected=true'
    echo 'stored-order: 11111111-1111-4111-8111-111111111111 version number=7 doc_update_version=9 stored_md5=0cc175b9c0f1b6a831c399e269772661 stored_length=12 fold_md5=92eb5ffee6ae2fec3ad71c777531578f fold_length=13'
    echo 'stored-order: 22222222-2222-4222-8222-222222222222 base=0 updates_checked=0 updates_skipped=0 versions_checked=0 versions_skipped=0 mismatches=0 refused="no stored class"'
    echo 'stored-order: 33333333-3333-4333-8333-333333333333 base=1 updates_checked=2 updates_skipped=0 versions_checked=1 versions_skipped=0 mismatches=0'
    echo 'stored-order: documents=3 clean=1 mismatched=1 refused=1 failed=0'
    exit 1
    ;;
  nosummary)
    echo 'stored-order: open database: failed to connect: connection refused' >&2
    exit 1
    ;;
esac
DISPATCH
  chmod +x "$out"
  exit 0
fi
cat >"$out" <<'LOADGEN'
#!/usr/bin/env bash
# up's check that loadgen mints (loadgen_mints): oidc-mint -h prints the usage loadgen's own does,
# or, with FAKE_LOADGEN_NO_MINT, the refusal of a loadgen from before oidc-mint. It goes into
# mint-help.log alone, so loadgen.log keeps one line per run of a subcommand.
if [ "$*" = "oidc-mint -h" ]; then
  printf '%s\n' "$*" >>"$FAKE_DIR/mint-help.log"
  if [ -n "${FAKE_LOADGEN_NO_MINT:-}" ]; then
    printf 'loadgen: unknown command "oidc-mint"\n' >&2
    exit 2
  fi
  echo 'usage: loadgen oidc-mint -issuer <url> -audience <aud> -lifetime <duration> -sub <subject>=<file> [-sub <subject>=<file>]...' >&2
  exit 0
fi
printf '%s\n' "$*" >>"$FAKE_DIR/loadgen.log"
if [ "${FAKE_LOADGEN_FAIL:-}" = "$1" ]; then
  echo "fake loadgen: $1 failed" >&2
  exit 1
fi
out="" prev=""
for a in "$@"; do
  [ "$prev" = -out ] && out=$a
  prev=$a
done
case $1 in
  # The fake plan-docs: the seed's spec documents, each with the planned versions
  # FAKE_PLAN_VERSIONS names (whitespace-separated, in the seed's order; 100 for the rest), most
  # versions first, the first -top of them; with -json the objects, else one artifact id per line.
  plan-docs)
    seed="" top=20 json=false prev=""
    for a in "$@"; do
      case $prev in
        -seed) seed=$a ;;
        -top) top=$a ;;
      esac
      [ "$a" != -json ] || json=true
      prev=$a
    done
    jq -r --argjson top "$top" --argjson json "$json" --arg counts "${FAKE_PLAN_VERSIONS:-}" '
      ($counts | split(" ") | map(select(. != "") | tonumber)) as $c
      | [.issues[] | .artifact_id] | to_entries
      | map(($c[.key] // 100) as $v | {artifact: .value, edits: ($v - ($v / 3 | floor)), uploads: ($v / 3 | floor), versions: $v})
      | sort_by(-.versions, .artifact) | .[:$top]
      | if $json then tojson else map(.artifact) | .[] end' "$seed"
    ;;
  series-sessions) echo 400 ;;
  replay-unpack)
    # The bundle: its meta, and FAKE_DIR/bundle-fixture's files (state.json, window.jsonl) when the
    # test wrote them.
    mkdir -p "$out"
    echo '{"project": "FAKE"}' >"$out/bundle.meta.json"
    [ ! -d "$FAKE_DIR/bundle-fixture" ] || cp "$FAKE_DIR/bundle-fixture"/* "$out/"
    ;;
  replay-verify-bundle) echo '{"bundle_meta_sha256": "feed", "files": 1}' ;;
  tables) [ -z "$out" ] || echo '# Load test tables' >"$out" ;;
  curves)
    # refine.txt is the first fixture FAKE_DIR/refine.<n> left, which this call uses up; else empty.
    mkdir -p "$out"
    echo '# Scaling curves' >"$out/CURVES.md"
    echo '# Knees' >"$out/KNEES.md"
    : >"$out/refine.txt"
    for f in "$FAKE_DIR"/refine.[0-9]*; do
      [ -f "$f" ] || break
      mv "$f" "$out/refine.txt"
      break
    done
    ;;
  codepaths) echo '# Code paths' >"$out/CODEPATHS.md" ;;
  # The fake oidc-mint: for each -sub <subject>=<file>, a token of the shape loadgen's own writes
  # (three dot-joined segments), or FAKE_MINT_TOKEN's, written to that file by printf, a builtin, so
  # the token is in no argument the jq stand-in could record in part path. It then prints the
  # key id and point (43 base64url characters each).
  oidc-mint)
    prev=""
    for a in "$@"; do
      [ "$prev" != -sub ] || printf '%s' "${FAKE_MINT_TOKEN-fake-jose-header.fake-mint-claims.fake-mint-signature}" >"${a#*=}"
      prev=$a
    done
    printf '{"kid":"%s","x":"%s","y":"%s"}\n' "$(printf 'K%.0s' {1..43})" "$(printf 'X%.0s' {1..43})" "$(printf 'Y%.0s' {1..43})"
    ;;
  # The fake drive, loadgen open-docs as the drive's pod runs it (the fake kubectl maps that pod's
  # /work to FAKE_DIR/drive/work): it records how its token reached it (the file's mode, its
  # directory's mode and its content) in FAKE_DIR/drive-credentials, prints the holding line (not
  # with FAKE_DRIVE_NO_HOLD), writes open-docs.json into -out from the -mix file's rows, -multiple
  # times, each socket of a row one caller, and exits FAKE_DRIVE_RC (default 0). FAKE_DRIVE_HOLD:
  # it holds until a SIGTERM, recorded in FAKE_DIR/drive-term; FAKE_DRIVE_SAMPLED=FILE: it holds
  # until FILE holds a good sample. Either hold lasts 60 s at most, so a drive nothing ends fails
  # the test rather than hanging it.
  open-docs)
    mix="" token_file="" multiple=1 prev=""
    for a in "$@"; do
      case $prev in
        -mix) mix=$a ;;
        -token-file) token_file=$a ;;
        -multiple) multiple=$a ;;
      esac
      prev=$a
    done
    mkdir -p "$out"
    dir_mode=$(stat -c %a "${token_file%/*}")
    case $dir_mode in ????) dir_mode=${dir_mode#?} ;; esac
    printf '%s %s %s\n' "$(stat -c %a "$token_file")" "$dir_mode" "$(cat "$token_file")" >>"$FAKE_DIR/drive-credentials"
    docs=$(jq -c --argjson m "$multiple" '[range($m) as $c | .rows | to_entries[]
      | {id: "doc-\($c)-\(.key)", row: .key, target_bytes: .value.bytes, stored_bytes: .value.bytes, sockets: .value.sockets}]' "$mix")
    echo "open-docs: seeding $(jq length <<<"$docs") documents" >&2
    [ -n "${FAKE_DRIVE_NO_HOLD:-}" ] ||
      printf 'open-docs: holding %s documents, %s sockets\n' "$(jq length <<<"$docs")" "$(jq 'map(.sockets) | add' <<<"$docs")"
    termed=""
    trap 'termed=1' TERM
    for ((naps = 0; naps < 1200; naps++)); do
      if [ -n "${FAKE_DRIVE_HOLD:-}" ]; then
        [ -z "$termed" ] || break
      elif [ -n "${FAKE_DRIVE_SAMPLED:-}" ]; then
        ! grep -qF '"error":""' "$FAKE_DRIVE_SAMPLED" 2>/dev/null || break
      else
        break
      fi
      sleep 0.05
    done
    [ -z "$termed" ] || : >"$FAKE_DIR/drive-term"
    now=$(date -u +%Y-%m-%dT%H:%M:%S.000000Z)
    jq -n --argjson docs "$docs" --argjson m "$multiple" --arg mix "$mix" --arg now "$now" '{multiple: $m, mix_file: $mix,
      warmup_s: 300, duration_s: 3600, person_prefix: "opendocs", started: $now, holding_at: $now, ended: $now, documents: $docs,
      sockets: [$docs[] as $d | range($d.sockets) as $k | {doc: $d.id, caller: "opendocs-\($d.id)-\($k)", process: "dispatch-5d9c", opened: $now, closed: $now}]}' \
      >"$out/open-docs.json"
    exit "${FAKE_DRIVE_RC:-0}"
    ;;
  # The fake open-docs-series: series.json in -out, its target the -drive report's documents, its
  # window -from and -to (else fixed times), two readings of the drive's documents, and one Dispatch
  # process whose peak is 2 GiB of its 32 GiB limit.
  open-docs-series)
    drive="" from=2026-12-02T10:05:00Z to=2026-12-02T11:05:00Z prev=""
    for a in "$@"; do
      case $prev in
        -drive) drive=$a ;;
        -from) from=$a ;;
        -to) to=$a ;;
      esac
      prev=$a
    done
    jq --arg from "$from" --arg to "$to" '(.documents | length) as $t | {schema: 1, kind: "run", source: "cloud-logging",
      cadence_s: {memory: 15, documents: 15}, target: $t, measured: {from: $from, to: $to},
      drive: {caller_prefix: .person_prefix, seeded_at: .started, started: .started, warmup_s: .warmup_s, duration_s: .duration_s,
        sockets: (.sockets | length), lines_missing: 0},
      documents: [{at: $from, all: ($t + 2), drive: $t}, {at: $to, all: ($t + 1), drive: ($t - 1)}],
      processes: [{name: "dispatch-5d9c", first: $from, last: $to, ended: "running",
        readings: [{at: $from, working_set: 1073741824, limit: 34359738368}, {at: $to, working_set: 2147483648, limit: 34359738368}]}]}' \
      "$drive" >"$out/series.json"
    ;;
  # The fake open-docs-judge: its lines on stdout and in -out's judge.txt, and its verdict in
  # open-docs-judge.json; with FAKE_JUDGE_RC=1 a miss, which exits 1 naming it, as the judge does.
  open-docs-judge)
    verdict=pass
    [ "${FAKE_JUDGE_RC:-0}" != 1 ] || verdict=fail
    lines=$(printf '%s\n' "documents: the drive's documents: lowest 69 of the target 70 — $verdict" \
      'dispatch-5d9c: peak 2147483648 of 34359738368 (6.25%) at 2026-12-02T11:05:00Z' "verdict: ${verdict^^}")
    printf '%s\n' "$lines"
    if [ -n "$out" ]; then
      printf '%s\n' "$lines" >"$out/judge.txt"
      jq -n --arg v "$verdict" '{verdict: $v, clauses: []}' >"$out/open-docs-judge.json"
    fi
    if [ "$verdict" = fail ]; then
      echo 'loadgen: open-docs-judge: 1 clause failed' >&2
      exit 1
    fi
    ;;
  # The fake cgroup-merge: the roles of the samples file it is given, which are the roles the real
  # one judges, a line "STEP ROLE ..." in FAKE_DIR/cgroup-merge-roles.log.
  cgroup-merge)
    printf '%s %s\n' "${2##*/}" "$(jq -r '.role // empty' "$3" 2>/dev/null | sort -u | tr '\n' ' ')" >>"$FAKE_DIR/cgroup-merge-roles.log"
    ;;
esac
exit 0
LOADGEN
chmod +x "$out"
EOF

cat >"$bin/git" <<'EOF'
#!/usr/bin/env bash
# The fake git: the git store holds a commit SHA when FAKE_DIR/git-trees/SHA lists its tree's files,
# and its tree holds each listed file and each directory above one, each file empty unless
# FAKE_DIR/git-files/SHA/<path> holds its content; `cat-file -p SHA:PATH` prints a file, and
# `archive SHA PATH...` writes a tar of those files under the PATHs.
printf '%s\n' "$*" >>"$FAKE_DIR/git.log"
[ "${1:-}" != -C ] || shift 2
case ${1:-} in
  cat-file)
    obj=$3
    case $2:$obj in
      -e:*'^{commit}') [ -f "$FAKE_DIR/git-trees/${obj%'^{commit}'}" ] ;;
      -e:*:*)
        tree=$FAKE_DIR/git-trees/${obj%%:*} path=${obj#*:}
        [ -f "$tree" ] && { grep -qxF -- "$path" "$tree" || awk -v p="$path/" 'index($0, p) == 1 { f = 1 } END { exit !f }' "$tree"; }
        ;;
      -p:*:*)
        tree=$FAKE_DIR/git-trees/${obj%%:*} path=${obj#*:}
        [ -f "$tree" ] && grep -qxF -- "$path" "$tree" || {
          echo "fatal: path '$path' does not exist in '${obj%%:*}'" >&2
          exit 128
        }
        content=$FAKE_DIR/git-files/${obj%%:*}/$path
        [ ! -f "$content" ] || cat -- "$content"
        ;;
      *) exit 1 ;;
    esac
    ;;
  archive)
    [ -f "$FAKE_DIR/git-trees/$2" ] || {
      echo "fatal: not a valid object name $2" >&2
      exit 128
    }
    d=$(mktemp -d)
    while read -r p; do
      mkdir -p "$d/${p%/*}" && : >"$d/$p"
      [ ! -f "$FAKE_DIR/git-files/$2/$p" ] || cp -- "$FAKE_DIR/git-files/$2/$p" "$d/$p"
    done <"$FAKE_DIR/git-trees/$2"
    tar -C "$d" -cf - "${@:3}"
    rc=$?
    rm -rf "$d"
    exit "$rc"
    ;;
  *)
    echo "fake git: unexpected call: $*" >&2
    exit 1
    ;;
esac
EOF

cat >"$bin/uv" <<'EOF'
#!/usr/bin/env bash
# The fake uv: zstd_compress's `uv run ... python3 -c ...` passes its input through.
cat
EOF

cat >"$bin/dispatch" <<'EOF'
#!/usr/bin/env bash
printf '%s\n' "$*" >>"$FAKE_DIR/dispatch.log"
EOF

cat >"$bin/hostname" <<'EOF'
#!/usr/bin/env bash
echo test-worker-0
EOF

# The fake sleep: apply_manifest's 3 s wait between tries, and a wait of any of FAKE_FAST_SLEEP's
# seconds (space-separated: kube_read's 5 s, the daemons' 60 s, runner_wait's 15 s and the disk
# watcher's 30 s, where a test sets them), are recorded and return at once; every other sleep (the
# daemons' loops, their start waits) is the real one. FAKE_DIR/clock, where a test makes it, is a
# fake epoch second that each recorded wait moves forward by its seconds: a cluster.sh whose now()
# or timer_now() the test replaced reads its bound on it, so a bound of minutes costs the test no
# real second.
#
# FAKE_SLEEP_GATE=FILE holds the caller's Nth nap of FAKE_SLEEP_GATE_SECONDS (default 60) and
# every later nap of that length until FILE exists. FAKE_SLEEP_GATE_FROM gives N (default 1).
# Only that caller's records of that length in naps.log count, including the nap just recorded.
# A nap past the gate follows the rules above. A daemon removes its own pidfile
# when it stops, and with FAKE_FAST_SLEEP's fast periods it stops as soon as the last command of
# its run has ended -- before the case that ran that command reads the pidfile, or after, as the
# box schedules them. A command run with the gate leaves its daemons in their first period, alive
# and with their pidfiles, until the case has read their pids and made FILE. A step run with the
# gate on 15 s leaves its runner_wait in a nap the same way. The wait is in real 0.05 s naps, and
# it ends too once FAKE_DIR is gone, so a daemon the suite's cleanup missed does not wait for ever.
#
# FAKE_SLEEP_HOLD=SECONDS: a sleep of SECONDS that comes once sleep.log already records one holds
# until a signal ends it, as the TERM a disk watcher takes ends the nap it is in, or until FAKE_DIR
# is gone. So the first such sleep is the fast one FAKE_FAST_SLEEP makes it, and the next naps
# until the case sends its signal, however long a loaded box takes to send it.
#
# Every call, fast or real, of any length, is also a line "CALLER SECONDS" in naps.log. CALLER is
# the pid of the shell that napped, so naps_by can count that shell's naps of every length. The
# two disk watcher stop cases use their own caller pids to add "CALLER check WHAT" lines.
cat >"$bin/sleep" <<EOF
#!/usr/bin/env bash
[ -z "\${FAKE_DIR:-}" ] || [ ! -d "\$FAKE_DIR" ] || printf '%s %s\n' "\$PPID" "\$*" >>"\$FAKE_DIR/naps.log"
if [ "\$*" = "\${FAKE_SLEEP_GATE_SECONDS:-60}" ] && [ -n "\${FAKE_SLEEP_GATE:-}" ]; then
  gate_from=\${FAKE_SLEEP_GATE_FROM:-1}
  if [ "\$gate_from" -eq 1 ] ||
    { gate_naps=\$(grep -xcF -- "\$PPID \$*" "\$FAKE_DIR/naps.log" 2>/dev/null) && [ "\$gate_naps" -ge "\$gate_from" ]; }; then
    until [ -e "\$FAKE_SLEEP_GATE" ] || [ ! -d "\$FAKE_DIR" ]; do $real_sleep 0.05; done
  fi
fi
if [ "\$*" = "\${FAKE_SLEEP_HOLD:-}" ] && grep -qxF -- "\$*" "\$FAKE_DIR/sleep.log" 2>/dev/null; then
  while [ -d "\$FAKE_DIR" ]; do $real_sleep 0.05; done
  exit 0
fi
if [ "\$*" = 3 ] || [[ " \${FAKE_FAST_SLEEP:-none} " == *" \$* "* ]]; then
  printf '%s\n' "\$*" >>"\$FAKE_DIR/sleep.log"
  # One writer at a time (flock), and each new second published whole by a rename, so a wait that
  # reads the clock while another process's wait moves it never reads it empty or half written,
  # and two waits that move it at once lose neither's seconds.
  if [ -f "\$FAKE_DIR/clock" ] && [[ \$* =~ ^[0-9]+\$ ]]; then
    {
      flock 9
      printf '%s\n' "\$((\$(<"\$FAKE_DIR/clock") + \$*))" >"\$FAKE_DIR/clock.\$\$"
      mv -f -- "\$FAKE_DIR/clock.\$\$" "\$FAKE_DIR/clock"
    } 9>>"\$FAKE_DIR/clock.lock"
  fi
  exit 0
fi
exec $real_sleep "\$@"
EOF

# The jq stand-in is on PATH only during part path and case (ff) in waits. It records arguments in
# jq-argv.log, one call a line, then runs the real jq. In path, no_credential_in_args reads that log
# as it reads kubectl.log, since any pod user can read arguments in /proc/<pid>/cmdline.
# Case (ff) uses the stand-in to hold each daemon before it writes its pidfile.
#
# FAKE_DAEMON_START_NAPS=N holds a daemon's start, as a loaded machine does: the first jq call of a
# `cluster.sh _heartbeat` or `_sampler` on its run's state.json, which use_run makes before the
# daemon writes its pidfile, waits until the shell that started the daemon (the waiter, the first
# process above the daemon that is not the daemon) has taken N more naps through the fake sleep,
# of any length (naps.log), as start_daemon naps while it waits; or until that shell is gone, as
# a start_daemon that gave up is. Each held start is a line "NAME RUN_DIR" in daemon-start-holds,
# and its end a line "NAME RUN_DIR NAPS" in daemon-start-releases, NAPS the naps the waiter took
# meanwhile or "gone". The hold polls in real 0.01 s naps, and it ends too once FAKE_DIR is gone.
real_jq=$(PATH=$real_path command -v jq)
cat >"$tmp/jq-stand-in" <<EOF
#!/usr/bin/env bash
[ -z "\${FAKE_DIR:-}" ] || [ ! -d "\$FAKE_DIR" ] || printf '%s\n' "\$*" >>"\$FAKE_DIR/jq-argv.log"
if [ -n "\${FAKE_DAEMON_START_NAPS:-}" ] && [[ \${!#} == */state.json ]]; then
  case \$(tr '\0' ' ' <"/proc/\$PPID/cmdline" 2>/dev/null) in
    *" _heartbeat --namespace "*) held=heartbeat ;;
    *" _sampler --namespace "*) held=sampler ;;
    *) held="" ;;
  esac
  run_dir=\${!#}
  run_dir=\${run_dir%/state.json}
  if [ -n "\$held" ] && [ ! -e "\$run_dir/\$held.pid" ] && ! grep -qxF -- "\$held \$run_dir" "\$FAKE_DIR/daemon-start-holds" 2>/dev/null; then
    printf '%s %s\n' "\$held" "\$run_dir" >>"\$FAKE_DIR/daemon-start-holds"
    # The waiter: up from jq's parent past every process that runs the daemon's command line (the
    # daemon, and a subshell of it where the call is a command substitution).
    waiter=\$PPID
    while tr '\0' ' ' <"/proc/\$waiter/cmdline" 2>/dev/null | grep -q -- " _\$held --namespace "; do
      stat=\$(<"/proc/\$waiter/stat")
      read -r _ waiter _ <<<"\${stat##*) }"
    done
    naps() { awk -v p="\$waiter" '\$1 == p { n++ } END { print n + 0 }' "\$FAKE_DIR/naps.log" 2>/dev/null || echo 0; }
    from=\$(naps)
    released=gone
    while [ -d "/proc/\$waiter" ] && [ -d "\$FAKE_DIR" ]; do
      n=\$(naps)
      if ((n >= from + FAKE_DAEMON_START_NAPS)); then released=\$((n - from)); break; fi
      $real_sleep 0.01
    done
    [ ! -d "\$FAKE_DIR" ] || printf '%s %s %s\n' "\$held" "\$run_dir" "\$released" >>"\$FAKE_DIR/daemon-start-releases"
  fi
fi
exec $real_jq "\$@"
EOF
chmod +x "$bin"/* "$tmp/jq-stand-in"

export FAKE_DIR=$fake FAKE_NS=$ns
export LOADTEST_CLUSTER_ROOT=$tmp/root
export POD_UID=00000000-1111-2222-3333-444444444444 LEGION_ISSUE=TEST-1
export PATH="$bin:$PATH"
unset FAKE_EXEC_FAIL FAKE_SAMPLE FAKE_PROD_MAJOR FAKE_LOADGEN_FAIL FAKE_APPLY_FAIL FAKE_QUIET FAKE_STORED_ORDER \
  FAKE_EXEC_ERRORS FAKE_FAST_SLEEP FAKE_TYPING_RC FAKE_DISPATCH_BUILD_ERROR FAKE_COPY_BACK_FAIL \
  FAKE_PG_DF_SEQ FAKE_PG_DF_DELAY FAKE_RC_UNTIL_STOP FAKE_RC_UNTIL_KILL FAKE_HEAP_COPY_FAIL FAKE_HEAP_EXISTS_FAIL FAKE_HEAP_KEEP_REMOVE_FAIL \
  FAKE_LOCK_GET_FAIL FAKE_LOCK_GET_FAIL_TIMES FAKE_LOCK_GET_OK_TIMES FAKE_LOCK_GET_HOLD \
  FAKE_RUNNER_EXEC_FAIL FAKE_RUNNER_EXEC_FAIL_AT_STOP FAKE_RUNNER_EXEC_FAIL_AT_KILL FAKE_RUNNER_EXEC_FAIL_AT_START \
  FAKE_SLEEP_GATE FAKE_SLEEP_GATE_SECONDS FAKE_SLEEP_GATE_FROM FAKE_SLEEP_HOLD \
  FAKE_IDENTITY_ANSWER FAKE_LISTENER_NO_PRINCIPAL FAKE_MINT_TOKEN FAKE_LOADGEN_NO_MINT FAKE_DAEMON_START_NAPS \
  FAKE_DRIVE_HOLD FAKE_DRIVE_SAMPLED FAKE_DRIVE_NO_HOLD FAKE_DRIVE_RC FAKE_JUDGE_RC FAKE_METADATA_FAIL \
  FAKE_DRIVE_POD_WAIT_POLLS FAKE_REPLAY_NULL_DEFAULT
# The session that runs up labels every pod of the copy (hh): none, but where a case sets one, so
# the session that runs this suite labels nothing.
unset OMP_SESSION_ID DISPATCH_SESSION_ID PI_SESSION_ID
export DISPATCH_URL=http://dispatch.invalid DISPATCH_TOKEN_FILE=$fake/token
# The manifest names no issue: the operator does, and replay-prepare refuses without it.
export LOADTEST_REPLAY_ISSUE=INFRA-639
echo fake-token >"$fake/token"
# The seed's counts query, as common.sh holds it: the fake kubectl answers every count only for
# exactly this query, so a cluster.sh seed that asks for less is seen.
(
  # shellcheck source=packages/envoy/loadtest/common.sh
  source "$here/../common.sh"
  printf '%s' "$SEED_COUNTS_SQL"
) >"$fake/seed-counts.sql"

readonly commit_ok=aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa
# The stored-order commits are an INFRA-707 head (commit_so), a Dispatch tree with the
# stored-order command (commit_ok), and one without it (commit_old, as at 9b92ac14).
# The table in commit_old has the opener that the overlay uses as its anchor.
readonly commit_so=eeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee
readonly commit_old=ffffffffffffffffffffffffffffffffffffffff
mkdir -p "$fake/git-trees"
so_files=(packages/envoy/internal/dispatch/docs/storedorder.go packages/envoy/cmd/dispatch/storedorder.go)
so_registry=packages/envoy/cmd/dispatch/subcommands.go
# The table's opener, an entry before the overlay's place, and INFRA-707's stored-order entry.
so_opener='var subcommands = []subcommand{'
so_census=$'\t{"census", func(ctx context.Context, _ []string, env settingValues, stdout, stderr io.Writer) int {\n\t\treturn census(ctx, env.get("DATABASE_URL"), stdout, stderr)\n\t}},'
so_entry=$'\t{"stored-order", func(ctx context.Context, args []string, env settingValues, stdout, _ io.Writer) int {\n\t\treturn storedOrder(ctx, args, env.get("DATABASE_URL"), stdout)\n\t}},'
# fake_tree SHA SUBCOMMANDS PATH...: the fake git store's commit SHA, whose tree holds go.mod,
# cmd/dispatch/main.go, the subcommand table (content SUBCOMMANDS) and each PATH.
fake_tree() {
  local sha=$1 table=$2
  shift 2
  printf '%s\n' packages/envoy/go.mod packages/envoy/cmd/dispatch/main.go "$so_registry" "$@" >"$fake/git-trees/$sha"
  mkdir -p "$fake/git-files/$sha/${so_registry%/*}"
  printf 'package main\n\n%s\n' "$table" >"$fake/git-files/$sha/$so_registry"
}
fake_tree "$commit_so" "$(printf '%s\n' "$so_opener" "$so_census" "$so_entry" '}')" "${so_files[@]}"
fake_tree "$commit_ok" "$(printf '%s\n' "$so_opener" "$so_census" "$so_entry" '}')" "${so_files[@]}"
fake_tree "$commit_old" "$(printf '%s\n' "$so_opener" "$so_census" '}')"
# The browsertype commit, whose tree has loadtest/browsertype (commit_so's has none).
readonly commit_bt=abababababababababababababababababababab
printf '%s\n' packages/envoy/go.mod packages/envoy/cmd/dispatch/main.go packages/envoy/loadtest/browsertype/main.go >"$fake/git-trees/$commit_bt"
jq -n '{window_start: "2026-10-28T10:00:00Z", window_end: "2026-10-28T10:01:00Z"}' >"$fake/stepdir/meta.json"
echo '{"config": {"step": "fake"}}' >"$fake/stepdir/summary.json"
printf 'heap profile: fake\n# runtime.MemStats\n# HeapInuse = 1\n' >"$fake/stepdir/heap.txt"

# The replay's fixture: two bundle parts and one seed dump part, served by the fake curl by slug.
mkdir -p "$fake/parts"
for slug in fake-replay-tar-zst-part00 fake-replay-tar-zst-part01 fake-seed-dump-part00; do
  head -c 3000 /dev/urandom >"$fake/parts/$slug"
done

# part_entry FILE SLUG: a manifest part entry for FAKE_DIR/parts/SLUG.
part_entry() {
  jq -n --arg f "$1" --arg s "$2" --arg sha "$(sha256sum <"$fake/parts/$2" | cut -d' ' -f1)" --argjson b "$(stat -c %s "$fake/parts/$2")" \
    '{file: $f, slug: $s, version: 1, bytes: $b, sha256: $sha}'
}

# write_manifest OUT [CHECK]: a schema 1 replay manifest of the fixture's parts whose seed (at
# migration 121, the fake Postgres's) has the seed check CHECK (default: passed, both counts 0).
write_manifest() {
  local check=${2:-'{"passed": true, "version_size_mismatches": 0, "anchors_outside_logged_block": 0}'}
  jq -n --argjson b0 "$(part_entry fake-replay.tar.zst.part00 fake-replay-tar-zst-part00)" \
    --argjson b1 "$(part_entry fake-replay.tar.zst.part01 fake-replay-tar-zst-part01)" \
    --argjson s0 "$(part_entry fake-seed.dump.part00 fake-seed-dump-part00)" \
    --arg tar "$(cat "$fake/parts/fake-replay-tar-zst-part00" "$fake/parts/fake-replay-tar-zst-part01" | sha256sum | cut -d' ' -f1)" \
    --arg dump "$(sha256sum <"$fake/parts/fake-seed-dump-part00" | cut -d' ' -f1)" --argjson check "$check" \
    '{schema: 1, project: "FAKE", window: {from: "2026-10-26T22:55:00Z", to: "2026-10-26T23:34:00Z"},
      bundle: {tar_zst_sha256: $tar, parts: [$b0, $b1]},
      seed: {dump_sha256: $dump, migration: 121, check: $check, parts: [$s0]}}' >"$1"
}
readonly seeded=$fake/replay-seeded.json
write_manifest "$seeded"
jq '.seed = null' "$seeded" >"$fake/replay-null.json"

# write_pods [DISPATCH_RESTARTS [DISPATCH_REASON]]: the full list and its role-filtered replies.
write_pods() {
  local role roles
  local filter='if $role == "" then . else .items |= map(select(.metadata.labels["dispatch-loadtest/role"] == $role)) end'
  jq -n --argjson r "${1:-0}" --arg reason "${2:-}" '
    def c($name): {name: $name, restartCount: 0, lastState: {}};
    def pod($name; $role; $containers): {metadata: {name: $name, labels: {"dispatch-loadtest/role": $role}},
      spec: {nodeName: "node-1", containers: [$containers[] | {name, image: "example.io/x@sha256:00", resources: {}}]},
      status: {phase: "Running", containerStatuses: $containers}};
    {items: [
      pod("dispatch-5d9c"; "dispatch"; [{name: "envoy-dispatch", restartCount: $r,
        lastState: (if $reason == "" then {} else {terminated: {reason: $reason}} end)}, c("pprof")]),
      pod("postgres-0"; "postgres"; [c("postgres")]),
      pod("nats-0"; "nats"; [c("nats"), c("reloader")]),
      pod("nats-1"; "nats"; [c("nats"), c("reloader")]),
      pod("nats-2"; "nats"; [c("nats"), c("reloader")]),
      pod("nats-box-7f6d"; "nats-box"; [c("nats-box")]),
      pod("listener-6b8f"; "listener"; [c("envoy-listener")]),
      pod("runner"; "runner"; [c("runner")])]}' >"$fake/pods.json"
  roles=$(jq -r '[.items[].metadata.labels["dispatch-loadtest/role"]] | unique[]' "$fake/pods.json")
  while IFS= read -r role; do
    jq --arg role "$role" "$filter" "$fake/pods.json" >"$fake/pods.role.$role.json"
  done <<<"$roles"
  # Underscores are outside the fake kubectl's role-selector alphabet.
  jq --arg role '__missing__' "$filter" "$fake/pods.json" >"$fake/pods-empty.json"
}

reset_fake() {
  rm -f -- "$fake/lock.json" "$fake/applied.yaml" "$fake/created.yaml" "$fake/kubectl.log" "$fake/kubectl-calls.log" "$fake/jq-argv.log" "$fake/seeded" "$fake/runner-starts" "$fake/runner-credentials" "$fake/dispatch.log" "$fake/loadgen.log" "$fake"/refine.[0-9]* \
    "$fake/runner-stops" "$fake/runner-kills" "$fake/rc-polls" "$fake/rc-kill-polls" "$fake/df-seq" "$fake/runner-heap-kept" "$fake/lock-get-fails" "$fake/lock-get-oks" \
    "$fake/sleep.log" "$fake/apply-errors" "$fake/replay-template" "$fake/restores" "$fake/pod-dump" \
    "$fake/stored-order.log" "$fake/go-dispatch.log" "$fake/go-browsertype.log" "$fake/git.log" \
    "$fake/go-dispatch-tree.log" "$fake/go-subcommands.go" "$fake/runner-exec-fail" "$fake/pg-df-started" "$fake/pg-df-go" "$fake/lock-get-started" "$fake/lock-get-go" \
    "$fake/identity-probes" "$fake/identity-probe-times" "$fake/identity-answers" "$fake/mint-help.log" "$fake/clock" \
    "$fake/naps.log" "$fake/daemon-start-holds" "$fake/daemon-start-releases" \
    "$fake/drive-job.log" "$fake/drive-credentials" "$fake/drive-term" "$fake/drive-term-at" "$fake/drive-pod-wait-polls" \
    "$fake/pods.role.drive.json" "$fake/cgroup-merge-roles.log" \
    "$fake/default-assignee-repaired" "$fake/default-assignee-repair.sql" "$fake/dispatch-delete.log" "$fake/replay-ids-move.sql"
  rm -rf -- "$fake/runner" "$fake/bundle-fixture" "$fake/drive"
  write_pods
  echo '1600000 100000' >"$fake/cpu.max"
}

# run_cluster ARGS: cluster.sh ARGS, its output in $tmp/out and its status in RC.
run_cluster() {
  set +e
  bash "$cluster" "$@" >"$tmp/out" 2>&1
  RC=$?
  set -e
}

# run_cluster_fake_clock ARGS: run_cluster ARGS with cluster.sh's now() on a fake clock:
# FAKE_DIR/clock, which starts at clock_start and moves only by the fake sleep's waits. A bound the
# command reads by now() then costs a test no real second, and a time it measures from now() is
# the one the test set up, however long a loaded machine takes to run the command.
readonly clock_start=1800000000
cat >"$tmp/cluster-fake-clock.sh" <<EOF
source "$cluster"
now() { printf %s "\$(<"\$FAKE_DIR/clock")"; }
main "\$@"
EOF
run_cluster_fake_clock() {
  printf '%s\n' "$clock_start" >"$fake/clock"
  set +e
  bash "$tmp/cluster-fake-clock.sh" "$@" >"$tmp/out" 2>&1
  RC=$?
  set -e
}

# no_create: no kubectl call so far created or applied anything.
no_create() {
  ! grep -qE "^-n $ns (create|apply) " "$fake/kubectl.log" 2>/dev/null
}

# own_calls_mark: a mark for own_calls_since, the number of calls in kubectl-calls.log now.
own_calls_mark() { wc -l <"$fake/kubectl-calls.log" 2>/dev/null || echo 0; }

# own_calls_since MARK: the kubectl calls made since MARK (own_calls_mark) by this test's own
# session, one per line: the commands it runs (run_cluster, or a sourced helper) share its session,
# and the run's daemons, each a session of its own (setsid), are left out, so a heartbeat patch or
# a sampler exec that lands meanwhile is never read as the command's own call.
own_calls_since() {
  local sid
  sid=$(sed -E 's/^.*\) //' "/proc/$$/stat" | cut -d' ' -f4)
  awk -F '\t' -v from="$1" -v g="$sid" 'NR > from && $1 == g { sub(/^[^\t]*\t/, ""); print }' \
    "$fake/kubectl-calls.log" 2>/dev/null || true
}

# logged_steps PREFIX: the step names, in argument order, of the last loadgen call that started
# with PREFIX.
logged_steps() {
  local words=() w names=()
  read -ra words < <(grep -- "^$1 " "$fake/loadgen.log" | tail -n1)
  for w in "${words[@]}"; do
    if [[ $w == */steps/* ]]; then names+=("${w##*/}"); fi
  done
  printf '%s\n' "${names[*]}"
}

up_args=(--namespace "$ns" --storage-class premium-rwo --pg-major 18 --production-repo example/deploy)
# Two sessions, of the 36-character shape a session id has: the one that runs up in (e) and (hh),
# and another one, which no pod of that run may carry.
readonly session_id=0198c3a2-7d4e-7b61-9f0a-5c2e8d4b1a37 other_session=0198c3a2-0000-7000-8000-000000000000

# pod_sessions [FILE...]: one line for each pod the manifests in FILE (or the standard input) make
# -- each Deployment's and StatefulSet's pod template (spec.template.metadata.labels) and each bare
# Pod (metadata.labels) -- "<kind>/<name> <value>": the theorem.dev/omp-session label's value as
# the YAML holds it, or "-" where the pod carries none. Documents end at `---` and at a file's end;
# each key's path comes from its indentation, and a block scalar's lines are skipped.
pod_sessions() {
  awk '
    function flush() {
      if (kind == "Deployment" || kind == "StatefulSet" || kind == "Pod") print kind "/" name, (value == "" ? "-" : value)
      kind = name = value = ""
      n = 0
      block = -1
    }
    BEGIN { block = -1 }
    FNR == 1 { flush() }
    /^---$/ { flush(); next }
    /^[[:space:]]*(#.*)?$/ { next }
    {
      indent = match($0, /[^ ]/) - 1
      if (block >= 0) {
        if (indent > block) next
        block = -1
      }
      line = substr($0, indent + 1)
      if (line ~ /^- /) {
        while (n > 0 && (ind[n] > indent || (ind[n] == indent && key[n] == "-"))) n--
        n++; ind[n] = indent; key[n] = "-"
        indent += 2
        line = substr(line, 3)
      }
      if (!match(line, /^[^ :#][^:]*:( |$)/)) next
      k = substr(line, 1, RLENGTH)
      sub(/: ?$/, "", k)
      v = substr(line, RLENGTH + 1)
      while (n > 0 && ind[n] >= indent) n--
      n++; ind[n] = indent; key[n] = k
      path = key[1]
      for (i = 2; i <= n; i++) path = path "/" key[i]
      if (path == "kind") kind = v
      else if (path == "metadata/name") name = v
      else if (path == (kind == "Pod" ? "" : "spec/template/") "metadata/labels/theorem.dev/omp-session") value = v
      if (v ~ /^[|>][-+0-9]*$/) block = indent
    }
    END { flush() }' "$@"
}

# pods_with VALUE: pod_sessions' lines, sorted, for the seven pods of the copy, each with VALUE.
pods_with() {
  local pod
  for pod in Deployment/dispatch Deployment/listener Deployment/nats-box Deployment/oidc-issuer Pod/runner StatefulSet/nats StatefulSet/postgres; do
    printf '%s %s\n' "$pod" "$1"
  done
}

# checker_refused WHAT: up's refusal of WHAT left nothing: no kubectl create or apply, no lock, no
# envoy-dispatch built, and no checker scratch directory.
checker_refused() {
  no_create || fail "up created something before refusing $1"
  [ ! -f "$fake/lock.json" ] || fail "up took the lock before refusing $1"
  [ ! -s "$fake/go-dispatch.log" ] || fail "up built envoy-dispatch before refusing $1"
  [ -z "$(find "$LOADTEST_CLUSTER_ROOT" -maxdepth 1 -name '.checker.*' 2>/dev/null)" ] || fail "up left the checker's scratch directory after refusing $1"
}

# A 150Gi volume, as the fake df reports it: a tenth used or 10% free.
readonly pg_size=161061273600 pg_used_low=16106127360 pg_used_high=144955146240
readonly pg_free_low=144955146240 pg_free_high=16106127360
# df_seq LINE...: the readings the fake kubectl answers with, in order, the last repeated.
df_seq() {
  printf '%s\n' "$@" >"$fake/df-seq"
  rm -f -- "$fake/rc-polls" "$fake/runner-stops"
}

# write_lock RUN HEARTBEAT [UID]: another run's lock ConfigMap.
write_lock() {
  jq -n --arg run "$1" --arg hb "$2" --arg uid "${3:-99999999-8888-7777-6666-555555555555}" \
    '{metadata: {name: "dispatch-loadtest-lock"}, data: {"holder-pod": "other-worker-3", "holder-uid": $uid,
      issue: "OTHER-9", run: $run, started: $hb, heartbeat: $hb}}' >"$fake/lock.json"
}
readonly other_run=lt-20261028t080000-beef

# session_live SID: each live process (no zombie) of session SID, "pid command line" a line; true
# when there is one. A daemon cluster.sh starts under setsid leads a session of its own, its pid
# the session's id, and every child it starts, its role loops and their kubectl execs among them,
# stays in it.
session_live() {
  local stat line state sid pid found=1
  for stat in /proc/[0-9]*/stat; do
    { read -r line <"$stat"; } 2>/dev/null || continue
    read -r state _ _ sid _ <<<"${line##*) }"
    if [ "$sid" != "$1" ] || [ "$state" = Z ]; then continue; fi
    pid=${stat#/proc/}
    pid=${pid%/stat}
    printf '%s %s\n' "$pid" "$(tr '\0' ' ' <"/proc/$pid/cmdline" 2>/dev/null)"
    found=0
  done
  return "$found"
}

# session_gone SID: no live process of session SID is left, for wait_for, which shows the ones
# left at its last poll.
session_gone() { ! session_live "$1"; }

# copy_credentials: the three credentials of the run in run_dir as a runner job reads them, one a
# line in RUNNER_CREDENTIALS' order and with its file's name: dispatch-token, listener-token,
# pg-url. A run whose state.json lacks one fails here, so no check below compares against nothing.
copy_credentials() {
  local dt lt pw
  dt=$(jq -r '.secrets.dispatch_token // empty' "$run_dir/state.json")
  lt=$(jq -r '.secrets.listener_token // empty' "$run_dir/state.json")
  pw=$(jq -r '.secrets.pg_password // empty' "$run_dir/state.json")
  [ -n "$dt" ] && [ -n "$lt" ] && [ -n "$pw" ] || fail "$run_dir/state.json lacks a credential of the copy"
  printf '%s\n' "dispatch-token $dt" "listener-token $lt" "pg-url postgres://dispatch:$pw@postgres.$ns.svc:5432/dispatch?sslmode=disable"
}

# The run's state must identify the checker built from the dispatch commit, with no overlay
# and with the hash of the binary in run_dir. Keep the record for later comparisons.
assert_dispatch_checker() {
  checker=$(jq -c .stored_order "$run_dir/state.json")
  jq -e --arg c "$commit_ok" --arg s "$(sha256sum <"$run_dir/envoy-dispatch" | cut -d' ' -f1)" \
    '. == {dispatch_commit: $c, built_from: $c, overlay_source: null, overlay_files: [], registration: null, renderer_matches: true, sha256: $s}' \
    <<<"$checker" >/dev/null || fail "$1 does not record the checker built from the dispatch commit and its sha256: $checker"
}

# job_credentials JOB: the runner job JOB read the copy's three credentials from files of mode 600
# in a directory of mode 700 of its own, each holding the copy's own value (credential_reader's
# record), and that directory is gone once the job has ended: the EXIT trap of the runner sh that
# waited on the job removed it. A detached job's removal lands a moment after its start returned.
job_credentials() {
  local job=$1 naps=0 file value creds
  creds=$(copy_credentials)
  while compgen -G "$fake/runner/work/secrets/$job.*" >/dev/null; do
    ((++naps <= 200)) || fail "runner job $job's credentials are still in the runner after it ended: $(ls -ld "$fake/runner/work/secrets/$job".*)"
    sleep 0.05
  done
  while read -r file value; do
    grep -qxF -- "$job $file 600 700 $value" "$fake/runner-credentials" 2>/dev/null ||
      fail "runner job $job read no $file of mode 600, in a directory of mode 700, holding the copy's own value: $(grep "^$job " "$fake/runner-credentials" 2>/dev/null)"
  done <<<"$creds"
}

# evidence_calls OUT: the evidence export's psql calls in the fake kubectl's log (those that set a
# statement_timeout) into OUT, each statement_timeout written as N; fails when one is not 1-600 s.
evidence_calls() {
  grep -F -- "-c set statement_timeout = '" "$fake/kubectl.log" | sed -E "s/statement_timeout = '[0-9]+s'/statement_timeout = 'Ns'/" >"$1"
  grep -oE "statement_timeout = '[0-9]+s'" "$fake/kubectl.log" | tr -dc '0-9\n' | awk '$1 < 1 || $1 > 600 { bad = 1 } END { exit bad }'
}
# psql_call DB: an evidence export's kubectl call up to its first SQL, on database DB.
psql_call() { printf '%s' "-n $ns exec postgres-0 -c postgres -- psql -X -q -U dispatch -d $1 -v ON_ERROR_STOP=1 -c set statement_timeout = 'Ns' -c"; }
# names DIR: the names in DIR, sorted, on one line.
names() { find "$1" -mindepth 1 -printf '%f\n' | LC_ALL=C sort | tr '\n' ' '; }
# line_of PATTERN [first|last]: the line number in kubectl.log of PATTERN's first (or last) match.
line_of() {
  local n
  n=$(grep -nF -- "$1" "$fake/kubectl.log" | cut -d: -f1 | if [ "${2:-first}" = last ]; then tail -n1; else head -n1; fi)
  [ -n "$n" ] || fail "kubectl.log has no '$1'"
  printf '%s\n' "$n"
}

# The replay fixture for browser typing: a bundle state of one issue with four documents and a
# file, its window's events, and public.loadtest_replay_ids's artifact rows. In 0-5m after the state's
# 22:55: doc-1 has 3 agent writes (one at a fractional second, one with a +00:00 offset), doc-2 2
# (and 2 by a person and a settlement, which do not count), doc-3 2 (and 3 more after 5m and one
# before 22:55); doc-4 4 but no replay_ids row; file-1 5 but a file; doc-5 5 but not in the state
# (a document the window creates); and comment events on doc-3, which are no document writes.
readonly typing_l1=10000000-0000-4000-8000-000000000001 typing_l2=10000000-0000-4000-8000-000000000002
readonly typing_l3=10000000-0000-4000-8000-000000000003
# typing_event TYPE ACTOR_KIND CREATED_AT ARTIFACT [NAMED DIFF]: one window.jsonl line.
typing_event() {
  jq -nc --arg t "$1" --arg k "$2" --arg at "$3" --arg a "$4" --argjson named "${5:-false}" --argjson diff "${6:-\"@@ -1 +1 @@\"}" \
    '{id: 1, issue_key: "FAKE-1", artifact_id: $a, project: "FAKE", seq: 1, type: $t, actor: {kind: $k, id: "s-1"}, notify: false,
      created_at: $at, payload: {artifact_id: $a, name: "doc", diff: $diff, version: {named: $named, size: 10}}}'
}
# write_typing_bundle DIR IDS: the fixture's state.json and window.jsonl into DIR, its
# replay_ids rows ("<logged>|<local>", as psql -At prints them) into IDS.
write_typing_bundle() {
  local v=artifact.version t
  mkdir -p "$1"
  jq -n '{project: "FAKE", at: "2026-10-26T22:55:00Z", until: "2026-10-26T23:34:00Z", issues: [{key: "FAKE-1", number: 1, exists: true,
    created_at: "2026-10-01T00:00:00Z", artifacts: ([("doc-1", "doc-2", "doc-3", "doc-4") | {id: ., name: ., slug: ., kind: "doc"}]
      + [{id: "file-1", name: "f", slug: "f", kind: "file"}])}]}' >"$1/state.json"
  {
    typing_event "$v" session 2026-10-26T22:55:10Z doc-1
    typing_event "$v" session 2026-10-26T22:55:20.5Z doc-1
    typing_event "$v" session 2026-10-26T22:56:00+00:00 doc-1
    typing_event "$v" session 2026-10-26T22:57:00Z doc-2
    typing_event "$v" user 2026-10-26T22:57:30Z doc-2
    typing_event "$v" user 2026-10-26T22:57:31Z doc-2
    typing_event "$v" session 2026-10-26T22:58:00Z doc-2
    typing_event "$v" session 2026-10-26T22:59:00Z doc-2 true null
    typing_event "$v" session 2026-10-26T22:54:00Z doc-3
    typing_event "$v" session 2026-10-26T22:56:30Z doc-3
    typing_event "$v" session 2026-10-26T22:59:59.999Z doc-3
    for t in 23:01:00 23:02:00 23:03:00; do typing_event "$v" session "2026-10-26T${t}Z" doc-3; done
    for t in 22:55:01 22:55:02 22:55:03; do typing_event comment.created session "2026-10-26T${t}Z" doc-3; done
    for t in 22:56:01 22:56:02 22:56:03 22:56:04; do typing_event "$v" session "2026-10-26T${t}Z" doc-4; done
    for t in 22:57:01 22:57:02 22:57:03 22:57:04 22:57:05; do typing_event "$v" session "2026-10-26T${t}Z" file-1; done
    for t in 22:58:01 22:58:02 22:58:03 22:58:04 22:58:05; do typing_event "$v" session "2026-10-26T${t}Z" doc-5; done
  } >"$1/window.jsonl"
  printf '%s\n' "doc-1|$typing_l1" "doc-2|$typing_l2" "doc-3|$typing_l3" "doc-5|10000000-0000-4000-8000-000000000005" \
    "file-1|10000000-0000-4000-8000-00000000000f" >"$2"
}

# The daemon and sampler can remove their pidfiles before the last process of their sessions
# ends. Wait for the marker, not the pidfiles, before reading either log.
part_end_check() {
  local label=$1 mark=$2 fake_dir=$3 check_pid=$BASHPID scan=$3/part-processes count
  part_processes_gone term >/dev/null || true
  wait_for "the remaining processes of part $label to end (PIDs at the last poll)" part_processes_gone wait
  if [ -s "$fake_dir/kubectl-no-ns.log" ]; then
    fail "part $label: kubectl was called without -n $ns: $(head -n 5 "$fake_dir/kubectl-no-ns.log")"
  fi
  [ -s "$fake_dir/kubectl-count" ] || fail "part $label: no kubectl call was recorded"
  count=$(wc -c <"$fake_dir/kubectl-count")
  pass "part $label: every kubectl call of the part ($count of them, the daemons' included) carries -n $ns"
}

# all_gone PID...: none of the pids is a live process any more.
all_gone() {
  local pid
  for pid in "$@"; do
    if kill -0 "$pid" 2>/dev/null; then return 1; fi
  done
}

part_refusals() {
# The missing-image refusal reads the first-parent chain past two commits with no image.
readonly commit_none=bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb
readonly commit_parent=cccccccccccccccccccccccccccccccccccccccc
readonly commit_ancestor=dddddddddddddddddddddddddddddddddddddddd
printf '%s %s\n%s %s\n' "$commit_none" "$commit_parent" "$commit_parent" "$commit_ancestor" >"$fake/parents"
printf '%s\n%s\n' "$commit_none" "$commit_parent" >"$fake/missing-refs"
fake_tree "$commit_none" "$(printf '%s\n' "$so_opener" "$so_census" "$so_entry" '}')" "${so_files[@]}"

# The checker refusals also need a tree with no registration anchor, one with no registration
# entry, and a commit that the fake git store does not contain.
readonly commit_noanchor=1111111111111111111111111111111111111111
readonly commit_noentry=2222222222222222222222222222222222222222
readonly commit_unknown=0123456789abcdef0123456789abcdef01234567
fake_tree "$commit_noanchor" "$(printf '%s\n' 'var subcommands = map[string]subcommand{' "$so_census" '}')"
fake_tree "$commit_noentry" "$(printf '%s\n' "$so_opener" "$so_census" '}')" "${so_files[@]}"

# ---- (a) every subcommand refuses a missing --namespace --------------------------------------------

reset_fake
for sub in up seed step series soak db-size redeploy replay-prepare replay collect status down all; do
  run_cluster "$sub"
  ((RC != 0)) || fail "cluster.sh $sub without --namespace exited 0"
  grep -q -- '--namespace is required' "$tmp/out" || fail "cluster.sh $sub without --namespace did not name --namespace"
done
[ ! -s "$fake/kubectl.log" ] || fail "a subcommand without --namespace called kubectl"
pass "every subcommand refuses a missing --namespace before any kubectl call"

# ---- (b) up's refusals -----------------------------------------------------------------------------

reset_fake
run_cluster up "${up_args[@]}" --dispatch-commit 9b92ac1
((RC != 0)) || fail "up accepted a short commit"
grep -q 'not a full 40-hex commit' "$tmp/out" || fail "up's refusal of a short commit does not say why"
no_create || fail "up created something before refusing a short commit"
pass "up refuses a commit that is not 40 hex"

reset_fake
run_cluster up "${up_args[@]}" --dispatch-commit "$commit_none"
((RC != 0)) || fail "up accepted a commit with no image"
grep -q "no image ghcr.io/cybermonklabs/legion/envoy:$commit_none" "$tmp/out" || fail "up's refusal does not name the commit"
grep -q "newest first-parent ancestor on cybermonklabs/legion main that has one is $commit_ancestor" "$tmp/out" ||
  fail "up's refusal does not name the newest first-parent ancestor with an image"
no_create || fail "up created something before refusing a commit with no image"
pass "up refuses a commit with no image, naming its newest first-parent ancestor with one, before creating anything"

reset_fake
run_cluster up --namespace "$ns" --storage-class premium-rwo --pg-major 16 --production-repo example/deploy --dispatch-commit "$commit_ok"
((RC != 0)) || fail "up accepted --pg-major 16"
grep -qF -- "--pg-major '16' is not 18" "$tmp/out" || fail "up's refusal does not name its only supported major"
no_create || fail "up created something before refusing the unsupported Postgres major"
pass "up refuses --pg-major 16 before creating anything"

reset_fake
FAKE_PROD_MAJOR=16 run_cluster up "${up_args[@]}" --dispatch-commit "$commit_ok"
((RC != 0)) || fail "up accepted --pg-major 18 while production runs 16"
grep -q -- '--pg-major 18 differs from production.s Postgres 16' "$tmp/out" || fail "up's refusal does not name both majors"
grep -q 'POSTGRES_16' "$tmp/out" || fail "up's refusal does not name production's databaseVersion"
no_create || fail "up created something before refusing the Postgres major"
pass "up refuses a --pg-major that differs from the production repository's, naming both"

reset_fake
for c in "$commit_unknown||--dispatch-commit $commit_unknown is not a commit in this checkout's git store" \
  "$commit_old||--dispatch-commit $commit_old's tree has no stored-order command (packages/envoy/cmd/dispatch/storedorder.go); give --stored-order-source <commit>" \
  "$commit_ok|--stored-order-source $commit_so|--stored-order-source $commit_so is refused: --dispatch-commit $commit_ok's tree has the stored-order command" \
  "$commit_old|--stored-order-source 9b92ac1|--stored-order-source '9b92ac1' is not a full 40-hex commit sha" \
  "$commit_old|--stored-order-source $commit_unknown|--stored-order-source $commit_unknown is not a commit in this checkout's git store" \
  "$commit_old|--stored-order-source $commit_old|--stored-order-source $commit_old has no packages/envoy/internal/dispatch/docs/storedorder.go, so it lacks INFRA-707's stored-order command" \
  "$commit_old|--stored-order-source $commit_noentry|--stored-order-source $commit_noentry's packages/envoy/cmd/dispatch/subcommands.go holds no single stored-order entry" \
  "$commit_old|--stored-order-source $commit_so --stored-order-checker-commit $commit_so|--stored-order-source and --stored-order-checker-commit exclude each other" \
  "$commit_old|--stored-order-checker-commit 9b92ac1|--stored-order-checker-commit '9b92ac1' is not a full 40-hex commit sha" \
  "$commit_old|--stored-order-checker-commit $commit_old|--stored-order-checker-commit $commit_old is --dispatch-commit itself" \
  "$commit_ok|--stored-order-checker-commit $commit_noanchor|--stored-order-checker-commit $commit_noanchor has no packages/envoy/cmd/dispatch/storedorder.go"; do
  IFS='|' read -r d flags want <<<"$c"
  read -ra flags <<<"$flags"
  run_cluster up "${up_args[@]}" --dispatch-commit "$d" "${flags[@]}"
  ((RC != 0)) || fail "up accepted --dispatch-commit $d ${flags[*]}"
  grep -qF -- "$want" "$tmp/out" || fail "up's refusal of --dispatch-commit $d ${flags[*]} does not say '$want': $(cat "$tmp/out")"
  checker_refused "--dispatch-commit $d ${flags[*]}"
done
pass "up refuses, naming them, before creating anything, stored-order flags it cannot build a checker from: a dispatch commit git lacks, a dispatch tree without the command and no --stored-order-source, a source beside a tree with the command, a source that is not 40 hex, git lacks or lacks INFRA-707's files or entry, and a bad or conflicting --stored-order-checker-commit"

reset_fake
run_cluster up "${up_args[@]}" --dispatch-commit "$commit_noanchor" --stored-order-source "$commit_so"
((RC != 0)) || fail "up accepted an overlay whose dispatch subcommand table has no registration anchor"
grep -qF -- "the overlay: dispatch commit $commit_noanchor's packages/envoy/cmd/dispatch/subcommands.go holds the registration's anchor \`var subcommands = []subcommand{\` on 0 lines, not 1" "$tmp/out" ||
  fail "up's refusal of an overlay without the registration anchor does not name the anchor: $(cat "$tmp/out")"
grep -qF -- "up: the stored-order checker does not build (dispatch commit $commit_noanchor, source commit $commit_so): the overlay:" "$tmp/out" ||
  fail "up's refusal of an overlay without the registration anchor does not name both commits: $(cat "$tmp/out")"
checker_refused "an overlay without the registration anchor"
pass "up refuses an overlay whose dispatch subcommand table lacks the registration anchor, naming the anchor and both commits, before creating anything"

reset_fake
FAKE_DISPATCH_BUILD_ERROR=1 run_cluster up "${up_args[@]}" --dispatch-commit "$commit_old" --stored-order-source "$commit_so"
((RC != 0)) || fail "up accepted a checker that does not compile"
grep -qxF -- "cluster.sh: up: the stored-order checker does not build (dispatch commit $commit_old, source commit $commit_so): cmd/dispatch/storedorder.go:42:9: undefined: docs.CheckStoredOrder" "$tmp/out" ||
  fail "up's refusal of a checker that does not compile does not name both commits and the compiler's first error: $(cat "$tmp/out")"
grep -qF 'cmd/dispatch/storedorder.go:57:2: undefined: docs.StoredOrderReport' "$tmp/out" || fail "up did not show the compiler's whole output"
no_create || fail "up created something before refusing a checker that does not compile"
[ ! -f "$fake/lock.json" ] || fail "up took the lock before refusing a checker that does not compile"
[ -z "$(find "$LOADTEST_CLUSTER_ROOT" -maxdepth 1 -name '.checker.*' 2>/dev/null)" ] || fail "up left the checker's scratch directory after a failed build"
pass "up refuses a checker that does not compile, naming the dispatch commit, the source commit and the compiler's first error, before creating anything"

reset_fake
for c in "abab|--browsertype-commit 'abab' is not a full 40-hex commit sha" \
  "$commit_unknown|--browsertype-commit $commit_unknown is not a commit in this checkout's git store" \
  "$commit_so|--browsertype-commit $commit_so has no packages/envoy/loadtest/browsertype, so it has no browsertype"; do
  run_cluster up "${up_args[@]}" --dispatch-commit "$commit_ok" --browsertype-commit "${c%%|*}"
  ((RC != 0)) || fail "up accepted --browsertype-commit ${c%%|*}"
  grep -qF -- "${c#*|}" "$tmp/out" || fail "up's refusal of --browsertype-commit ${c%%|*} does not say '${c#*|}'"
  no_create || fail "up created something before refusing --browsertype-commit ${c%%|*}"
  [ ! -f "$fake/lock.json" ] || fail "up took the lock before refusing --browsertype-commit ${c%%|*}"
  { [ ! -s "$fake/go-browsertype.log" ] && [ ! -s "$fake/go-dispatch.log" ]; } ||
    fail "up built a binary before refusing --browsertype-commit ${c%%|*}"
done
pass "up refuses a --browsertype-commit that is not 40 hex, that the git store lacks, or whose tree has no loadtest/browsertype, naming it, before creating anything"

# A browsertype whose -help lists no -protect would type into loadgen's revision token: refused
# after its build, before the lock.
reset_fake
FAKE_BT_NO_PROTECT=1 run_cluster up "${up_args[@]}" --dispatch-commit "$commit_ok" --browsertype-commit "$commit_bt"
((RC != 0)) || fail "up accepted a browsertype with no -protect"
grep -qF -- "has no -protect flag" "$tmp/out" || fail "up's refusal of a browsertype without -protect does not say so: $(tail -3 "$tmp/out")"
no_create || fail "up created something before refusing a browsertype without -protect"
[ ! -f "$fake/lock.json" ] || fail "up took the lock before refusing a browsertype without -protect"
pass "up refuses a browsertype with no -protect before the lock, naming the flag"

# A browsertype whose -help lists no -person connects with the copy's agent token, which
# Dispatch's document room no longer admits (sjawhar/legion#2541): refused the same way, after
# its build and before the lock.
reset_fake
FAKE_BT_NO_PERSON=1 run_cluster up "${up_args[@]}" --dispatch-commit "$commit_ok" --browsertype-commit "$commit_bt"
((RC != 0)) || fail "up accepted a browsertype with no -person"
grep -qF -- "has no -person flag" "$tmp/out" || fail "up's refusal of a browsertype without -person does not say so: $(tail -3 "$tmp/out")"
grep -qF -- "67ac05a4" "$tmp/out" || fail "up's refusal of a browsertype without -person names no commit that has the flag: $(tail -3 "$tmp/out")"
no_create || fail "up created something before refusing a browsertype without -person"
[ ! -f "$fake/lock.json" ] || fail "up took the lock before refusing a browsertype without -person"
pass "up refuses a browsertype with no -person before the lock, naming the flag and the commit that has it"

# ---- (b) replay-prepare's refusals ---------------------------------------------------------------------

# The committed manifest's seed is null until INFRA-639 uploads it; a seed check that failed any of
# the three conditions is refused too. Each before any kubectl call, so before any kubectl write.
reset_fake
write_manifest "$fake/replay-unpassed.json" '{"passed": false, "version_size_mismatches": 0, "anchors_outside_logged_block": 0}'
write_manifest "$fake/replay-sizes.json" '{"passed": true, "version_size_mismatches": 2, "anchors_outside_logged_block": 0}'
write_manifest "$fake/replay-anchors.json" '{"passed": true, "version_size_mismatches": 0, "anchors_outside_logged_block": 1}'
for c in "null|seed is null): INFRA-639's seed is not uploaded yet" "unpassed|the seed check failed: check.passed is false" \
  "sizes|the seed check failed: version_size_mismatches is 2" "anchors|the seed check failed: anchors_outside_logged_block is 1"; do
  run_cluster replay-prepare --namespace "$ns" --manifest "$fake/replay-${c%%|*}.json"
  ((RC != 0)) || fail "replay-prepare accepted the manifest replay-${c%%|*}.json"
  grep -qF -- "${c#*|}; refusing before it touches the copy" "$tmp/out" || fail "replay-prepare's refusal of replay-${c%%|*}.json does not say '${c#*|}'"
  [ ! -s "$fake/kubectl.log" ] || fail "replay-prepare called kubectl before refusing replay-${c%%|*}.json: $(cat "$fake/kubectl.log")"
  [ ! -s "$fake/curl.log" ] || ! grep -q /api/v1/ "$fake/curl.log" || fail "replay-prepare downloaded a part before refusing replay-${c%%|*}.json"
done
pass "replay-prepare refuses a null seed and a seed check that failed any of its three conditions, before any kubectl call"

# The manifest names no issue, so the operator's LOADTEST_REPLAY_ISSUE must: without it
# replay-prepare refuses before any kubectl call, as stack.sh replay-get does.
reset_fake
(
  unset LOADTEST_REPLAY_ISSUE
  run_cluster replay-prepare --namespace "$ns" --manifest "$seeded"
  ((RC != 0)) || fail "replay-prepare accepted an unset LOADTEST_REPLAY_ISSUE"
  grep -qF 'LOADTEST_REPLAY_ISSUE is not set' "$tmp/out" ||
    fail "replay-prepare's refusal does not name LOADTEST_REPLAY_ISSUE: $(cat "$tmp/out")"
  [ ! -s "$fake/kubectl.log" ] || fail "replay-prepare called kubectl before refusing an unset LOADTEST_REPLAY_ISSUE: $(cat "$fake/kubectl.log")"
) || exit 1
pass "replay-prepare refuses an unset LOADTEST_REPLAY_ISSUE, which the manifest does not name, before any kubectl call"

reset_fake
# Own the clock: up reads the heartbeat's age by now(), here the fake clock at clock_start, and the
# heartbeat was written 120 s before clock_start, so the age up reports is exactly 120 s however
# long a loaded machine takes between this write and up's read of the lock -- the window the
# wall-clock form left it (120-159 s) was that read's slack.
write_lock "$other_run" "$(date -u -d "@$((clock_start - 120))" +%Y-%m-%dT%H:%M:%SZ)"
run_cluster_fake_clock up "${up_args[@]}" --dispatch-commit "$commit_ok"
((RC == 2)) || fail "up while the lock exists exited $RC, not 2"
grep -q 'holder pod other-worker-3' "$tmp/out" || fail "up's lock refusal does not name the holder"
grep -qE 'last heartbeat [^ ]+, 120 s ago' "$tmp/out" || fail "up's lock refusal does not give the heartbeat's age"
! grep -q stale "$tmp/out" || fail "up called a 2-minute-old heartbeat stale"
no_create || fail "up created something while the lock existed"
[ -z "$(find "$LOADTEST_CLUSTER_ROOT" -maxdepth 1 -name '.checker.*' 2>/dev/null)" ] || fail "up left the checker's scratch directory after the lock refused it"
pass "up refuses with exit 2 while the lock exists, naming the holder and the heartbeat's age, and removes the checker it built"

write_lock "$other_run" "$(date -u -d '-20 minutes' +%Y-%m-%dT%H:%M:%SZ)"
run_cluster up "${up_args[@]}" --dispatch-commit "$commit_ok"
((RC == 2)) || fail "up while a stale lock exists exited $RC, not 2"
grep -q 'older than 15 min, so the holder is stale' "$tmp/out" || fail "up does not call a 20-minute-old heartbeat stale"
grep -q "cluster.sh down --namespace $ns --run $other_run" "$tmp/out" || fail "up's stale refusal does not name the down command"
pass "up names a lock whose heartbeat is older than 15 min stale, with the command that clears it"

run_cluster down --namespace "$ns"
((RC != 0)) || fail "down removed another run's lock without --run"
grep -q -- "pass --run $other_run" "$tmp/out" || fail "down's refusal of another run's lock does not name --run"
[ -f "$fake/lock.json" ] || fail "down deleted another run's lock without --run"
pass "down refuses another run's lock unless --run names it"

# ---- prebuilt binaries: LOADTEST_CLUSTER_LOADGEN and LOADTEST_CLUSTER_CHECKER -----------------------

prebuilt=$tmp/prebuilt
mkdir -p "$prebuilt"
# The prebuilt loadgen is one of a tree with oidc-mint, which up asks for oidc-mint -h before the
# lock and mints the copy's token issuer with once it holds it (loadgen_mints, mint_identity): the
# fake go's loadgen, with a line that tells it from the one up would build.
go build -o "$prebuilt/loadgen" ./loadtest
printf '# prebuilt elsewhere\n' >>"$prebuilt/loadgen"
chmod -x "$prebuilt/loadgen"
printf '#!/usr/bin/env bash\necho "prebuilt checker: $*"\n' >"$prebuilt/envoy-dispatch"
reset_fake
export LOADTEST_CLUSTER_LOADGEN=$prebuilt/loadgen LOADTEST_CLUSTER_CHECKER=$prebuilt/envoy-dispatch
run_cluster up "${up_args[@]}" --dispatch-commit "$commit_ok"
((RC != 0)) || fail "up accepted a LOADTEST_CLUSTER_LOADGEN that is not executable"
grep -qF "up: LOADTEST_CLUSTER_LOADGEN='$prebuilt/loadgen' names no executable file" "$tmp/out" ||
  fail "up's refusal of a prebuilt loadgen that is not executable does not name the variable: $(cat "$tmp/out")"
checker_refused "a prebuilt loadgen that is not executable"
pass "up refuses, before it creates anything, a prebuilt binary that is not executable"

chmod +x "$prebuilt/loadgen" "$prebuilt/envoy-dispatch"
reset_fake
rm -f -- "$fake/go.log"
run_cluster up "${up_args[@]}" --dispatch-commit "$commit_ok"
((RC == 0)) || fail "up with both binaries prebuilt exited $RC: $(tail -5 "$tmp/out")"
! grep -q '^build' "$fake/go.log" 2>/dev/null || fail "up ran go build with both binaries prebuilt: $(cat "$fake/go.log")"
run_dir=$LOADTEST_CLUSTER_ROOT/$(jq -r .data.run "$fake/lock.json")
cmp -s "$prebuilt/loadgen" "$run_dir/loadgen" || fail "the run's loadgen is not the prebuilt one"
cmp -s "$prebuilt/envoy-dispatch" "$run_dir/envoy-dispatch" || fail "the run's stored-order checker is not the prebuilt one"
jq -e --arg c "$commit_ok" --arg s "$(sha256sum <"$prebuilt/envoy-dispatch" | cut -d' ' -f1)" \
  '.stored_order == {dispatch_commit: $c, built_from: $c, overlay_source: null, overlay_files: [], registration: null, renderer_matches: true, sha256: $s, prebuilt: true}' \
  "$run_dir/state.json" >/dev/null || fail "state.json does not record the prebuilt checker: $(jq -c .stored_order "$run_dir/state.json")"
printf '#!/usr/bin/env bash\necho "prebuilt checker of another commit: $*"\n' >"$prebuilt/envoy-dispatch-2"
chmod +x "$prebuilt/envoy-dispatch-2"
LOADTEST_CLUSTER_CHECKER=$prebuilt/envoy-dispatch-2
run_cluster redeploy --namespace "$ns" --dispatch-commit "$commit_ok"
((RC == 0)) || fail "redeploy with a prebuilt checker exited $RC: $(tail -5 "$tmp/out")"
cmp -s "$prebuilt/envoy-dispatch-2" "$run_dir/envoy-dispatch" || fail "redeploy did not install the prebuilt checker"
jq -e --arg s "$(sha256sum <"$prebuilt/envoy-dispatch-2" | cut -d' ' -f1)" '.stored_order.sha256 == $s and .stored_order.prebuilt == true and .stored_order.renderer_matches' \
  "$run_dir/state.json" >/dev/null || fail "state.json does not record redeploy's prebuilt checker: $(jq -c .stored_order "$run_dir/state.json")"
unset LOADTEST_CLUSTER_LOADGEN LOADTEST_CLUSTER_CHECKER
pass "up copies prebuilt loadgen and checker binaries in place of their go builds, and state.json records the checker as prebuilt; redeploy installs a prebuilt checker for the commit it deploys"

# The child's TMPDIR does not exist. If setup ran, mktemp would create nothing there and
# set -e would make the child exit 1, not 2.
local refusal refusal_tmp refusal_rc expected_part listed_parts
local -a refusal_args
listed_parts=$(bash "$here/cluster.test.sh" --parts)
[ -n "$listed_parts" ] || fail "cluster.test.sh --parts listed no parts"
for refusal in no-argument unknown extra-argument; do
  refusal_tmp=$tmp/$refusal
  refusal_args=()
  case $refusal in
    unknown) refusal_args=(no-such-part) ;;
    extra-argument) refusal_args=(path refusals) ;;
  esac
  refusal_rc=0
  TMPDIR=$refusal_tmp bash "$here/cluster.test.sh" "${refusal_args[@]}" >"$tmp/part-refusal.out" 2>"$tmp/part-refusal.err" ||
    refusal_rc=$?
  ((refusal_rc == 2)) || fail "cluster.test.sh with $refusal exited $refusal_rc, not 2: $(cat "$tmp/part-refusal.err")"
  [ ! -e "$refusal_tmp" ] || fail "cluster.test.sh with $refusal created TMPDIR: $refusal_tmp"
  while IFS= read -r expected_part; do
    grep -qxF -- "$expected_part" "$tmp/part-refusal.err" ||
      fail "cluster.test.sh with $refusal did not name $expected_part: $(cat "$tmp/part-refusal.err")"
  done <<<"$listed_parts"
done
pass "cluster.test.sh with no part, or with an unknown one, exits 2 before its setup, naming every part that --parts prints"
}

part_path() {
# ---- (c) the whole path ----------------------------------------------------------------------------

ln -s -- ../jq-stand-in "$bin/jq"
hash -r

# guarded_by_lock_read PATTERN: the last kubectl call that holds PATTERN came right after a read
# of the lock by the same command, which is what a write through a guarded helper (runner_exec,
# postgres_exec and the rest) looks like: copy_is_ours reads the lock, and the write is that
# command's next kubectl call. The calls are paired in kubectl-calls.log (one line per call,
# tagged with the caller's session), so the run's daemons, each a session of its own, can call
# kubectl in between without changing the answer.
guarded_by_lock_read() {
  local entry sid
  entry=$(grep -F -- "$1" "$fake/kubectl-calls.log" | tail -n1)
  [ -n "$entry" ] || return 1
  sid=${entry%%$'\t'*}
  awk -F '\t' -v g="$sid" -v pat="$1" '
    $1 != g { next }
    index($0, pat) { before = prev }
    { prev = $0 }
    END { exit (index(before, "get configmap dispatch-loadtest-lock") ? 0 : 1) }' "$fake/kubectl-calls.log"
}

reset_fake
run_cluster up "${up_args[@]}" --dispatch-commit "$commit_ok"
((RC == 0)) || fail "up exited $RC"
run=$(jq -r .data.run "$fake/lock.json")
run_dir=$LOADTEST_CLUSTER_ROOT/$run
[ "$(jq -r '.data."holder-pod"' "$fake/lock.json")" = test-worker-0 ] || fail "the lock does not name this pod"
for key in holder-pod holder-uid issue run started heartbeat; do
  [ -n "$(jq -r --arg k "$key" '.data[$k] // empty' "$fake/lock.json")" ] || fail "the lock has no $key"
done
[ "$(stat -c %a "$run_dir/state.json")" = 600 ] || fail "state.json is not mode 600"
pg_image=ghcr.io/cybermonklabs/legion/ci@sha256:f3132e7720936689d36686dec48fda7c61e39e159391d729b5f3bd314caba3e2
jq -e --arg image "$pg_image" '.pg_major == "18" and .images.postgres == $image' "$run_dir/state.json" >/dev/null ||
  fail "up did not record PostgreSQL 18 and its pinned pgvector-textsearch image"
grep -qxF "          image: $pg_image" "$fake/applied.yaml" || fail "up did not apply the pinned Postgres image"
! grep -qF '/v2/cybermonklabs/legion/ci/manifests/' "$fake/curl.log" || fail "up tried to resolve the pinned Postgres image"
pass "up applies and records the pinned PostgreSQL 18 image without resolving it"
grep -q 'requests .*limits' "$tmp/out" || fail "up did not print the containers' requests and limits"
# The checker: built from the dispatch commit's own tree (no overlay), in a scratch directory of
# the cluster root before the lock, then moved into the run directory.
assert_dispatch_checker state.json
grep -qx -- "-C $(cd -- "$here/../../../.." && pwd) archive $commit_ok packages/envoy" "$fake/git.log" ||
  fail "up did not git archive packages/envoy of the dispatch commit $commit_ok from the checkout's git store: $(cat "$fake/git.log")"
[[ $(cat "$fake/go-dispatch.log") == "GOWORK=off CGO_ENABLED=0 go build -buildvcs=false -o $LOADTEST_CLUSTER_ROOT/.checker."??????"/envoy-dispatch ./cmd/dispatch" ]] ||
  fail "up did not build one static envoy-dispatch in a scratch directory outside the workspace: $(cat "$fake/go-dispatch.log" 2>/dev/null)"
[ "$(cat "$fake/go-dispatch-tree.log")" = ./cmd/dispatch/storedorder.go$'\n'./internal/dispatch/docs/storedorder.go ] ||
  fail "the checker's tree is not the dispatch commit's: $(cat "$fake/go-dispatch-tree.log")"
cmp -s "$fake/go-subcommands.go" "$fake/git-files/$commit_ok/$so_registry" || fail "up changed the subcommand table of a dispatch tree that has the command"
[ -z "$(find "$LOADTEST_CLUSTER_ROOT" -maxdepth 2 \( -name '.checker.*' -o -name '.build-src.*' \))" ] || fail "up left the build's scratch directory"
grep -qF "building the stored-order checker, envoy-dispatch (static) of dispatch commit $commit_ok" "$tmp/out" || fail "up did not name the commit it builds the checker from"
jq -e '.browsertype == null' "$run_dir/state.json" >/dev/null || fail "state.json without --browsertype-commit does not record browsertype null"
[ "$(grep -c -- "^-n $ns cp $run_dir/envoy-dispatch runner:/work/envoy-dispatch " "$fake/kubectl.log")" = 1 ] ||
  fail "up did not copy envoy-dispatch into the runner"
pg_password=$(jq -r .secrets.pg_password "$run_dir/state.json")

# no_credential_in_args: no kubectl call and no jq call so far carries a credential of the copy
# among its arguments, where every user of this pod can read it (/proc/<pid>/cmdline).
no_credential_in_args() {
  local log name value
  for log in "$fake/kubectl.log" "$fake/jq-argv.log"; do
    # A log no call wrote cannot show a credential in a call, so the check would prove nothing.
    [ -s "$log" ] || fail "no call wrote $log, so no_credential_in_args can see no argument in it"
  done
  # All five of the copy's secrets, as up made them; the Postgres password stands for the URL
  # that holds it, whose rest is no secret, and the account token is Dispatch's identity token
  # that loadgen oidc-mint signed. A state.json without one fails here, so no check below
  # compares against nothing.
  while read -r name value; do
    [ -n "$value" ] || fail "$run_dir/state.json has no $name"
    for log in "$fake/kubectl.log" "$fake/jq-argv.log"; do
      ! grep -qF -- "$value" "$log" ||
        fail "a ${log##*/} call carries the copy's $name on its command line: $(grep -m1 -F -- "$value" "$log" | cut -c1-300)"
    done
  done < <(jq -r '.secrets | to_entries[] | "\(.key) \(.value)"' "$run_dir/state.json")
  [ "$(jq '.secrets | length' "$run_dir/state.json")" = 5 ] || fail "$run_dir/state.json does not hold the copy's five secrets"
}

# up made the copy's five secrets and wrote them into state.json: no call of up carried one as an
# argument (the logs hold only up's calls here, since reset_fake ran before it).
no_credential_in_args
pass "up writes the copy's five secrets into state.json with no kubectl or jq call carrying one as an argument"

# Dispatch's identity at the copy's listener. applied_env NAME: the value of the first env entry
# NAME up applied; configmap_doc KEY: the oidc-issuer ConfigMap's KEY as up applied it.
applied_env() { awk -v n="$1" '$1 == "-" && $2 == "name:" && $3 == n { getline; sub(/^ *value: */, ""); print; exit }' "$fake/applied.yaml"; }
configmap_doc() { sed -n "s/^  $1: '\\(.*\\)'\$/\\1/p" "$fake/applied.yaml" | head -n1; }
issuer=http://oidc-issuer.$ns.svc:8080
! grep -q -- ' get --raw ' "$fake/kubectl.log" || fail "up still reads the cluster's own token issuer, which no pod of the copy can reach: $(grep -m1 -- ' get --raw ' "$fake/kubectl.log")"
[ "$(grep -c '^oidc-mint ' "$fake/loadgen.log")" = 1 ] || fail "up did not run loadgen oidc-mint once: $(grep '^oidc-mint' "$fake/loadgen.log")"
# The token's claims are the listener's settings as up applied them, so the listener admits it as
# Dispatch's principal, and its file is one of the run's own of mode 600.
want="oidc-mint -issuer $(applied_env ENVOY_OIDC_ISSUER) -audience $(applied_env ENVOY_OIDC_AUDIENCE) -lifetime 168h -sub $(applied_env ENVOY_DISPATCH_PRINCIPAL)=$run_dir/tmp/account-token."
mint_line=$(grep '^oidc-mint ' "$fake/loadgen.log")
[[ $mint_line == "$want"?????? && ${#mint_line} == $((${#want} + 6)) ]] ||
  fail "loadgen oidc-mint was not given the listener's issuer, audience and principal, and a token file of the run's: $mint_line, want $want<6 characters>"
[ "$(applied_env ENVOY_OIDC_ISSUER)" = "$issuer" ] && [ "$(applied_env ENVOY_DISPATCH_PRINCIPAL)" = "system:serviceaccount:$ns:default" ] ||
  fail "the listener does not verify against the copy's own issuer $issuer for system:serviceaccount:$ns:default"
jq -e --arg i "$issuer" '.oidc_issuer == $i and .oidc_key == {kid: ("K" * 43), x: ("X" * 43), y: ("Y" * 43)}' "$run_dir/state.json" >/dev/null ||
  fail "state.json does not record the copy's issuer and the minted key: $(jq -c '{oidc_issuer, oidc_key}' "$run_dir/state.json")"
[ "$(jq -r .secrets.account_token "$run_dir/state.json")" = fake-jose-header.fake-mint-claims.fake-mint-signature ] ||
  fail "state.json does not keep the minted token as secrets.account_token"
[ -z "$(find "$run_dir/tmp" -name 'account-token.*')" ] || fail "up left the file loadgen oidc-mint wrote Dispatch's token to in $run_dir/tmp"
# The issuer serves the minted key under the copy's own issuer, on the Service the issuer's URL names.
jq -e --arg i "$issuer" '. == {issuer: $i, jwks_uri: ($i + "/jwks"), response_types_supported: ["id_token"], subject_types_supported: ["public"], id_token_signing_alg_values_supported: ["ES256"]}' \
  <<<"$(configmap_doc openid-configuration)" >/dev/null || fail "the issuer's discovery document does not name $issuer: $(configmap_doc openid-configuration)"
jq -e '.keys == [{kty: "EC", crv: "P-256", alg: "ES256", use: "sig", kid: ("K" * 43), x: ("X" * 43), y: ("Y" * 43)}]' <<<"$(configmap_doc jwks)" >/dev/null ||
  fail "the issuer's key set is not the minted key: $(configmap_doc jwks)"
awk '/^kind: Service$/ { s = 1 } s && /^  name: oidc-issuer$/ { n = 1 } n && /port: 8080$/ { found = 1 } /^---$/ { s = n = 0 } END { exit !found }' "$fake/applied.yaml" ||
  fail "no Service oidc-issuer on port 8080, the one $issuer names"
# Dispatch's token is the minted one, from the run's Secret; no kubelet projection of the cluster's.
grep -qxF '  ENVOY_ACCOUNT_TOKEN: fake-jose-header.fake-mint-claims.fake-mint-signature' "$fake/applied.yaml" ||
  fail "the run's Secret does not hold the minted token as ENVOY_ACCOUNT_TOKEN"
! grep -q serviceAccountToken "$fake/applied.yaml" || fail "a manifest still projects the cluster's ServiceAccount token, whose issuer no pod of the copy can reach"
grep -A5 -- '- name: envoy-listener-token$' "$fake/applied.yaml" | tr -d ' \n' | grep -qF -- '-name:envoy-listener-tokensecret:secretName:dispatch-credentialsitems:-key:ENVOY_ACCOUNT_TOKENpath:token' ||
  fail "Dispatch's envoy-listener-token volume is not the run's Secret's ENVOY_ACCOUNT_TOKEN as file token"
# The issuer before the listener, which reads it when it starts; the check once Dispatch is up.
issuer_at=$(grep -n -m1 '^# oidc-issuer.yaml:' "$fake/applied.yaml" | cut -d: -f1)
listener_at=$(grep -n -m1 '^# listener.yaml:' "$fake/applied.yaml" | cut -d: -f1)
[ -n "$issuer_at" ] && [ -n "$listener_at" ] && ((issuer_at < listener_at)) || fail "up did not apply manifests/oidc-issuer.yaml before manifests/listener.yaml"
rollout_at=$(grep -n -m1 -- 'rollout status deployment/oidc-issuer' "$fake/kubectl.log" | cut -d: -f1)
scale_at=$(grep -n -m1 -- 'scale deployment listener --replicas 1' "$fake/kubectl.log" | cut -d: -f1)
probe_at=$(grep -n -m1 -- 'printf "Authorization: Bearer' "$fake/kubectl.log" | cut -d: -f1)
dispatch_at=$(grep -n -m1 -- 'scale deployment dispatch --replicas 1' "$fake/kubectl.log" | cut -d: -f1)
[ -n "$rollout_at" ] && [ -n "$scale_at" ] && ((rollout_at < scale_at)) || fail "up did not wait for the issuer's rollout before it scaled the listener"
[ -n "$probe_at" ] && [ -n "$dispatch_at" ] && ((dispatch_at < probe_at)) || fail "up did not check Dispatch's identity once Dispatch was up"
[ "$(cat "$fake/identity-probes")" = envoy-dispatch ] || fail "up did not check Dispatch's identity once, from Dispatch's container: $(cat "$fake/identity-probes" 2>/dev/null)"
grep -qF "the listener takes a send's role mark from Dispatch's token: system:serviceaccount:$ns:default, issued by $issuer" "$tmp/out" ||
  fail "up did not say the listener takes the role mark from Dispatch's token"
pass "up mints the copy's own token issuer, serves its key inside the namespace before the listener starts, gives Dispatch the minted token for the listener's issuer, principal and audience, and checks the listener takes the role mark from it"

run_cluster seed --namespace "$ns"
((RC == 0)) || fail "seed exited $RC"
[ -f "$run_dir/seed.json" ] || fail "seed kept no seed.json in the run directory"
# seed.meta.json's counts are stack.sh's (common.sh SEED_COUNTS_SQL), the reference documents'
# among them, so a seed with loadgen seed-refs is told from one without. The fake kubectl answers
# every count only for exactly that query, so counts that are missing here are counts the seed
# did not ask Postgres for.
for k in artifact_versions ref_targets ref_target_versions ref_sources artifact_refs; do
  jq -e --arg k "$k" '.counts | has($k)' "$run_dir/seed.meta.json" >/dev/null ||
    fail "seed.meta.json's counts lack $k, which common.sh's SEED_COUNTS_SQL counts: $(jq -c .counts "$run_dir/seed.meta.json" 2>/dev/null)"
done
# Each of the seed's loadgen jobs is given the -…-file forms of its credentials, naming files the
# runner wrote for that job alone, and no kubectl call carries a credential.
for job in seed seed-refs seed-finish; do
  start=$(grep "^$job /work/loadgen " "$fake/runner-starts") || fail "the seed started no loadgen $job in the runner"
  wants=("-pg-file /work/secrets/$job\.[0-9a-f]+/pg-url ")
  [ "$job" = seed-finish ] ||
    wants+=("-token-file /work/secrets/$job\.[0-9a-f]+/dispatch-token " "-listener-token-file /work/secrets/$job\.[0-9a-f]+/listener-token ")
  for want in "${wants[@]}"; do
    [[ "$start " =~ \ $want ]] || fail "loadgen $job is not given '$want': $start"
  done
  for gone in "-token " "-listener-token " "-pg "; do
    [[ "$start " != *" $gone"* ]] || fail "loadgen $job is still given ${gone% } as a value: $start"
  done
  job_credentials "$job"
done
no_credential_in_args
pass "seed's loadgen jobs read the copy's credentials from files of mode 600 the runner writes for each job alone and removes when it ends, and no kubectl call carries one"

run_cluster step --namespace "$ns" smoke 1 --duration 1m
((RC == 0)) || fail "step exited $RC"
for f in reset.json copy-meta.json meta.json summary.json postgres-settings.txt containers-before.tsv containers-after.tsv pg-stats-before.json pg-stats-after.json; do
  [ -f "$run_dir/steps/smoke/$f" ] || fail "the step directory has no $f"
done
[ ! -f "$run_dir/steps/smoke/step-failed.json" ] || fail "a step with no restart was marked failed"
# heap.txt comes back by its own compressed stream (one tar of a 1 GB heap.txt once ended early),
# byte for byte, and the step's other files by the first.
cmp -s "$fake/stepdir/heap.txt" "$run_dir/steps/smoke/heap.txt" || fail "heap.txt did not come back from the runner"
grep -q -- 'gzip -1 -c /work/steps/smoke/heap.txt' "$fake/kubectl.log" || fail "heap.txt did not come back by its own stream"
start=$(grep '^step-smoke ' "$fake/runner-starts") || fail "the step started no loadgen run in the runner"
for want in "run -allow-foreign" "-events 4 " "-sessions 400 " "-requests 60 " "-duration 1m " "-warmup 30s " "-grace 20s " \
  "-rng-seed 1 " "-copy-meta /work/meta/smoke.json" "-nats-server-name nats-0"; do
  [[ $start == *"$want"* ]] || fail "the step's loadgen run lacks '$want': $start"
done
[[ $start =~ \ -token-file\ (/work/secrets/step-smoke\.[0-9a-f]+)/dispatch-token\  ]] || fail "the step's loadgen run has no -token-file of a directory of its own: $start"
for want in "-listener-token-file ${BASH_REMATCH[1]}/listener-token " "-pg-file ${BASH_REMATCH[1]}/pg-url "; do
  [[ $start == *"$want"* ]] || fail "the step's loadgen run lacks '$want': $start"
done
job_credentials step-smoke
no_credential_in_args
jq -e '.namespace == "'"$ns"'" and .postgres.version != "" and .postgres.settings_sha256 != "" and .node_cpu_model.dispatch == "Fake CPU @ 2.00GHz" and (.pods | length) == 8' \
  "$run_dir/steps/smoke/copy-meta.json" >/dev/null || fail "copy-meta.json lacks a field: $(cat "$run_dir/steps/smoke/copy-meta.json")"
# The phase and the reads-only flag, which loadgen curves reads to place the step in the curves.
jq -e '.phase == "steps" and .reads_only == false' "$run_dir/steps/smoke/copy-meta.json" >/dev/null ||
  fail "copy-meta.json does not record the step's phase and reads_only: $(cat "$run_dir/steps/smoke/copy-meta.json")"
jq -e '.bgwriter.buffers_clean == 0' "$run_dir/steps/smoke/pg-stats-after.json" >/dev/null ||
  fail "pg-stats-after.json does not hold pg_stat_bgwriter: $(cat "$run_dir/steps/smoke/pg-stats-after.json")"
# The stored-order check after the step: --since the window start, DATABASE_URL set from standard
# input, the password on no command line and in no recorded file, and a clean run's counts.
grep -qx -- "args stored-order --since 2026-10-28T10:00:00Z" "$fake/stored-order.log" ||
  fail "envoy-dispatch was not run as stored-order --since the window start: $(cat "$fake/stored-order.log" 2>/dev/null)"
grep -qxF -- "DATABASE_URL postgres://dispatch:$pg_password@postgres.$ns.svc:5432/dispatch?sslmode=disable" "$fake/stored-order.log" ||
  fail "stored-order ran without the copy's DATABASE_URL"
so_call=$(grep -F '/work/envoy-dispatch stored-order' "$fake/kubectl.log") || fail "no kubectl call ran stored-order in the runner"
[[ $so_call == "-n $ns exec -i runner -c runner -- sh -c "*" sh 7200 2026-10-28T10:00:00Z" ]] ||
  fail "stored-order's kubectl call is not an exec -i in the runner bounded at 7200 s since the window start, over every document: $so_call"
[ ! -e "$run_dir/steps/smoke/stored-order-typed.json" ] || fail "a step that did not type ran the typed stored-order call"
! grep -qF -- "$pg_password" <<<"$so_call" || fail "stored-order's kubectl call carries the Postgres password"
grep -qx 'stored-order: documents=2 clean=2 mismatched=0 refused=0 failed=0' "$run_dir/steps/smoke/stored-order.txt" ||
  fail "stored-order.txt does not hold the command's output: $(cat "$run_dir/steps/smoke/stored-order.txt" 2>/dev/null)"
jq -e --argjson k "$checker" '. == $k + {exit: 0, since: "2026-10-28T10:00:00Z", documents: 2, clean: 2, mismatched: 0, refused: 0, failed: 0, unchecked: null, evidence: []}' \
  "$run_dir/steps/smoke/stored-order.json" >/dev/null || fail "a clean run's stored-order.json is wrong: $(cat "$run_dir/steps/smoke/stored-order.json" 2>/dev/null)"
grep -qF "step smoke: stored-order (envoy-dispatch of dispatch commit aaaaaaaaaaaa, renderer_matches true) since 2026-10-28T10:00:00Z: exit 0, documents=2 clean=2 mismatched=0 refused=0 failed=0" "$tmp/out" ||
  fail "step smoke did not print the stored-order counts"
# A clean run exports no evidence.
! grep -qF -- '\copy' "$fake/kubectl.log" || fail "a clean stored-order run exported evidence: $(grep -F -- '\copy' "$fake/kubectl.log")"
[ ! -e "$run_dir/steps/smoke/stored-order-evidence" ] || fail "a clean stored-order run wrote stored-order-evidence/"

# --typing on a run that up gave no --browsertype-commit: refused, naming the flag, before the step
# or the replay touches anything (no scale, no psql; the daemons' calls go on beside it); and a
# --typing-* flag without --typing.
for sub in "step --namespace $ns typed 1 --duration 1m --typing" "replay --namespace $ns typed --typing"; do
  calls=$(own_calls_mark)
  read -ra words <<<"$sub"
  run_cluster "${words[@]}"
  ((RC != 0)) || fail "${words[0]} --typing ran although up was given no --browsertype-commit"
  grep -qF -- "${words[0]}: --typing needs INFRA-707's browsertype, and up was given no --browsertype-commit" "$tmp/out" ||
    fail "${words[0]} --typing without browsertype does not name --browsertype-commit"
  [ ! -e "$run_dir/steps/typed" ] || fail "${words[0]} --typing without browsertype made its step directory"
  new_calls=$(own_calls_since "$calls")
  ! grep -qE ' (scale|cp) | psql ' <<<"$new_calls" ||
    fail "${words[0]} --typing without browsertype touched the copy: $new_calls"
done
run_cluster step --namespace "$ns" typed 1 --typing-peers 3
{ ((RC != 0)) && grep -qF -- '--typing-peers needs --typing' "$tmp/out"; } || fail "step accepted --typing-peers without --typing"
pass "step and replay refuse --typing when up was given no --browsertype-commit, naming it, before anything"

boxes=$(grep -c -- "-l dispatch-loadtest/run=$run,dispatch-loadtest/role=nats-box -o json" "$fake/kubectl.log" || true)
FAKE_STORED_ORDER=mismatch run_cluster step --namespace "$ns" reads 10 --duration 1m --reads-only
((RC == 0)) || fail "step --reads-only with a stored-order mismatch exited $RC"
jq -e --argjson k "$checker" 'del(.evidence) == $k + {exit: 1, since: "2026-10-28T10:00:00Z", documents: 3, clean: 1, mismatched: 1, refused: 1, failed: 0, unchecked: null}' \
  "$run_dir/steps/reads/stored-order.json" >/dev/null || fail "a mismatching run's stored-order.json is wrong: $(cat "$run_dir/steps/reads/stored-order.json" 2>/dev/null)"
grep -qF 'step reads: stored-order (envoy-dispatch of dispatch commit aaaaaaaaaaaa, renderer_matches true) since 2026-10-28T10:00:00Z: exit 1, documents=3 clean=1 mismatched=1 refused=1 failed=0 unchecked=null; a correctness finding, not a step failure' "$tmp/out" ||
  fail "step reads did not print the mismatching stored-order counts as a finding"
[ ! -f "$run_dir/steps/reads/step-failed.json" ] || fail "a stored-order mismatch was recorded as a step failure: $(cat "$run_dir/steps/reads/step-failed.json")"
grep -q "^cgroup-merge $run_dir/steps/reads " "$fake/loadgen.log" || fail "step reads did not go on to cgroup-merge after a stored-order mismatch"
# The evidence of the mismatched document (11111111-...) and the refused one (22222222-...): each
# table psql \copy'd to stdout from database dispatch in the Postgres pod, gzipped here, the
# issue's events since the window start, version 7's markdown, and the start-* tables from the
# template dispatch_seed the step was reset from; none of the clean 33333333-.... The fake's
# doc_checkpoints of 22222222-... fails: reported, no step failure.
so_mismatch=11111111-1111-4111-8111-111111111111 so_refused=22222222-2222-4222-8222-222222222222
ev=$run_dir/steps/reads/stored-order-evidence
evidence_calls "$tmp/evidence-calls" || fail "an evidence export's statement_timeout is not within its 600 s: $(grep -oE "statement_timeout = '[0-9]+s'" "$fake/kubectl.log")"
for id in "$so_mismatch" "$so_refused"; do
  for t in "artifacts where id = '$id'" "doc_checkpoints where artifact_id = '$id'" "artifact_versions where artifact_id = '$id' order by number" \
    "doc_updates where artifact_id = '$id' order by version" "doc_snapshots where artifact_id = '$id' order by name"; do
    grep -qxF -- "$(psql_call dispatch) \\copy (select * from $t) to stdout with csv header" "$tmp/evidence-calls" ||
      fail "the evidence export did not \\copy $t to stdout from database dispatch in the Postgres pod: $(grep -F -- '\copy' "$tmp/evidence-calls")"
    [ "${t%% *}" = artifacts ] && continue
    grep -qxF -- "$(psql_call dispatch_seed) \\copy (select * from $t) to stdout with csv header" "$tmp/evidence-calls" ||
      fail "the evidence export did not \\copy $t from the step's template dispatch_seed: $(grep -F -- '\copy' "$tmp/evidence-calls")"
  done
  grep -qxF -- "$(psql_call dispatch) \\copy (select e.* from events e where (e.artifact_id = '$id' or e.issue_key = (select issue_key from artifacts where id = '$id')) and e.created_at >= '2026-10-28T10:00:00Z' order by e.seq) to stdout with csv header" "$tmp/evidence-calls" ||
    fail "the evidence export did not \\copy $id's issue events since the window start from database dispatch: $(grep -F events "$tmp/evidence-calls")"
done
[ "$(grep -cF -- '\copy' "$fake/kubectl.log")" = 20 ] || fail "the evidence export ran other \\copy calls: $(grep -F -- '\copy' "$fake/kubectl.log")"
! grep -qF 33333333 "$fake/kubectl.log" || fail "the evidence export took the clean document 33333333-..."
grep -qxF -- "$(psql_call dispatch) \\pset tuples_only on -c \\pset format unaligned -c select encode(convert_to(markdown, 'UTF8'), 'base64') from artifact_versions where artifact_id = '$so_mismatch' and number = 7 and markdown is not null" \
  "$tmp/evidence-calls" || fail "the evidence export did not read version 7's markdown: $(grep -F markdown "$fake/kubectl.log")"
[ "$(grep -cF "encode(convert_to(markdown" "$fake/kubectl.log")" = 1 ] || fail "the evidence export read the markdown of a version that did not mismatch"
start_files="start-artifact_versions.csv.gz start-doc_checkpoints.csv.gz start-doc_snapshots.csv.gz start-doc_updates.csv.gz"
[ "$(names "$ev/$so_mismatch")" = "artifact_versions.csv.gz artifacts.csv.gz doc_checkpoints.csv.gz doc_snapshots.csv.gz doc_updates.csv.gz issue-events-in-window.csv.gz $start_files version-7.md " ] ||
  fail "the mismatched document's evidence is not one gzipped CSV per table, the events, the start-* tables and version-7.md: $(names "$ev/$so_mismatch")"
[ "$(names "$ev/$so_refused")" = "artifact_versions.csv.gz artifacts.csv.gz doc_snapshots.csv.gz doc_updates.csv.gz issue-events-in-window.csv.gz $start_files " ] ||
  fail "the refused document's evidence is not the tables that exported: $(names "$ev/$so_refused")"
printf 'number,markdown\n1,"# One\n\nbody"\n7,"# Seven ""x"""\n' | cmp -s - <(gzip -dc "$ev/$so_mismatch/artifact_versions.csv.gz") ||
  fail "artifact_versions.csv.gz is not psql's CSV: $(gzip -dc "$ev/$so_mismatch/artifact_versions.csv.gz")"
printf 'id,issue_key,seq,type,payload\n1,LGA-1,1,doc.updated,"{""a"":\n1}"\n2,LGA-1,2,doc.updated,{}\n' | cmp -s - <(gzip -dc "$ev/$so_mismatch/issue-events-in-window.csv.gz") ||
  fail "issue-events-in-window.csv.gz is not psql's CSV: $(gzip -dc "$ev/$so_mismatch/issue-events-in-window.csv.gz")"
printf 'artifact_id,version,update\nfake,1,\\x01\n' | cmp -s - <(gzip -dc "$ev/$so_mismatch/start-doc_updates.csv.gz") ||
  fail "start-doc_updates.csv.gz is not the template's CSV: $(gzip -dc "$ev/$so_mismatch/start-doc_updates.csv.gz")"
printf '# Seven "x"\n\nbody\n' | cmp -s - "$ev/$so_mismatch/version-7.md" || fail "version-7.md is not the stored markdown: $(cat "$ev/$so_mismatch/version-7.md")"
jq -e --arg m "$so_mismatch" --arg r "$so_refused" '
  {"start-doc_checkpoints.csv.gz": 0, "start-artifact_versions.csv.gz": 0, "start-doc_updates.csv.gz": 1, "start-doc_snapshots.csv.gz": 0} as $start
  | .evidence == [
    {artifact: $m, files: ({"artifacts.csv.gz": 1, "doc_checkpoints.csv.gz": 0, "artifact_versions.csv.gz": 2, "doc_updates.csv.gz": 3,
      "doc_snapshots.csv.gz": 1, "issue-events-in-window.csv.gz": 2} + $start), versions: [7]},
    {artifact: $r, files: ({"artifacts.csv.gz": 1, "artifact_versions.csv.gz": 2, "doc_updates.csv.gz": 3, "doc_snapshots.csv.gz": 1,
      "issue-events-in-window.csv.gz": 2} + $start), versions: [],
     error: ["doc_checkpoints.csv.gz: exit 1: ERROR:  canceling statement due to statement timeout"]}]' \
  "$run_dir/steps/reads/stored-order.json" >/dev/null || fail "stored-order.json's evidence is wrong: $(jq -c .evidence "$run_dir/steps/reads/stored-order.json")"
grep -qF "step reads: the stored-order evidence of $so_refused is incomplete: doc_checkpoints.csv.gz: exit 1: ERROR:  canceling statement due to statement timeout" "$tmp/out" ||
  fail "step reads did not report the failed part of the evidence export"
grep -qF "step reads: the stored-order evidence of 2 mismatched or refused documents is in $ev (kept on this pod, not uploaded)" "$tmp/out" ||
  fail "step reads did not name where the stored-order evidence is"
start=$(grep '^step-reads ' "$fake/runner-starts")
[[ $start == *"-events 0 "* && $start == *"-requests 600 "* ]] || fail "a --reads-only step at 10x is not 0 events and 600 requests: $start"
jq -e '.phase == "steps" and .reads_only == true' "$run_dir/steps/reads/copy-meta.json" >/dev/null ||
  fail "a --reads-only step's copy-meta.json does not record reads_only true: $(cat "$run_dir/steps/reads/copy-meta.json")"
boxes=$(($(grep -c -- "-l dispatch-loadtest/run=$run,dispatch-loadtest/role=nats-box -o json" "$fake/kubectl.log") - boxes))
((boxes == 1)) || fail "a step's reset looked up the nats-box pod $boxes times, not once"
[ "$(grep -c -- "^-n $ns cp $run_dir/seed.json runner:/work/seed.json " "$fake/kubectl.log")" = 1 ] ||
  fail "seed.json was copied into the runner again although the runner held it"
grep -qx -- "-n $ns exec runner -c runner -- rm -rf /work/steps/smoke /work/meta/smoke.json" "$fake/kubectl.log" ||
  fail "step smoke's directory and copy-meta file were not removed from the runner once copied back"
pass "a step's reset looks up the nats-box pod once, seed.json goes into the runner only when it lacks it, and a step's directory leaves the runner once copied back"

FAKE_QUIET=1 run_cluster replay-prepare --namespace "$ns" --manifest "$seeded"
((RC == 0)) || fail "replay-prepare exited $RC"
for slug in fake-replay-tar-zst-part00 fake-replay-tar-zst-part01 fake-seed-dump-part00; do
  grep -q "/api/v1/issues/INFRA-639/artifacts/$slug/versions/1\$" "$fake/curl.log" || fail "replay-prepare did not download $slug"
done
cmp -s "$fake/pod-dump" "$fake/parts/fake-seed-dump-part00" || fail "the dump streamed into the Postgres pod is not the seed part"
grep -q -- '^pg_restore --no-owner --no-privileges .*-d dispatch /var/lib/postgresql/copy/replay-seed.dump$' "$fake/restores" ||
  fail "replay-prepare did not pg_restore --no-owner --no-privileges into database dispatch: $(cat "$fake/restores" 2>/dev/null)"
# The two long writes of replay-prepare, which kube's 300 s would cut, carry a bound of their own
# (postgres_exec -t) and go through the guard with every other write into postgres-0: each is the
# kubectl call right after a read of the lock.
guarded_by_lock_read 'exec -i postgres-0 -c postgres -- sh -c cat >"$1"' ||
  fail "the seed dump streamed into postgres-0 did not go through postgres_exec: no lock read came right before it ($(grep -nF -- 'sh -c cat >"$1"' "$fake/kubectl.log" | tail -n1))"
guarded_by_lock_read 'exec postgres-0 -c postgres -- pg_restore' ||
  fail "the pg_restore of the seed dump did not go through postgres_exec: no lock read came right before it ($(grep -nF -- 'pg_restore' "$fake/kubectl.log" | tail -n1))"
[ -f "$fake/replay-template" ] || fail "replay-prepare did not rename the database to dispatch_replay"
jq -e --arg dump "$(jq -r .seed.dump_sha256 "$seeded")" --arg tar "$(jq -r .bundle.tar_zst_sha256 "$seeded")" \
  '.seed_dump_sha256 == $dump and .bundle_tar_zst_sha256 == $tar and .migration_before == 121 and .migration_after == 121
    and .schema_version == 121 and .checksum.md5 == "fakemd5" and (.seconds | has("restore") and has("quiet") and has("total"))' \
  "$run_dir/replay-prepared.json" >/dev/null || fail "replay-prepared.json lacks a field: $(cat "$run_dir/replay-prepared.json")"
FAKE_STORED_ORDER=nosummary run_cluster replay --namespace "$ns" r16
((RC == 0)) || fail "replay r16 exited $RC"
jq -e --argjson k "$checker" '. == $k + {exit: 1, since: "2026-10-28T10:00:00Z", documents: null, clean: null, mismatched: null, refused: null, failed: null, unchecked: null, evidence: []}' \
  "$run_dir/steps/r16/stored-order.json" >/dev/null || fail "a stored-order run with no summary line does not record null counts: $(cat "$run_dir/steps/r16/stored-order.json" 2>/dev/null)"
grep -qF 'stored-order: open database: failed to connect' "$run_dir/steps/r16/stored-order.txt" || fail "stored-order.txt does not hold the command's standard error"
[ "$(grep -c -- "^-n $ns cp $run_dir/envoy-dispatch runner:/work/envoy-dispatch " "$fake/kubectl.log")" = 1 ] ||
  fail "envoy-dispatch was copied into the runner again although the runner held it since up"
! grep -rlF -- "$pg_password" "$run_dir"/steps/*/stored-order.txt "$run_dir"/steps/*/stored-order.json || fail "a stored-order file holds the Postgres password"
start=$(grep '^replay-r16 ' "$fake/runner-starts") || fail "replay r16 started no loadgen run in the runner"
for want in "env LOADTEST_ROOT=/work/root LOADTEST_GOMAXPROCS=16 /work/loadgen run -allow-foreign -source replay " \
  "-events 0 -requests 0 -replay-inputs /work/bundle -replay-rate 1 -replay-from 0 -replay-to 39m -rng-seed 1 -warmup 30s " \
  "-copy-meta /work/meta/r16.json" "-pprof http://dispatch-pprof.$ns.svc:6061" "-metrics http://dispatch-metrics.$ns.svc:6062" \
  "-nats-server-name nats-0"; do
  [[ $start == *"$want"* ]] || fail "replay r16's loadgen run lacks '$want': $start"
done
[[ $start =~ \ -token-file\ (/work/secrets/replay-r16\.[0-9a-f]+)/dispatch-token\  ]] || fail "replay r16's loadgen run has no -token-file of a directory of its own: $start"
for want in "-listener-token-file ${BASH_REMATCH[1]}/listener-token " "-pg-file ${BASH_REMATCH[1]}/pg-url "; do
  [[ $start == *"$want"* ]] || fail "replay r16's loadgen run lacks '$want': $start"
done
# The replay and the checksums replay-prepare and its reset read (replay_checksum) take the copy's
# credentials as the seed and the step do, and still no kubectl call carries one.
job_credentials replay-r16
job_credentials replay-checksum
grep -qE -- "sh /work/secrets/replay-checksum\.[0-9a-f]+ /work/loadgen replay-checksum -allow-foreign -url http://dispatch\.$ns\.svc:8766 -token-file /work/secrets/replay-checksum\.[0-9a-f]+/dispatch-token " "$fake/kubectl.log" ||
  fail "no loadgen replay-checksum was given its credentials' files: $(grep -F 'replay-checksum' "$fake/kubectl.log" | tail -n1)"
no_credential_in_args
pass "replay and replay-checksum read the copy's credentials from files the runner writes for each and removes when it ends, and no kubectl or jq call of up, seed, step, replay-prepare or replay carries one"
for f in reset.json replay-prepared.json last-reset.json envoy-dispatch.json pg-stats-before.json pg-stats-after.json summary.json CODEPATHS.md; do
  [ -f "$run_dir/steps/r16/$f" ] || fail "the replay step directory has no $f"
done
jq -e '.phase == "replay" and .reads_only == false' "$run_dir/steps/r16/copy-meta.json" >/dev/null ||
  fail "the replay's copy-meta.json does not record the phase replay: $(cat "$run_dir/steps/r16/copy-meta.json")"
jq -e '.template == "dispatch_replay" and .checksum.md5 == "fakemd5"' "$run_dir/steps/r16/reset.json" >/dev/null ||
  fail "replay r16's reset is not from dispatch_replay with its checksum: $(cat "$run_dir/steps/r16/reset.json")"
jq -e --arg dump "$(jq -r .seed.dump_sha256 "$seeded")" '.seed_dump_sha256 == $dump' "$run_dir/steps/r16/last-reset.json" >/dev/null ||
  fail "last-reset.json does not name the seed dump"
jq -e --arg c "$commit_ok" '.dispatch_commit == $c' "$run_dir/steps/r16/envoy-dispatch.json" >/dev/null || fail "envoy-dispatch.json does not name the commit"
{ grep -q -- "cp $run_dir/steps/r16/last-reset.json runner:/work/root/replay/last-reset.json" "$fake/kubectl.log" &&
  grep -q -- "cp $run_dir/steps/r16/envoy-dispatch.json runner:/work/root/bin/envoy-dispatch.json" "$fake/kubectl.log"; } ||
  fail "replay r16 did not put last-reset.json and envoy-dispatch.json under the runner's LOADTEST_ROOT"
cmp -s "$seeded" "$run_dir/replay-manifest.json" || fail "replay-prepare did not keep the manifest as replay-manifest.json"
grep -qx -- "codepaths -step $run_dir/steps/r16 -out $run_dir/steps/r16 -heap-start $run_dir/steps/r16/heap-start.pprof -heap-end $run_dir/steps/r16/heap-end.pprof -outage-cores 11.1,13.8 -outage-memory 13.8 -residual-notes $run_dir/replay-residual.md -window-offset 0" \
  "$fake/loadgen.log" || fail "replay r16 did not run loadgen codepaths beside the outage: $(grep '^codepaths ' "$fake/loadgen.log")"
# The fixture's seed check holds neither anchor_rules nor sign_flipped.
{
  cat "$here/replay-residual.md"
  printf '%s\n' '- Anchors by placement rule (seed check): not recorded on the logged quote, not recorded on a sentence in the logged block, not recorded on the nearest surviving block, of not recorded (share placed approximately not recorded).' \
    "- Seed versions with the size change's sign flipped (seed check): not recorded."
} | cmp -s - "$run_dir/replay-residual.md" || fail "the run's replay-residual.md is not the residual notes and the seed check's lines: $(cat "$run_dir/replay-residual.md")"
grep -qx r16 "$run_dir/phases/replay" || fail "replay r16 is not in the phase replay"
# The replay's own long write, the bundle into the runner, carries its bound (runner_exec -t) and
# goes through the guard too.
guarded_by_lock_read 'exec -i runner -c runner -- tar -C /work -xf -' ||
  fail "the bundle streamed into the runner did not go through runner_exec: no lock read came right before it ($(grep -nF -- 'tar -C /work -xf -' "$fake/kubectl.log" | tail -n1))"
[ "$(grep -c -- "^-n $ns cp $run_dir/loadgen runner:/work/loadgen " "$fake/kubectl.log")" = 1 ] ||
  fail "loadgen was copied into the runner again although the runner held it since up"
pass "replay-prepare downloads, streams, restores and prepares dispatch_replay; replay r16 resets from it and runs loadgen run -source replay at rate 1 over 0-39m with codepaths beside the outage"

echo '400000 100000' >"$fake/cpu.max"
run_cluster db-size --namespace "$ns" 4 15Gi
((RC == 0)) || fail "db-size exited $RC"
[ "$(jq -r .postgres.tier "$run_dir/state.json")" = db-custom-4-15360 ] || fail "db-size did not record db-custom-4-15360"
grep -q 'max_connections=500' "$fake/applied.yaml" || fail "db-size did not apply db-custom-4-15360's max_connections"
echo '1600000 100000' >"$fake/cpu.max"
run_cluster db-size --namespace "$ns" 4 15Gi
((RC != 0)) || fail "db-size accepted a cpu.max that is not the new limit"
grep -q "cpu.max reads '1600000 100000', not '400000 100000'" "$tmp/out" || fail "db-size's cpu.max refusal does not name both values"

# The copy's Postgres runs with JIT off, as Cloud SQL does (manifests/postgres.yaml cites the page
# and INFRA-1950's measurement): every render of postgres.yaml applied so far, up's and db-size's,
# passes the Postgres container -c jit=off among its args.
pg_renders=$(grep -c '^# postgres\.yaml:' "$fake/applied.yaml" || true)
jit_renders=$(awk '/^# [a-z.]+\.yaml(\.tmpl)?:/ { pg = ($2 == "postgres.yaml:"); args = 0 }
  pg && /^ *args:$/ { args = 1; prev = ""; next }
  args && /^ *#/ { next }
  args && !/^ *- / { args = 0 }
  args { sub(/^ *- /, ""); if (prev == "-c" && $0 == "jit=off") n++; prev = $0 }
  END { print n + 0 }' "$fake/applied.yaml")
((pg_renders >= 2 && jit_renders == pg_renders)) ||
  fail "$jit_renders of the $pg_renders renders of postgres.yaml that up and db-size applied pass the Postgres container -c jit=off"
pass "every render of postgres.yaml that up and db-size apply passes the Postgres container -c jit=off, as Cloud SQL runs without JIT"

run_cluster collect --namespace "$ns" --upload-issue TEST-1
((RC == 0)) || fail "collect exited $RC"
part=$(find "$run_dir/upload" -name 'cluster-load-test-*-raw-steps.tar.zst.part00' | head -n1)
[ -n "$part" ] || fail "collect wrote no part of phase steps"
grep -q -- "artifact --issue TEST-1 --name ${part##*/} --path $part" "$fake/dispatch.log" || fail "collect did not upload ${part##*/}"
# The evidence stays on the pod: the steps tar leaves it out, and collect leaves it in place. (Each
# listing is read whole before grep -q, so its early exit cannot fail tar with SIGPIPE.)
grep -qx 'reads/stored-order.json' <<<"$(tar -tf "$part")" || fail "the steps tar lacks reads/stored-order.json: $(tar -tf "$part" | tr '\n' ' ')"
! tar -tf "$part" | grep stored-order-evidence >/dev/null || fail "the steps tar, which collect uploads, holds the stored-order evidence"
[ -f "$ev/$so_mismatch/doc_updates.csv.gz" ] || fail "collect did not leave the stored-order evidence in the step directory"
[ "$(logged_steps 'tables -tops=false')" = "smoke reads r16" ] ||
  fail "collect's TABLES.md lists the steps as '$(logged_steps 'tables -tops=false')', not in the order they ran (smoke reads r16)"
[ "$(logged_steps 'curves -out')" = "smoke reads" ] ||
  fail "collect's loadgen curves got the steps as '$(logged_steps 'curves -out')', not in the order they ran (smoke reads)"
grep -qx -- "curves -out $run_dir/curves $run_dir/steps/smoke $run_dir/steps/reads" "$fake/loadgen.log" ||
  fail "collect did not run loadgen curves -out <run>/curves over every step directory but the replay's"
[ -f "$run_dir/curves/CURVES.md" ] || fail "collect wrote no curves/CURVES.md"
for s in smoke reads; do
  grep -qx -- "codepaths -step $run_dir/steps/$s -out $run_dir/steps/$s" "$fake/loadgen.log" ||
    fail "collect ran no loadgen codepaths -step <dir> -out <dir> in step $s"
  [ -f "$run_dir/steps/$s/CODEPATHS.md" ] || fail "collect wrote no CODEPATHS.md in step $s"
done
[ "$(grep -c -- "^codepaths -step $run_dir/steps/r16 .* -residual-notes " "$fake/loadgen.log")" = 2 ] ||
  fail "collect did not run the replay step's loadgen codepaths beside the outage"
none6='none | none | none | none | none | none'
printf '%s\n' "| smoke | 2026-10-28T10:00:00Z | 0 | 2 | 2 | 0 | 0 | 0 | null | $none6 | true | none |" \
  "| reads | 2026-10-28T10:00:00Z | 1 | 3 | 1 | 1 | 1 | 0 | null | $none6 | true | none |" \
  "| r16 | 2026-10-28T10:00:00Z | 1 | null | null | null | null | null | null | $none6 | true | none |" >"$tmp/want-stored-order"
sed -n '/^| --- /,$p' "$run_dir/STORED-ORDER.md" | tail -n +2 | diff -u "$tmp/want-stored-order" - >&2 ||
  fail "STORED-ORDER.md does not hold one row per step, in the order they ran, with their counts, exit, the typed call's counts and renderer_matches"
grep -qF "The checker was built for dispatch commit $commit_ok from that commit's own tree (no overlay). renderer_matches: true. Binary sha256 $(jq -r .stored_order.sha256 "$run_dir/state.json")." "$run_dir/STORED-ORDER.md" ||
  fail "STORED-ORDER.md does not name the commit the checker was built from, its overlay, renderer_matches and sha256: $(cat "$run_dir/STORED-ORDER.md")"
! grep -qF -- "$pg_password" "$run_dir/STORED-ORDER.md" || fail "STORED-ORDER.md holds the Postgres password"
results=$(find "$run_dir/upload" -name 'cluster-load-test-*-raw-results.tar.zst.part00' | head -n1)
[ -n "$results" ] || fail "collect wrote no part of phase results"
for f in curves/CURVES.md curves/refine.txt TABLES.md STORED-ORDER.md steps/smoke/CODEPATHS.md steps/reads/CODEPATHS.md steps/r16/CODEPATHS.md; do
  grep -qx -- "$f" <<<"$(tar -tf "$results")" || fail "the results tar lacks $f: $(tar -tf "$results" | tr '\n' ' ')"
done
grep -q -- "artifact --issue TEST-1 --name ${results##*/} --path $results" "$fake/dispatch.log" || fail "collect did not upload ${results##*/}"
! grep -q 'curves command' "$tmp/out" || fail "collect still says loadgen has no curves command"

: >"$fake/dispatch.log"
FAKE_LOADGEN_FAIL=curves run_cluster collect --namespace "$ns" --upload-issue TEST-1
((RC == 1)) || fail "collect with a failing loadgen curves exited $RC, not 1"
grep -q 'loadgen curves over the step directories failed' "$tmp/out" || fail "collect did not report the failed loadgen curves"
[ "$(grep -c '^codepaths ' "$fake/loadgen.log")" = 7 ] || fail "collect did not go on to loadgen codepaths after curves failed"
grep -q -- "--name ${results##*/}" "$fake/dispatch.log" || fail "collect did not go on to pack and upload the results after curves failed"
pass "collect runs tables, curves and codepaths over the steps in the order they ran, writes STORED-ORDER.md in that order, and uploads the results; a loadgen failure is reported, the rest runs, and it exits 1"

run_cluster status --namespace "$ns"
((RC == 0)) || fail "status exited $RC"
grep -q "lock: run $run" "$tmp/out" || fail "status does not show the lock"

run_cluster down --namespace "$ns"
((RC == 0)) || fail "down exited $RC"
[ ! -f "$fake/lock.json" ] || fail "down left the lock"
grep -q "kubectl -n $ns get pods,services,deployments,statefulsets,replicasets,jobs,persistentvolumeclaims,configmaps,secrets -l dispatch-loadtest/run=$run" "$tmp/out" ||
  fail "down did not print the listing of what is left"
for d in heartbeat sampler; do
  [ ! -f "$run_dir/$d.pid" ] || fail "down left the $d daemon's pidfile"
done
pass "up, seed, step, step --reads-only, replay-prepare, replay, db-size, collect, status and down run through, each step and replay with its stored-order check"
}

part_all_quick() {

reset_fake
echo '400000 100000' >"$fake/cpu.max"
export LOADTEST_CLUSTER_ROOT=$tmp/root-all
run_cluster all "${up_args[@]}" --dispatch-commit "$commit_ok" --profile quick --manifest "$fake/replay-null.json"
((RC == 0)) || fail "all exited $RC"
for line in 'skipped phase refinement: profile quick runs no refinement steps' 'skipped phase replay-prepare' 'skipped phase replay r16' 'skipped phase replay r4'; do
  grep -q "$line" "$tmp/out" || fail "all did not print '$line'"
done
run_dir=$(find "$LOADTEST_CLUSTER_ROOT" -mindepth 1 -maxdepth 1 -type d)
for s in 1x 2x 3x 5x 7x 10x 10x-reads 10x-hour 1x-db4; do
  [ -f "$run_dir/steps/$s/summary.json" ] || fail "all ran no step $s"
done
for s in 1x 2x 3x 5x 7x 10x 10x-reads 10x-hour 1x-db4; do
  jq -e --arg c "$commit_ok" '.exit == 0 and .built_from == $c and .dispatch_commit == $c and .overlay_source == null and .renderer_matches == true' \
    "$run_dir/steps/$s/stored-order.json" >/dev/null || fail "all's step $s has no clean stored-order.json from the dispatch commit's checker"
done
[ "$(grep -c '| true | none |$' "$run_dir/STORED-ORDER.md")" = 9 ] || fail "STORED-ORDER.md of all does not hold 9 rows whose renderer matches"
grep -q '^step-10x-hour .*-duration 5m ' "$fake/runner-starts" || fail "quick's hour is not 5 min"
grep -q '^step-1x-db4 .*-duration 2m ' "$fake/runner-starts" || fail "quick's steps are not 2 min"
[ ! -e "$run_dir/phases/refinement" ] || fail "all --profile quick ran a refinement step"
[ "$(grep -c '^curves -out ' "$fake/loadgen.log")" = 1 ] || fail "all --profile quick ran loadgen curves outside collect"
[ "$(logged_steps 'tables -tops=false')" = "1x 2x 3x 5x 7x 10x 10x-reads 10x-hour 1x-db4" ] ||
  fail "all's TABLES.md lists the steps as '$(logged_steps 'tables -tops=false')', not in the order they ran"
[ -f "$run_dir/steps/1x/CODEPATHS.md" ] || fail "all's collect wrote no CODEPATHS.md"
[ ! -f "$fake/lock.json" ] || fail "all left the lock"
! grep -q '^replay-' "$fake/runner-starts" || fail "all ran a replay on a manifest whose seed is null"
pass "all runs up, seed, the series, soak, db-size, 1x-db4, collect and down, the stored-order check on each step, one line per skipped phase"
}

part_all_seeded() {

reset_fake
echo '400000 100000' >"$fake/cpu.max"
export LOADTEST_CLUSTER_ROOT=$tmp/root-replay
FAKE_QUIET=1 run_cluster all "${up_args[@]}" --dispatch-commit "$commit_old" --stored-order-source "$commit_so" --profile quick --manifest "$seeded" --upload-issue TEST-1
((RC == 0)) || fail "all with a seeded manifest exited $RC"
! grep -q 'skipped phase replay' "$tmp/out" || fail "all skipped a replay phase with a seeded manifest: $(grep 'skipped phase replay' "$tmp/out")"
run_dir=$(find "$LOADTEST_CLUSTER_ROOT" -mindepth 1 -maxdepth 1 -type d)
for r in r16 r4; do
  start=$(grep "^replay-$r " "$fake/runner-starts") || fail "all ran no replay $r"
  for want in "-source replay " "-replay-rate 1 " "-replay-from 0 " "-replay-to 5m "; do
    [[ $start == *"$want"* ]] || fail "all --profile quick's replay $r lacks '$want': $start"
  done
  for f in pg-stats-before.json pg-stats-after.json last-reset.json; do
    [ -f "$run_dir/steps/$r/$f" ] || fail "replay $r's step directory has no $f"
  done
done
hour=$(line_of ' sh step-10x-hour ') r16=$(line_of ' sh replay-r16 ') resize=$(line_of 'rollout status statefulset/postgres' last)
db4=$(line_of ' sh step-1x-db4 ') r4=$(line_of ' sh replay-r4 ')
((hour < r16 && r16 < resize && resize < db4 && db4 < r4)) ||
  fail "all's order is not 10x-hour, replay r16, db-size, 1x-db4, replay r4 (kubectl.log lines $hour, $r16, $resize, $db4, $r4)"
[ "$(tr '\n' ' ' <"$run_dir/phases/replay")" = "r16 r4 " ] || fail "the phase replay holds '$(cat "$run_dir/phases/replay")', not r16 and r4"
part=$(find "$run_dir/upload" -name 'cluster-load-test-*-raw-replay.tar.zst.part00' | head -n1)
{ [ -n "$part" ] && grep -q -- "--name ${part##*/} --path $part" "$fake/dispatch.log"; } || fail "all did not pack and upload the phase replay"
grep -q '^\./r4/\|^r4/' <<<"$(tar -tf "$part")" || fail "the phase replay's tar lacks r4: $(tar -tf "$part" | head -n5)"
[ -f "$run_dir/steps/1x/pg-stats-after.json" ] || fail "all's step 1x has no pg-stats-after.json"
! grep -q -- "^curves -out .*/steps/r16" "$fake/loadgen.log" || fail "all's loadgen curves took a replay step"
# all --stored-order-source: every step and replay runs the overlaid checker while Dispatch runs,
# before the next scale-down of Dispatch (a reset, replay-prepare or db-size).
for s in 1x 2x 3x 5x 7x 10x 10x-reads 10x-hour r16 1x-db4 r4; do
  jq -e --arg d "$commit_old" --arg s "$commit_so" '.exit == 0 and .documents == 2 and .evidence == [] and .built_from == $d and .overlay_source == $s and .renderer_matches' \
    "$run_dir/steps/$s/stored-order.json" >/dev/null || fail "all's step $s has no clean stored-order.json of the overlaid checker"
done
! grep -qF -- '\copy' "$fake/kubectl.log" || fail "all's clean stored-order runs exported evidence"
[ -z "$(find "$run_dir/steps" -name stored-order-evidence)" ] || fail "all's clean stored-order runs wrote stored-order-evidence/"
[ "$(awk '/ scale deployment dispatch --replicas / { up = $NF } /envoy-dispatch stored-order/ { n++; if (up != 1) bad++ } END { print n + 0, bad + 0 }' "$fake/kubectl.log")" = "11 0" ] ||
  fail "all did not run the stored-order check once per step and replay, each while Dispatch was scaled up"
[ "$(logged_steps 'tables -tops=false')" = "1x 2x 3x 5x 7x 10x 10x-reads 10x-hour r16 1x-db4 r4" ] ||
  fail "all's TABLES.md lists the steps as '$(logged_steps 'tables -tops=false')', not in the order they ran"
pass "all with a seeded manifest runs replay-prepare and replay r16 after soak, replay r4 after db-size and 1x-db4, each over 0-5m under quick, and packs the phase replay"
}

part_all_full() {

reset_fake
echo '400000 100000' >"$fake/cpu.max"
printf '8.5\n' >"$fake/refine.1"
export LOADTEST_CLUSTER_ROOT=$tmp/root-full
FAKE_QUIET=1 run_cluster all "${up_args[@]}" --dispatch-commit "$commit_ok" --profile full --manifest "$seeded"
((RC == 0)) || fail "all --profile full exited $RC"
run_dir=$(find "$LOADTEST_CLUSTER_ROOT" -mindepth 1 -maxdepth 1 -type d)
[ "$(cat "$run_dir/phases/refinement" 2>/dev/null)" = 8.5x ] ||
  fail "the refinement ran '$(cat "$run_dir/phases/refinement" 2>/dev/null)', not exactly the one step 8.5x"
[ "$(grep -c '^step-' "$fake/runner-starts")" = 10 ] ||
  fail "all --profile full ran $(grep -c '^step-' "$fake/runner-starts") steps, not the nine of the plan and one refinement step"
start=$(grep '^step-8.5x ' "$fake/runner-starts") || fail "the refinement started no loadgen run for 8.5x"
[[ $start == *"-events 34 "* && $start == *"-requests 510 "* && $start == *"-duration 10m "* ]] ||
  fail "step 8.5x is not 34 events/s and 510 requests/s for 10 min: $start"
[ "$(grep -c '^curves -out ' "$fake/loadgen.log")" = 3 ] ||
  fail "loadgen curves ran $(grep -c '^curves -out ' "$fake/loadgen.log") times, not twice in the refinement and once in collect"
grep -q 'refinement done: refine.txt is empty; refinement steps run: 1;' "$tmp/out" || fail "all did not say the refinement is done"
[ "$(logged_steps 'tables -tops=false')" = "1x 2x 3x 5x 7x 10x 10x-reads 8.5x 10x-hour r16 1x-db4 r4" ] ||
  fail "all --profile full's TABLES.md lists the steps as '$(logged_steps 'tables -tops=false')', not in the order they ran"
grep -q '^step-10x-hour .*-duration 60m ' "$fake/runner-starts" || fail "full's hour is not 60 min"
for r in r16 r4; do
  grep -q "^replay-$r .*-replay-from 0 -replay-to 39m " "$fake/runner-starts" || fail "all --profile full's replay $r is not over 0-39m"
done
[ -n "$(find "$run_dir/upload" -name 'cluster-load-test-*-raw-refinement.tar.zst.part00')" ] || fail "all packed no phase refinement"
[ ! -f "$fake/lock.json" ] || fail "all --profile full left the lock"
pass "all --profile full runs one refinement step per refine.txt factor, then curves again, until refine.txt is empty, and each replay over 0-39m"
}

part_typing() {

# ---- (c) browser typing ----------------------------------------------------------------------------

reset_fake
echo '400000 100000' >"$fake/cpu.max"
export LOADTEST_CLUSTER_ROOT=$tmp/root-typing
write_typing_bundle "$fake/bundle-fixture" "$fake/replay-ids"
run_cluster up "${up_args[@]}" --dispatch-commit "$commit_ok" --browsertype-commit "$commit_bt"
((RC == 0)) || fail "up --browsertype-commit exited $RC"
run=$(jq -r .data.run "$fake/lock.json")
run_dir=$LOADTEST_CLUSTER_ROOT/$run
assert_dispatch_checker "the typing run's state.json"
jq -e --arg c "$commit_bt" --arg s "$(sha256sum <"$run_dir/browsertype" | cut -d' ' -f1)" '.browsertype == {commit: $c, sha256: $s}' \
  "$run_dir/state.json" >/dev/null || fail "state.json does not record the browsertype commit and binary's sha256: $(jq -c .browsertype "$run_dir/state.json")"
grep -qx -- "-C $(cd -- "$here/../../../.." && pwd) archive $commit_bt packages/envoy" "$fake/git.log" ||
  fail "up did not git archive packages/envoy of $commit_bt: $(cat "$fake/git.log")"
# Built in up's scratch directory before the lock, then moved to $run_dir/browsertype.
grep -qxE -- "GOWORK=off CGO_ENABLED=0 go build -buildvcs=false -o $LOADTEST_CLUSTER_ROOT/\.checker\.[^/]+/browsertype \./loadtest/browsertype" "$fake/go-browsertype.log" ||
  fail "up did not build a static browsertype with build_at_commit before the lock: $(cat "$fake/go-browsertype.log" 2>/dev/null)"
[ -x "$run_dir/browsertype" ] || fail "up did not move browsertype into $run_dir"
{ [ -s "$fake/go-dispatch.log" ] && [ -x "$run_dir/envoy-dispatch" ]; } || fail "up --browsertype-commit did not build the stored-order checker too"
[ -z "$(find "$run_dir" -maxdepth 1 -name '.build-src.*')" ] || fail "up left a build's scratch source in the run directory"
[ "$(grep -c -- "^-n $ns cp $run_dir/browsertype runner:/work/browsertype " "$fake/kubectl.log")" = 1 ] || fail "up did not copy browsertype into the runner"
dispatch_token=$(jq -r .secrets.dispatch_token "$run_dir/state.json")
run_cluster seed --namespace "$ns"
((RC == 0)) || fail "seed exited $RC"
# Five issues, out of key order; the step's sessions (400) cover them all.
jq -n '{projects: ["LGA"], issues: [3, 1, 5, 2, 4 | {key: "LGA-\(.)", project: "LGA", artifact_id: "20000000-0000-4000-8000-00000000000\(.)"}]}' >"$run_dir/seed.json"
for c in "--typing-rate 0|--typing-rate '0' is not a number" "--typing-peers x|--typing-peers 'x' is not a whole number" \
  "--typing-docs 0|--typing-docs '0' is not a whole number"; do
  read -ra words <<<"${c%%|*}"
  run_cluster step --namespace "$ns" bad 1 --typing "${words[@]}"
  { ((RC != 0)) && grep -qF -- "${c#*|}" "$tmp/out"; } || fail "step accepted --typing ${c%%|*}"
  [ ! -e "$run_dir/steps/bad" ] || fail "step --typing ${c%%|*} made its step directory"
done

# The step's documents: the 3 that loadgen plan-docs, over the step's own flags, says its
# in-window edits and uploads plan the most versions for (the fake plan-docs reads
# FAKE_PLAN_VERSIONS in the seed's order: LGA-3 40, LGA-1 12, LGA-5 7, LGA-2 30, LGA-4 60).
FAKE_PLAN_VERSIONS='40 12 7 30 60' run_cluster step --namespace "$ns" 10x-typing 10 --duration 1m --typing --typing-docs 3 --typing-peers 3 --typing-rate 2.5
((RC == 0)) || fail "step --typing exited $RC"
tdir=$run_dir/steps/10x-typing
want_docs=$(printf '20000000-0000-4000-8000-00000000000%s\n' 4 3 2)
grep -qxF -- "plan-docs -json -seed $run_dir/seed.json -sessions 400 -top 3 -events 40 -warmup 30s -duration 1m -rng-seed 1" "$fake/loadgen.log" ||
  fail "the step did not choose its typing documents with loadgen plan-docs over its own flags: $(grep '^plan-docs' "$fake/loadgen.log")"
[ "$(cat "$fake/runner/work/typing/10x-typing.docs")" = "$want_docs" ] ||
  fail "the step's typing documents are not the 3 plan-docs plans the most versions for: $(cat "$fake/runner/work/typing/10x-typing.docs" 2>/dev/null)"
! grep -q 'WARNING: step 10x-typing:' "$tmp/out" ||
  fail "a step whose 3rd typed document has 30 planned versions warned: $(grep 'WARNING: step 10x-typing:' "$tmp/out")"
grep -qxF -- "typing-10x-typing /work/browsertype -url http://dispatch.$ns.svc:8766 -identity-header X-Dispatch-User -person browsertype -artifacts-file /work/typing/10x-typing.docs -peers 3 -rate 2.5 -duration 8810s -seed 1 -protect Revision token" \
  "$fake/runner-starts" || fail "browsertype did not start with the step's flags: $(grep '^typing-' "$fake/runner-starts")"
# Its peers are people, not the copy's agent: the start line names -person and neither of the
# agent token's flags.
bt_start=$(grep -F 'typing-10x-typing /work/browsertype ' "$fake/runner-starts")
{ [[ $bt_start != *-token-file* ]] && [[ $bt_start != *-session* ]]; } ||
  fail "browsertype still starts with the agent token's flags: $bt_start"
[[ $bt_start == *" -person browsertype "* ]] || fail "browsertype's start line names no -person: $bt_start"
# No call of the typing path writes a credential of the copy into the runner.
# shellcheck disable=SC2016 # the runner script an older cluster.sh wrote the token with
! grep -qF 'cat >"$1/token"' "$fake/kubectl.log" ||
  fail "a kubectl call of the typing path wrote a token into the runner: $(grep -F 'cat >"$1/token"' "$fake/kubectl.log" | tail -n1)"
[ ! -e "$fake/runner/work/typing/token" ] ||
  fail "the typing path left a token in the runner: $(cat "$fake/runner/work/typing/token")"
# (browsertype's calls are those naming it, its job or its runner directory.) The step's own
# loadgen run reads the copy's credentials from the runner, which shows the record below can hold
# a job's; browser typing reads none (runner_start without -c).
grep -E 'browsertype|/work/typing|sh typing-' "$fake/kubectl.log" >"$tmp/typing-calls" || fail "kubectl.log holds no browsertype call"
! grep -qF -- "$dispatch_token" "$tmp/typing-calls" || fail "a browsertype kubectl call carries the agent token on its command line"
job_credentials step-10x-typing
! grep -q '^typing-' "$fake/runner-credentials" ||
  fail "a browsertype job was given the copy's credentials: $(grep '^typing-' "$fake/runner-credentials")"
! grep -rqF -- "$dispatch_token" "$tdir" || fail "a file under the step directory holds the agent token: $(grep -rlF -- "$dispatch_token" "$tdir")"
! grep -qF -- "$dispatch_token" "$tmp/out" || fail "step --typing printed the agent token"
# The order in kubectl.log: the document list copied in, browsertype's start, loadgen's start
# (its warm-up, then its window), the two stored-order commands, then browsertype's SIGTERM.
docs_at=$(line_of 'runner:/work/typing/10x-typing.docs') bt_at=$(line_of 'sh typing-10x-typing /work/browsertype ') lg_at=$(line_of ' sh step-10x-typing ')
so_at=$(line_of '/work/envoy-dispatch stored-order' last) kill_at=$(line_of 'kill -TERM' last)
grep -n -- 'kill -TERM' "$fake/kubectl.log" | tail -n1 | grep -qF 'sh typing-10x-typing' || fail "the SIGTERM did not go to typing-10x-typing"
((docs_at < bt_at && bt_at < lg_at && lg_at < so_at && so_at < kill_at)) ||
  fail "the order is not the document list, browsertype, loadgen, stored-order, SIGTERM (kubectl.log lines $docs_at, $bt_at, $lg_at, $so_at, $kill_at)"
# The typed documents first, one --artifact each, then the run over every document, both since the
# window start and both within the 7200 s bound.
mapfile -t so_calls < <(grep -F '/work/envoy-dispatch stored-order' "$fake/kubectl.log")
[ "${#so_calls[@]}" = 2 ] ||
  fail "a typing step ran ${#so_calls[@]} stored-order commands, not the typed documents' and then every document's: $(printf '%s\n' "${so_calls[@]}")"
mapfile -t want_docs_a <<<"$want_docs"
typed_args=$(printf -- ' --artifact %s' "${want_docs_a[@]}")
[[ ${so_calls[0]} == *" sh 7200 2026-10-28T10:00:00Z$typed_args" ]] ||
  fail "the first stored-order call is not the typed documents' within the bound: ${so_calls[0]}"
{ [[ ${so_calls[1]} =~ \ sh\ ([0-9]+)\ 2026-10-28T10:00:00Z$ ]] && ((BASH_REMATCH[1] > 0 && BASH_REMATCH[1] <= 7200)); } ||
  fail "the second stored-order call is not the run over every document within what is left of the bound: ${so_calls[1]}"
grep -qx 'stored-order: documents=2 clean=2 mismatched=0 refused=0 failed=0' "$tdir/stored-order-typed.txt" ||
  fail "stored-order-typed.txt does not hold the typed call's output: $(cat "$tdir/stored-order-typed.txt" 2>/dev/null)"
jq -e --argjson k "$checker" '. == $k + {exit: 0, since: "2026-10-28T10:00:00Z", documents: 2, clean: 2, mismatched: 0, refused: 0, failed: 0, unchecked: null}' \
  "$tdir/stored-order-typed.json" >/dev/null || fail "the typed call's stored-order-typed.json is wrong: $(cat "$tdir/stored-order-typed.json" 2>/dev/null)"
grep -qF 'step 10x-typing: stored-order over the 3 typed documents (envoy-dispatch of dispatch commit aaaaaaaaaaaa, renderer_matches true) since 2026-10-28T10:00:00Z: exit 0, documents=2 clean=2' "$tmp/out" ||
  fail "the typed stored-order call printed no line of its own"
grep -qx 'artifact=a peer=1 sent=38 skipped=0 errors=0 error=""' "$tdir/browsertype.txt" || fail "browsertype.txt does not hold browsertype's output"
jq -e --arg c "$commit_bt" --argjson d "$(jq -Rn '[inputs]' <<<"$want_docs")" \
  --argjson p "$(jq -nc --args '{($ARGS.positional[0]): 60, ($ARGS.positional[1]): 40, ($ARGS.positional[2]): 30}' "${want_docs_a[@]}")" \
  '. == {commit: $c, docs: $d, planned_versions: $p, peers: 3, rate: 2.5, exit: 0, sent: 78, skipped: 1, errors: 0}' "$tdir/browsertype.json" >/dev/null ||
  fail "browsertype.json is wrong: $(cat "$tdir/browsertype.json")"
grep -qF 'step 10x-typing: browsertype exit 0: sent=78 skipped=1 errors=0' "$tmp/out" || fail "step --typing did not print browsertype's sums"
[ ! -f "$tdir/step-failed.json" ] || fail "a typing step was marked failed: $(cat "$tdir/step-failed.json")"

# --typing-docs 20 over a seed of 5 documents: one warning line, since the 20th has no planned
# version and INFRA-707's acceptance 2 needs 10 of every typed document.
FAKE_TYPING_RC=1 FAKE_PLAN_VERSIONS='40 12 7 30 60' run_cluster step --namespace "$ns" 10x-typing-err 10 --duration 1m --typing
((RC == 0)) || fail "step --typing with a peer error exited $RC"
grep -qF 'WARNING: step 10x-typing-err: typed document number 20 has 0 planned versions, under the 10 versions INFRA-707'"'"'s acceptance 2 needs of every typed document (loadgen plan-docs named 5 documents of --typing-docs 20); the step runs on' "$tmp/out" ||
  fail "a step whose 20th typed document has no planned version did not warn: $(grep WARNING "$tmp/out")"
grep -q '^typing-10x-typing-err .* -peers 2 -rate 5 ' "$fake/runner-starts" || fail "step --typing's defaults are not 2 peers at 5 keystrokes/s"
jq -e '.exit == 1 and .errors == 1 and .sent == 78 and (.docs | length) == 5 and (.planned_versions | length) == 5
  and .planned_versions["20000000-0000-4000-8000-000000000005"] == 7' "$run_dir/steps/10x-typing-err/browsertype.json" >/dev/null ||
  fail "browsertype.json with a peer error is wrong: $(cat "$run_dir/steps/10x-typing-err/browsertype.json")"

FAKE_QUIET=1 run_cluster replay-prepare --namespace "$ns" --manifest "$seeded"
((RC == 0)) || fail "replay-prepare for the typing replay exited $RC"
run_cluster replay --namespace "$ns" r16-typing --to 5m --typing --typing-docs 2
((RC == 0)) || fail "replay --typing exited $RC"
grep -qF -- "-d dispatch -v ON_ERROR_STOP=1 -At -c select logged_id, local_id from public.loadtest_replay_ids where kind = 'artifact'" "$fake/kubectl.log" ||
  fail "replay --typing did not read public.loadtest_replay_ids from database dispatch"
jq -e --arg a "$typing_l1" --arg b "$typing_l2" '.docs == [$a, $b] and .exit == 0 and .planned_versions == null' "$run_dir/steps/r16-typing/browsertype.json" >/dev/null ||
  fail "replay --typing did not type into the 2 documents the window writes most, with no planned versions: $(cat "$run_dir/steps/r16-typing/browsertype.json")"
mapfile -t so_calls < <(grep -F '/work/envoy-dispatch stored-order' "$fake/kubectl.log" | tail -n2)
[[ ${so_calls[0]} == *" --artifact $typing_l1 --artifact $typing_l2" && ${so_calls[1]} != *--artifact* ]] ||
  fail "replay --typing did not run the typed documents' stored-order call first: $(printf '%s\n' "${so_calls[@]}")"
bt_at=$(line_of 'sh typing-r16-typing /work/browsertype ') lg_at=$(line_of ' sh replay-r16-typing ') kill_at=$(line_of 'kill -TERM' last)
so_at=$(line_of '/work/envoy-dispatch stored-order' last)
((bt_at < lg_at && lg_at < so_at && so_at < kill_at)) || fail "replay --typing's order is not browsertype, loadgen, stored-order, SIGTERM"

run_cluster step --namespace "$ns" plain 1 --duration 1m
((RC == 0)) || fail "step plain exited $RC"
{ [ ! -e "$run_dir/steps/plain/browsertype.json" ] && ! grep -q '^typing-plain ' "$fake/runner-starts"; } || fail "a step without --typing ran browsertype"
run_cluster collect --namespace "$ns"
((RC == 0)) || fail "collect of the typing run exited $RC"
grep -qF "built from commit $commit_bt" "$run_dir/STORED-ORDER.md" || fail "STORED-ORDER.md does not name the browsertype commit"
sed -n '/^| --- /,$p' "$run_dir/STORED-ORDER.md" | tail -n +2 | awk -F' [|] ' '{ print $1 " " $(NF - 6) " " $NF }' >"$tmp/typing-column"
printf '%s\n' '| 10x-typing 2 78 |' '| 10x-typing-err 2 78 |' '| r16-typing 2 78 |' '| plain none none |' | diff -u - "$tmp/typing-column" >&2 ||
  fail "STORED-ORDER.md's typed documents and typing columns are not each step's typed count and sent updates, or none"
[ "$(logged_steps 'curves -out')" = plain ] || fail "collect's curves took a typing step: '$(logged_steps 'curves -out')'"
run_cluster down --namespace "$ns"
((RC == 0)) || fail "down of the typing run exited $RC"
pass "up --browsertype-commit builds browsertype; step and replay --typing start it before loadgen as people (-identity-header, -person, no token anywhere), type into the documents their own writes plan the most versions for, stop it after the stored-order commands, and record browsertype.txt and browsertype.json; a peer error is no step failure; collect's STORED-ORDER.md has the typed and typing columns and its curves leave typing steps out"
}

part_open_docs() {

# ---- (ii) the open-documents drive -------------------------------------------------------------------

local mix rows run job dispatch_token mark odir sdir rdir create_line delete_line create_at delete_at
local reset_at start_at hold_at lg_at rc_at term_at copy_at so_at start want words c writes curves s part
local step_pid sampler_pid repair_line pod_del_line rollout_line leftovers move_sql check_line move_line start_line
mix=$here/../open-docs-2026-11-30.json
rows=$(jq '.rows | length' "$mix")
# The drive's waits poll every 10 s (1 s after SIGTERM); the fake sleep makes each poll's nap fast.
export FAKE_FAST_SLEEP="1 10"
# dispatch_memory_in FILE: the envoy-dispatch container's memory request and limit, in that order,
# in the last render of manifests/dispatch.yaml that FILE holds.
dispatch_memory_in() {
  awk '/^        - name: / { on = ($3 == "envoy-dispatch"); if (on) mem = "" }
    on && $1 == "memory:" { mem = mem (mem == "" ? "" : " ") $2 } END { print mem }' "$1"
}
# job_doc: the last Job (manifests/drive.yaml) the fake kubectl created.
job_doc() { awk '/^# drive\.yaml:/ { doc = ""; on = 1 } on { doc = doc $0 "\n" } /^---$/ { on = 0 } END { printf "%s", doc }' "$fake/created.yaml"; }
# job_at WHAT FIELD: the kubectl.log line (FIELD 2) or the epoch second (FIELD 3) of the drive's
# Job's last create or delete (drive-job.log).
job_at() { awk -v w="$1" -v f="$2" '$1 == w { v = $f } END { print v }' "$fake/drive-job.log" 2>/dev/null; }
# od_line MARK PATTERN [first|last]: the line number in kubectl.log of PATTERN's first (or last)
# match after line MARK.
od_line() {
  local n
  n=$(awk -v m="$1" -v p="$2" -v w="${3:-first}" 'NR > m && index($0, p) { n = NR; if (w == "first") exit } END { if (n) print n }' "$fake/kubectl.log")
  [ -n "$n" ] || fail "kubectl.log has no '$2' after line $1"
  printf '%s\n' "$n"
}
# no_drive_secrets: the drive's pod holds no token directory any more.
# shellcheck disable=SC2329 # wait_for calls it by name
no_drive_secrets() { ! compgen -G "$fake/drive/work/secrets/drive.*" >/dev/null; }
# drive_sampled_in_job DIR FROM TO: every line of DIR/drive-cgroup.jsonl is the role drive's,
# sampled at or after FROM and at or before TO (epoch seconds: its Job's create and delete), and
# one of them is a good sample of its container with memory.max 8Gi.
drive_sampled_in_job() {
  jq -se --argjson from "${2%.*}" --argjson to "$((${3%.*} + 1))" '
    all(.[]; .role == "drive" and ((.at | sub("\\.[0-9]+Z$"; "Z") | fromdateiso8601) as $t | $t >= $from and $t <= $to))
    and any(.[]; .error == "" and .pod == "drive-x7k2p" and .container == "drive" and .memory_max == "8589934592")' "$1/drive-cgroup.jsonl" >/dev/null
}

# The sampler reads each container's memory.max: the fake container's block holds it and
# parse_samples writes it as memory_max; a hand block whose memory.max reads max (cgroup v2's word
# for no limit: "The default is 'max'") gives "max", and one whose text is neither digits nor max
# an error line; SAMPLE_SCRIPT itself, run once over a cgroup directory of this test's, reads it,
# and over one without memory.max writes an error line whose memory_max is "". Then the quiet
# check reads lines that hold memory_max, as the sampler now writes every line.
(
  # shellcheck source=packages/envoy/loadtest/cluster/cluster.sh
  source "$cluster"
  NS=$ns
  CLUSTER_ROOT=$tmp/root-od-sampler
  set_run lt-20261202t120000-abcd
  mkdir -p "$RUN_DIR/tmp"
  write_pods 0
  out=$RUN_DIR/cgroup.jsonl
  FAKE_SAMPLE=1 sample_role_once dispatch "$out"
  head -n1 "$out" | jq -e '.role == "dispatch" and .container == "envoy-dispatch" and .memory_max == "34359738368"
    and .memory_current == 1048576 and .error == ""' >/dev/null ||
    fail "the sampler's line holds no memory_max of the container's memory.max: $(head -n1 "$out")"
  : >"$out"
  printf 'usage_usec 1\nthrottled_usec 0\ncpu_max max 100000\nmemory_current 2\ninactive_file 0\nmemory_max max\nend\n' |
    parse_samples dispatch dispatch-pod-a envoy-dispatch "$out"
  jq -e '.memory_max == "max" and .usage_usec == 1 and .error == ""' "$out" >/dev/null ||
    fail "a block whose memory.max reads max did not give memory_max \"max\": $(cat "$out")"
  : >"$out"
  printf 'usage_usec 1\nthrottled_usec 0\ncpu_max max 100000\nmemory_current 2\ninactive_file 0\nmemory_max 12abc\nend\n' |
    parse_samples dispatch dispatch-pod-a envoy-dispatch "$out"
  jq -e '.memory_max == "" and .usage_usec == null and (.error | contains("memory.max=12abc"))' "$out" >/dev/null ||
    fail "a block whose memory.max is neither digits nor max is not an error line: $(cat "$out")"
  cg=$tmp/od-cgroup
  mkdir -p "$cg"
  printf 'usage_usec 5000\nuser_usec 3000\nthrottled_usec 7\n' >"$cg/cpu.stat"
  echo '400000 100000' >"$cg/cpu.max"
  echo 4096 >"$cg/memory.current"
  printf 'anon 1\ninactive_file 1024\n' >"$cg/memory.stat"
  echo 8589934592 >"$cg/memory.max"
  once=${SAMPLE_SCRIPT//\/sys\/fs\/cgroup/$cg}
  once=${once/sleep 5/break}
  : >"$out"
  sh -c "$once" 2>/dev/null | parse_samples drive drive-x7k2p drive "$out"
  jq -e '.memory_max == "8589934592" and .usage_usec == 5000 and .throttled_usec == 7 and .memory_current == 4096
    and .inactive_file == 1024 and .cpu_max == "400000 100000" and .error == ""' "$out" >/dev/null ||
    fail "SAMPLE_SCRIPT did not read memory.max into memory_max: $(cat "$out")"
  rm -f -- "$cg/memory.max"
  : >"$out"
  sh -c "$once" 2>/dev/null | parse_samples drive drive-x7k2p drive "$out"
  jq -e '.memory_max == "" and .usage_usec == null and .memory_current == null and (.error | contains("memory.max is not readable"))' "$out" >/dev/null ||
    fail "an unreadable memory.max did not give an error line whose memory_max is \"\": $(cat "$out")"
  pass "the sampler's line holds memory_max, the text of memory.max: digits, or max for a block that reads max; a memory.max of another text, and one that is not readable, give an error line with memory_max \"\""
  # One block of SAMPLE_SCRIPT's output from the copy's envoy-dispatch container, captured once
  # (testdata/opendocs/README.md), from a copy whose Dispatch has a 32Gi limit: parse_samples
  # writes one good line of the block's numbers.
  : >"$out"
  parse_samples dispatch dispatch-pod-a envoy-dispatch "$out" <"$here/../testdata/opendocs/cgroup-sample.txt"
  [ "$(wc -l <"$out")" -eq 1 ] && grep -qF '"memory_max":"34359738368"' "$out" &&
    jq -e '.role == "dispatch" and .pod == "dispatch-pod-a" and .container == "envoy-dispatch" and .usage_usec == 282813847
      and .throttled_usec == 3428 and .cpu_max == "1600000 100000" and .memory_current == 5003374592
      and .inactive_file == 4096 and .memory_max == "34359738368" and .error == ""' "$out" >/dev/null ||
    fail "the sampler did not parse the copy's captured block into one good line of its numbers: $(cat "$out")"
  pass "the sampler parses the copy's captured block"
  for at in 2099-01-01T00:00:00.000000Z 2099-01-01T00:00:40.000000Z; do
    printf '{"at":"%s","role":"dispatch","pod":"dispatch-5d9c","container":"envoy-dispatch","usage_usec":5000000,"throttled_usec":0,"cpu_max":"1600000 100000","memory_current":1048576,"inactive_file":0,"memory_max":"34359738368","error":""}\n' "$at"
  done >"$out"
  (wait_dispatch_quiet) >"$tmp/od-quiet.out" 2>&1 || fail "wait_dispatch_quiet did not end on two idle lines that hold memory_max: $(cat "$tmp/od-quiet.out")"
  grep -qF 'Dispatch is quiet: 0 cores over 30 s' "$tmp/od-quiet.out" || fail "wait_dispatch_quiet did not read the idle lines: $(cat "$tmp/od-quiet.out")"
)
pass "wait_dispatch_quiet reads Dispatch's cores from sampler lines that hold memory_max"

# up --dispatch-memory: refused, naming the flag and the value, before anything is created or
# built, for a value that is not a whole number of Gi from 1 to 96.
reset_fake
export LOADTEST_CLUSTER_ROOT=$tmp/root-open-docs
for bad in 0Gi 97Gi 21G; do
  run_cluster up "${up_args[@]}" --dispatch-commit "$commit_ok" --dispatch-memory "$bad"
  ((RC != 0)) || fail "up accepted --dispatch-memory $bad"
  grep -qF "up: --dispatch-memory '$bad' is not a whole number of Gi from 1 to 96" "$tmp/out" ||
    fail "up's refusal of --dispatch-memory $bad does not name the flag and the value: $(cat "$tmp/out")"
  checker_refused "--dispatch-memory $bad"
done
pass "up refuses --dispatch-memory 0Gi, 97Gi and 21G, naming the flag and the value, before any kubectl call creates anything"

# up --dispatch-memory 21Gi, under a session (the drive's Job carries it below): Dispatch's
# request and limit, and state.json's dispatch_memory.
OMP_SESSION_ID=$session_id run_cluster up "${up_args[@]}" --dispatch-commit "$commit_ok" --dispatch-memory 21Gi
((RC == 0)) || fail "up --dispatch-memory 21Gi exited $RC"
run=$(jq -r .data.run "$fake/lock.json")
run_dir=$LOADTEST_CLUSTER_ROOT/$run
[ "$(jq -r .dispatch_memory "$run_dir/state.json")" = 21Gi ] ||
  fail "state.json does not keep --dispatch-memory 21Gi: $(jq -c .dispatch_memory "$run_dir/state.json")"
[ "$(dispatch_memory_in "$fake/applied.yaml")" = "21Gi 21Gi" ] ||
  fail "up --dispatch-memory 21Gi did not render 21Gi as Dispatch's memory request and limit: $(dispatch_memory_in "$fake/applied.yaml")"
pass "up --dispatch-memory 21Gi renders 21Gi as Dispatch's memory request and limit, and state.json keeps it"

: >"$fake/applied.yaml"
run_cluster redeploy --namespace "$ns" --dispatch-commit "$commit_ok"
((RC == 0)) || fail "redeploy exited $RC"
[ "$(dispatch_memory_in "$fake/applied.yaml")" = "21Gi 21Gi" ] ||
  fail "redeploy did not render state.json's 21Gi as Dispatch's memory request and limit: $(dispatch_memory_in "$fake/applied.yaml")"
pass "redeploy renders state.json's dispatch_memory 21Gi again"

# A state.json from before dispatch_memory renders today's 32Gi.
jq 'del(.dispatch_memory)' "$run_dir/state.json" >"$tmp/od-state.json"
cat -- "$tmp/od-state.json" >"$run_dir/state.json"
: >"$fake/applied.yaml"
run_cluster redeploy --namespace "$ns" --dispatch-commit "$commit_ok"
((RC == 0)) || fail "redeploy of a state.json with no dispatch_memory exited $RC"
[ "$(dispatch_memory_in "$fake/applied.yaml")" = "32Gi 32Gi" ] ||
  fail "a state.json with no dispatch_memory did not render 32Gi: $(dispatch_memory_in "$fake/applied.yaml")"
jq '.dispatch_memory = "21Gi"' "$run_dir/state.json" >"$tmp/od-state.json"
cat -- "$tmp/od-state.json" >"$run_dir/state.json"
pass "a state.json with no dispatch_memory renders Dispatch's memory request and limit as 32Gi"

# manifests/drive.yaml renders from the run's state.json and a deadline: a batch/v1 Job of the
# run's labels on itself and its pod, the runner's image, no retry, the deadline in
# activeDeadlineSeconds and in its container's sleep, 4 CPU / 8Gi request = limit, /work an
# emptyDir, no service account token and no service links; a deadline of another shape is refused.
(
  # shellcheck source=packages/envoy/loadtest/cluster/cluster.sh
  source "$cluster"
  NS=$ns
  set_run "$run"
  mapfile -t values < <(manifest_values)
  job=$(render_manifest "$here/manifests/drive.yaml" "${values[@]}" DRIVE_DEADLINE=5400) || fail "drive.yaml did not render"
  ! grep -qE '__[A-Z][A-Z0-9_]*__' <<<"$job" || fail "drive.yaml keeps a placeholder once rendered: $job"
  for want in 'apiVersion: batch/v1' 'kind: Job' '  name: drive' "  namespace: $ns" '  backoffLimit: 0' '  activeDeadlineSeconds: 5400' \
    '      restartPolicy: Never' '      automountServiceAccountToken: false' '      enableServiceLinks: false' \
    "          image: $(state .images.runner)" '          command: [sleep, "5400"]' '              mountPath: /work' '          emptyDir:'; do
    grep -qxF -- "$want" <<<"$job" || fail "drive.yaml renders no line '$want': $job"
  done
  for want in 'app.kubernetes.io/part-of: dispatch-loadtest' "dispatch-loadtest/run: $run" 'dispatch-loadtest/role: drive' \
    "theorem.dev/omp-session: \"$session_id\""; do
    [ "$(grep -cF -- "$want" <<<"$job")" = 2 ] || fail "drive.yaml does not label both the Job and its pod with '$want': $job"
  done
  { [ "$(grep -cxF '              cpu: "4"' <<<"$job")" = 2 ] && [ "$(grep -cxF '              memory: 8Gi' <<<"$job")" = 2 ] &&
    [ "$(grep -cxF '              ephemeral-storage: 5Gi' <<<"$job")" = 2 ]; } ||
    fail "drive.yaml's container does not request and limit 4 CPU, 8Gi and 5Gi of ephemeral storage: $job"
  for bad in 0 9x; do
    refusal=$( (render_manifest "$here/manifests/drive.yaml" "${values[@]}" "DRIVE_DEADLINE=$bad") 2>&1) &&
      fail "drive.yaml rendered a deadline of '$bad'"
    [[ $refusal == *"DRIVE_DEADLINE value '$bad' is not a valid drive_deadline"* ]] ||
      fail "the refusal of a deadline of '$bad' does not name it: $refusal"
  done
)
pass "drive.yaml renders a batch/v1 Job of the run's labels on the Job and its pod, the runner's image, backoffLimit 0, the deadline as activeDeadlineSeconds and its container's sleep, 4 CPU / 8Gi request = limit and /work an emptyDir; a deadline of another shape is refused"

run_cluster seed --namespace "$ns"
((RC == 0)) || fail "seed exited $RC"
dispatch_token=$(jq -r .secrets.dispatch_token "$run_dir/state.json")

# open-docs refuses, before it touches the copy, what it cannot run.
mark=$(own_calls_mark)
mkdir -p "$run_dir/steps/od-exists"
for c in "od-bad|open-docs: --multiple is required" \
  "od-bad --multiple 0|open-docs: --multiple '0' is not a whole number from 1 to 100" \
  "od-bad --multiple 101|open-docs: --multiple '101' is not a whole number from 1 to 100" \
  "od-bad --multiple x|open-docs: --multiple 'x' is not a whole number from 1 to 100" \
  "od-bad --multiple 1 --warmup 5|open-docs: --warmup '5' is not 0 or a whole number of s, m or h" \
  "od-bad --multiple 1 --duration 0m|open-docs: --duration '0m' is not a whole number of s, m or h" \
  "od-bad --multiple 1 --updates-per-minute 0|open-docs: --updates-per-minute '0' is not a number of updates per minute above 0" \
  "bad/name --multiple 1|step name 'bad/name' may hold only" \
  "od-exists --multiple 1|$run_dir/steps/od-exists exists"; do
  read -ra words <<<"${c%%|*}"
  run_cluster open-docs --namespace "$ns" "${words[@]}"
  { ((RC != 0)) && grep -qF -- "${c#*|}" "$tmp/out"; } || fail "open-docs ${c%%|*} was not refused naming '${c#*|}': $(cat "$tmp/out")"
done
FAKE_METADATA_FAIL=1 run_cluster open-docs --namespace "$ns" od-bad --multiple 1
{ ((RC != 0)) && grep -qF 'from the metadata server' "$tmp/out"; } ||
  fail "open-docs on a pod whose metadata server names no project was not refused: $(cat "$tmp/out")"
writes=$(own_calls_since "$mark" | grep -E -- "^-n $ns (create|apply|scale|delete|exec|cp) " || true)
[ -z "$writes" ] || fail "open-docs touched the copy before a refusal: $writes"
[ ! -e "$run_dir/steps/od-bad" ] || fail "a refused open-docs made its step directory"
rmdir -- "$run_dir/steps/od-exists"
pass "open-docs refuses a missing or out-of-range --multiple, a --warmup or --duration of another shape, --updates-per-minute 0, a bad step name, a step directory that exists and a pod whose metadata server names no project, before it touches the copy"

# open-docs: the drive's Job, the token, the drive's flags, the copy back before the delete.
mark=$(wc -l <"$fake/kubectl.log")
odir=$run_dir/steps/od-pass
FAKE_DRIVE_SAMPLED=$odir/drive-cgroup.jsonl run_cluster open-docs --namespace "$ns" od-pass --multiple 2 --warmup 1m --duration 2m --updates-per-minute 0.5
((RC == 0)) || fail "open-docs od-pass exited $RC"
[ ! -e "$odir/step-failed.json" ] || fail "a drive that ended on its own left a step failure: $(cat "$odir/step-failed.json")"
job=$(job_doc)
for want in 'kind: Job' '  activeDeadlineSeconds: 1980' '          command: [sleep, "1980"]'; do
  grep -qxF -- "$want" <<<"$job" || fail "open-docs created no Job of the drive's deadline (1m + 2m + 30 min) with '$want': $job"
done
for want in 'app.kubernetes.io/part-of: dispatch-loadtest' "dispatch-loadtest/run: $run" 'dispatch-loadtest/role: drive' \
  "theorem.dev/omp-session: \"$session_id\""; do
  [ "$(grep -cF -- "$want" <<<"$job")" = 2 ] || fail "the drive's Job and its pod do not both carry '$want': $job"
done
create_line=$(job_at create 2) delete_line=$(job_at delete 2) create_at=$(job_at create 3) delete_at=$(job_at delete 3)
((mark < create_line && create_line < delete_line)) || fail "open-docs did not create the drive's Job and then delete it (kubectl.log lines $create_line, $delete_line)"
grep -qxF -- "-n $ns cp $run_dir/loadgen drive-x7k2p:/work/loadgen -c drive" "$fake/kubectl.log" ||
  fail "open-docs did not copy the run's loadgen into the drive's pod"
cmp -s -- "$mix" "$fake/drive/work/open-docs-2026-11-30.json" || fail "open-docs did not copy the reading file into the drive's pod"
start=$(awk -v m="$mark" 'NR > m && index($0, " exec -i drive-x7k2p -c drive -- sh -c ") && index($0, "/work/loadgen open-docs ")' "$fake/kubectl.log" | tail -n1)
want=" sh (/work/secrets/drive\\.[0-9a-f]{16}) /work/loadgen open-docs -url http://dispatch\\.$ns\\.svc:8766 -multiple 2 -mix /work/open-docs-2026-11-30\\.json -project LGD -token-file (/work/secrets/drive\\.[0-9a-f]{16})/dispatch-token -warmup 1m -duration 2m -updates-per-minute 0\\.5 -out /work/out$"
{ [[ $start =~ $want ]] && [ "${BASH_REMATCH[1]}" = "${BASH_REMATCH[2]}" ]; } ||
  fail "open-docs did not start loadgen open-docs in the drive's pod, on an exec given its standard input, with the drive's flags and its token's file in the directory that start claims: $start"
grep -qxF -- "600 700 $dispatch_token" "$fake/drive-credentials" ||
  fail "the drive did not read the copy's Dispatch agent token from a file of mode 600 in a directory of mode 700: $(cat "$fake/drive-credentials" 2>/dev/null)"
! grep -qF -- "$dispatch_token" "$fake/kubectl.log" || fail "a kubectl call carries the copy's Dispatch agent token as an argument: $(grep -F -- "$dispatch_token" "$fake/kubectl.log" | head -n1)"
! grep -qF -- "$dispatch_token" "$tmp/out" || fail "open-docs printed the copy's Dispatch agent token"
! grep -rqF -- "$dispatch_token" "$odir" || fail "a file of the step directory holds the copy's Dispatch agent token: $(grep -rlF -- "$dispatch_token" "$odir")"
wait_for "the drive's token directory to be removed once the drive ended" no_drive_secrets
cmp -s -- "$fake/drive/work/out/open-docs.json" "$odir/open-docs.json" || fail "open-docs did not copy the drive's report back"
grep -qx 'open-docs: holding 70 documents, 98 sockets' "$odir/open-docs.log" || fail "open-docs did not copy the drive's log back: $(cat "$odir/open-docs.log" 2>/dev/null)"
copy_at=$(od_line "$mark" "exec drive-x7k2p -c drive -- cat /work/out/open-docs.json" last)
((copy_at < delete_line)) || fail "the drive's report was read (kubectl.log line $copy_at) after its Job was deleted (line $delete_line)"
pass "open-docs creates the drive's Job with the run's labels and the session, copies loadgen and the reading file into its pod, gives it the token on an exec's standard input (a file of mode 600 in a directory of mode 700, removed once the drive ends) and never as an argument, starts loadgen open-docs with the drive's flags, and copies the report and log back before it deletes the Job"

# open-docs: the series, the judge with the target M × rows, REPORT.md, and the judge's status.
grep -qxF -- "open-docs-series -cgroup $run_dir/cgroup.jsonl -role dispatch -drive $odir/open-docs.json -project example-project -namespace $ns -run $run -snapshot-before $odir/containers-before.tsv -snapshot-after $odir/containers-after.tsv -out $odir" "$fake/loadgen.log" ||
  fail "open-docs did not run open-docs-series over the drive's report, the run's cgroup.jsonl, the metadata server's project and the two snapshots: $(grep '^open-docs-series' "$fake/loadgen.log")"
grep -qxF -- "open-docs-judge -series $odir/series.json -target $((2 * rows)) -out $odir" "$fake/loadgen.log" ||
  fail "open-docs did not run open-docs-judge with the target 2 × $rows: $(grep '^open-docs-judge' "$fake/loadgen.log")"
for f in reset.json containers-before.tsv containers-after.tsv open-docs.json open-docs.log drive-cgroup.jsonl series.json judge.txt open-docs-judge.json REPORT.md; do
  [ -f "$odir/$f" ] || fail "open-docs wrote no $f into its step directory: $(ls "$odir")"
done
grep -qx od-pass "$run_dir/phases/open-docs" || fail "open-docs did not record its step in the phase open-docs"
for want in "a target of $((2 * rows)) documents. Verdict: pass" \
  '| 2026-12-02T10:05:00Z | 70 | 72 | 100% |' '| 2026-12-02T11:05:00Z | 69 | 71 | 98.57% |' \
  '| dispatch-5d9c | running | 2147483648 | 34359738368 | 6.25% | 2026-12-02T11:05:00Z |' \
  'peak working set 1073737728 bytes of its limit of 8589934592 (12.5%)' \
  '| size: under 4 KiB | 12 | 15 | 24 | 30 | 24 | 30 |' '| sockets: 7 or more sockets | 1 | - | 2 | - | 2 | 14 |' \
  'verdict: PASS'; do
  grep -qF -- "$want" "$odir/REPORT.md" || fail "REPORT.md holds no '$want': $(cat "$odir/REPORT.md")"
done
FAKE_JUDGE_RC=1 run_cluster open-docs --namespace "$ns" od-miss --multiple 1 --warmup 1m --duration 2m
((RC == 1)) || fail "open-docs whose judge missed exited $RC, not 1"
for f in series.json judge.txt open-docs-judge.json REPORT.md; do
  [ -f "$run_dir/steps/od-miss/$f" ] || fail "open-docs whose judge missed wrote no $f"
done
grep -qF 'Verdict: fail' "$run_dir/steps/od-miss/REPORT.md" || fail "the REPORT.md of a miss does not say so: $(cat "$run_dir/steps/od-miss/REPORT.md")"
grep -qxF -- "open-docs-judge -series $run_dir/steps/od-miss/series.json -target $rows -out $run_dir/steps/od-miss" "$fake/loadgen.log" ||
  fail "open-docs --multiple 1 did not judge against the target $rows"
pass "open-docs runs open-docs-series and open-docs-judge with the target M × the reading's $rows rows, writes REPORT.md (the series against the target, each process's peak against its limit, the drive's own peak, the mix held beside the reading's), and exits with the judge's status: 0 on a pass, 1 on a miss, after every file is written"

drive_sampled_in_job "$odir" "$create_at" "$delete_at" ||
  fail "the drive's samples are not all the role drive's, taken while its Job ran (from $create_at to $delete_at), with one good one: $(cat "$odir/drive-cgroup.jsonl")"
! grep -qsF '"role":"drive"' "$run_dir/cgroup.jsonl" || fail "the run's cgroup.jsonl holds a line of the role drive: $(grep -F '"role":"drive"' "$run_dir/cgroup.jsonl" | head -n1)"
pass "the drive's container is sampled as the role drive only while its Job runs, into its step's drive-cgroup.jsonl and never the run's cgroup.jsonl"

# step --open-docs: the drive after the reset and before loadgen run, which starts only once the
# drive holds; the drive stopped after the load and before the stored-order check.
mark=$(wc -l <"$fake/kubectl.log")
sdir=$run_dir/steps/od-step
FAKE_DRIVE_HOLD=1 run_cluster step --namespace "$ns" od-step 1 --duration 1m --open-docs 1
((RC == 0)) || fail "step --open-docs exited $RC"
reset_at=$(od_line "$mark" 'create database dispatch template dispatch_seed')
create_line=$(job_at create 2) delete_line=$(job_at delete 2) create_at=$(job_at create 3) delete_at=$(job_at delete 3)
start_at=$(od_line "$mark" '/work/loadgen open-docs ')
hold_at=$(od_line "$start_at" 'exec drive-x7k2p -c drive -- sh -c if [ -f /work/logs/drive.rc ]')
lg_at=$(od_line "$mark" ' sh step-od-step ')
rc_at=$(od_line "$mark" 'cat /work/logs/step-od-step.rc' last)
term_at=$(od_line "$mark" "exec drive-x7k2p -c drive -- sh -c pid=\$(cat /work/logs/drive.pid")
so_at=$(od_line "$mark" '/work/envoy-dispatch stored-order')
((reset_at < create_line && create_line < start_at && start_at < hold_at && hold_at < lg_at && lg_at < rc_at && rc_at < term_at && term_at < delete_line && delete_line < so_at)) ||
  fail "step --open-docs's order is not the reset, the drive's Job, its start, its holding line, loadgen run, its end, the drive's SIGTERM, the Job's delete, the stored-order check (kubectl.log lines $reset_at, $create_line, $start_at, $hold_at, $lg_at, $rc_at, $term_at, $delete_line, $so_at)"
[ -f "$fake/drive-term" ] || fail "the drive beside the step was not sent its SIGTERM"
start=$(sed -n "${start_at}p" "$fake/kubectl.log")
[[ $start == *" -multiple 1 -mix /work/open-docs-2026-11-30.json -project LGD -token-file "*" -warmup 5m -duration 710s -updates-per-minute 1 -out /work/out" ]] ||
  fail "the drive beside a 1 min step does not hold 5 min of warm-up and the step's 30 s, 1 min and 20 s and 10 min more in LGD: $start"
grep -qxF '  activeDeadlineSeconds: 2810' <<<"$(job_doc)" || fail "the drive's Job beside the step has no deadline of 5 min + 710 s + 30 min: $(job_doc)"
grep -qxF -- "open-docs-series -cgroup $run_dir/cgroup.jsonl -role dispatch -drive $sdir/open-docs.json -project example-project -namespace $ns -run $run -snapshot-before $sdir/containers-before.tsv -snapshot-after $sdir/containers-after.tsv -from 2026-10-28T10:00:00Z -to 2026-10-28T10:01:00Z -out $sdir" "$fake/loadgen.log" ||
  fail "step --open-docs did not run open-docs-series over the load's window from meta.json: $(grep '^open-docs-series' "$fake/loadgen.log" | tail -n1)"
grep -qxF -- "open-docs-judge -series $sdir/series.json -target $rows -out $sdir" "$fake/loadgen.log" ||
  fail "step --open-docs did not run open-docs-judge with the target and no measured window: $(grep '^open-docs-judge' "$fake/loadgen.log" | tail -n1)"
for f in open-docs.json open-docs.log drive-cgroup.jsonl series.json judge.txt open-docs-judge.json REPORT.md stored-order.json summary.json; do
  [ -f "$sdir/$f" ] || fail "step --open-docs wrote no $f: $(ls "$sdir")"
done
[ ! -f "$sdir/step-failed.json" ] || fail "step --open-docs whose drive passed failed: $(cat "$sdir/step-failed.json")"
drive_sampled_in_job "$sdir" "$create_at" "$delete_at" ||
  fail "the drive beside the step was not sampled only while its Job ran (from $create_at to $delete_at): $(cat "$sdir/drive-cgroup.jsonl")"
FAKE_DRIVE_HOLD=1 FAKE_JUDGE_RC=1 run_cluster step --namespace "$ns" od-step-miss 1 --duration 1m --open-docs 1
((RC == 0)) || fail "a step whose drive's judge missed exited $RC; the step's own after-work goes on"
jq -e '[.reasons[] | select(.kind == "open_docs")] | length == 1' "$run_dir/steps/od-step-miss/step-failed.json" >/dev/null ||
  fail "a miss of the drive beside a step is no step failure of kind open_docs: $(cat "$run_dir/steps/od-step-miss/step-failed.json" 2>/dev/null)"
# A drive that ends before it holds ends the wait, naming its log, and the step sends no load.
FAKE_DRIVE_NO_HOLD=1 FAKE_DRIVE_RC=1 run_cluster step --namespace "$ns" od-dead 1 --duration 1m --open-docs 1
((RC != 0)) || fail "a step whose drive ended before it held its documents exited 0"
grep -qF -- "$run_dir/steps/od-dead/open-docs.log" "$tmp/out" || fail "the wait for the holding line did not name the drive's log: $(cat "$tmp/out")"
grep -qx 'open-docs: seeding 35 documents' "$run_dir/steps/od-dead/open-docs.log" || fail "the log of a drive that ended first was not copied back"
! grep -q '^step-od-dead ' "$fake/runner-starts" || fail "a step whose drive never held its documents started loadgen run"
jq -e '[.reasons[] | select(.kind == "open_docs")] | length == 1' "$run_dir/steps/od-dead/step-failed.json" >/dev/null ||
  fail "a step whose drive never held is no step failure of kind open_docs: $(cat "$run_dir/steps/od-dead/step-failed.json" 2>/dev/null)"
[ ! -f "$fake/pods.role.drive.json" ] || fail "the Job of a drive that ended first was not deleted"
pass "step --open-docs starts the drive's Job after the reset and before loadgen run, which starts once the drive holds, stops it with SIGTERM after the load and deletes it before the stored-order check, and judges it over the load's window; a miss, and a drive that ends before it holds (its log named, no load sent), are step failures of kind open_docs"

# A later step with no drive: its cgroup-merge reads the run's cgroup.jsonl, which holds no role drive.
run_cluster step --namespace "$ns" od-after 1 --duration 1m
((RC == 0)) || fail "a step after the drive's runs exited $RC"
grep -qxF -- "cgroup-merge $run_dir/steps/od-after $run_dir/cgroup.jsonl" "$fake/loadgen.log" || fail "the later step's cgroup-merge did not read the run's cgroup.jsonl"
{ grep -q '^od-after ' "$fake/cgroup-merge-roles.log" && ! grep -qE '^od-after (.* )?drive ' "$fake/cgroup-merge-roles.log"; } ||
  fail "the later step's cgroup-merge read a role drive: $(grep '^od-after ' "$fake/cgroup-merge-roles.log")"
! grep -qsF '"role":"drive"' "$run_dir/cgroup.jsonl" || fail "the run's cgroup.jsonl holds a line of the role drive"
! jq -e '.reasons[]? | select(.role == "drive")' "$run_dir/steps/od-after/step-failed.json" >/dev/null 2>&1 ||
  fail "the later step failed on the role drive: $(cat "$run_dir/steps/od-after/step-failed.json")"
pass "after open-docs runs and steps beside the drive, a later step's cgroup-merge reads no role drive: the run's cgroup.jsonl holds no line of it"

# replay --open-docs: the same, into the replay bundle's project (its state.json).
mkdir -p "$fake/bundle-fixture"
jq -n '{project: "LNX", at: "2026-10-26T22:55:00Z", until: "2026-10-26T23:34:00Z", issues: []}' >"$fake/bundle-fixture/state.json"
# replay-prepare with a seed whose project has a null default_assignee (migration 20261111210103):
# with no people row it refuses naming the migration's message; with one it applies the repair once,
# names the project keys and login, deletes the crash-looping Dispatch pod, and finishes the rollout.
FAKE_QUIET=1 FAKE_REPLAY_NULL_DEFAULT=EMPTY run_cluster replay-prepare --namespace "$ns" --manifest "$seeded"
{ ((RC != 0)) && grep -qF '20261111210103 refuses' "$tmp/out" && grep -qF 'LINUX' "$tmp/out" && grep -qF 'people' "$tmp/out"; } ||
  fail "replay-prepare on a null default_assignee with no people row did not refuse naming the migration's message: $(cat "$tmp/out")"
[ ! -e "$fake/default-assignee-repair.sql" ] || fail "replay-prepare ran an update although people had no row"
mark=$(wc -l <"$fake/kubectl.log")
FAKE_QUIET=1 FAKE_REPLAY_NULL_DEFAULT=person-1@example.com run_cluster replay-prepare --namespace "$ns" --manifest "$seeded"
((RC == 0)) || fail "replay-prepare with a null default_assignee exited $RC: $(cat "$tmp/out")"
grep -qxF 'update projects set default_assignee = (select lower(email) from people order by email limit 1) where default_assignee is null' \
  "$fake/default-assignee-repair.sql" ||
  fail "replay-prepare did not record the migration's repair statement: $(cat "$fake/default-assignee-repair.sql" 2>/dev/null)"
grep -qF 'LINUX' "$tmp/out" && grep -qF 'person-1@example.com' "$tmp/out" ||
  fail "replay-prepare did not name the project keys and login of its repair: $(cat "$tmp/out")"
repair_line=$(od_line "$mark" 'update projects set default_assignee')
pod_del_line=$(od_line "$mark" "delete pod -l dispatch-loadtest/run=$run,dispatch-loadtest/role=dispatch")
rollout_line=$(od_line "$mark" 'rollout status deployment/dispatch' last)
((repair_line < pod_del_line && pod_del_line < rollout_line)) ||
  fail "replay-prepare's repair order is not update, pod delete, rollout (kubectl.log lines $repair_line, $pod_del_line, $rollout_line)"
pass "replay-prepare repairs a null projects.default_assignee once during Dispatch's first rollout, naming the projects and login, deletes the crash-looping pod and finishes the rollout; a seed with no people row dies naming the migration's message"
# replay-prepare on a seed written before replay-seed's tables moved into public:
# right after the restore's migration check and before Dispatch starts, one transaction moves
# loadtest.replay_ids and loadtest.replay_anchors to public.loadtest_replay_ids and
# public.loadtest_replay_anchors and drops the schema loadtest, which holds nothing else, and one
# note names the tables; a seed with the public names gets none of those statements. The template
# goes first each time, so replay-prepare restores the seed again rather than reusing it.
rm -f -- "$fake/replay-template"
mark=$(wc -l <"$fake/kubectl.log")
FAKE_QUIET=1 FAKE_REPLAY_OLD_IDS=1 run_cluster replay-prepare --namespace "$ns" --manifest "$seeded"
((RC == 0)) || fail "replay-prepare on a seed with the schema loadtest exited $RC: $(cat "$tmp/out")"
move_sql='begin; alter table loadtest.replay_ids set schema public; alter table public.replay_ids rename to loadtest_replay_ids; alter table loadtest.replay_anchors set schema public; alter table public.replay_anchors rename to loadtest_replay_anchors; do $$ begin drop schema loadtest; exception when dependent_objects_still_exist then null; end $$; commit'
[ "$(cat "$fake/replay-ids-move.sql" 2>/dev/null)" = "$move_sql" ] ||
  fail "replay-prepare did not move the seed's id map and anchors into public once, in one transaction that drops the schema loadtest: $(cat "$fake/replay-ids-move.sql" 2>/dev/null)"
grep -qF 'replay-prepare: moved the seed'"'"'s loadtest.replay_ids and loadtest.replay_anchors to public.loadtest_replay_ids and public.loadtest_replay_anchors' "$tmp/out" &&
  grep -qF 'dropped the schema loadtest' "$tmp/out" ||
  fail "replay-prepare did not name the tables it moved and the schema it dropped: $(cat "$tmp/out")"
check_line=$(od_line "$mark" 'select max(version) from schema_migrations')
move_line=$(od_line "$mark" 'alter table loadtest.replay_ids set schema public')
start_line=$(od_line "$mark" 'scale deployment dispatch --replicas 1')
((check_line < move_line && move_line < start_line)) ||
  fail "replay-prepare's order is not the migration check, the move, Dispatch's start (kubectl.log lines $check_line, $move_line, $start_line)"
rm -f -- "$fake/replay-template"
mark=$(wc -l <"$fake/kubectl.log")
FAKE_QUIET=1 run_cluster replay-prepare --namespace "$ns" --manifest "$seeded"
((RC == 0)) || fail "replay-prepare on a seed with the public names exited $RC: $(cat "$tmp/out")"
od_line "$mark" "to_regclass('loadtest.replay_ids')" >/dev/null
! tail -n "+$((mark + 1))" "$fake/kubectl.log" | grep -E 'alter table|drop schema' >/dev/null ||
  fail "replay-prepare changed a seed that has the public names: $(tail -n "+$((mark + 1))" "$fake/kubectl.log" | grep -E 'alter table|drop schema')"
[ "$(wc -l <"$fake/replay-ids-move.sql")" = 1 ] || fail "replay-prepare moved the id map of a seed that has the public names"
! grep -qF 'loadtest.replay_ids' "$tmp/out" || fail "replay-prepare said it moved the id map of a seed that has the public names: $(cat "$tmp/out")"
pass "replay-prepare moves an older seed's loadtest.replay_ids and loadtest.replay_anchors to public.loadtest_replay_ids and public.loadtest_replay_anchors in one transaction that drops the schema loadtest, after the restore's migration check and before Dispatch starts, naming them; a seed with the public names is left as it is"
mark=$(wc -l <"$fake/kubectl.log")
rdir=$run_dir/steps/od-replay
FAKE_DRIVE_HOLD=1 run_cluster replay --namespace "$ns" od-replay --to 5m --open-docs 1
((RC == 0)) || fail "replay --open-docs exited $RC"
reset_at=$(od_line "$mark" 'create database dispatch template dispatch_replay')
create_line=$(job_at create 2) delete_line=$(job_at delete 2)
start_at=$(od_line "$mark" '/work/loadgen open-docs ')
hold_at=$(od_line "$start_at" 'exec drive-x7k2p -c drive -- sh -c if [ -f /work/logs/drive.rc ]')
lg_at=$(od_line "$mark" ' sh replay-od-replay ')
rc_at=$(od_line "$mark" 'cat /work/logs/replay-od-replay.rc' last)
term_at=$(od_line "$mark" "exec drive-x7k2p -c drive -- sh -c pid=\$(cat /work/logs/drive.pid")
so_at=$(od_line "$mark" '/work/envoy-dispatch stored-order')
((reset_at < create_line && create_line < start_at && start_at < hold_at && hold_at < lg_at && lg_at < rc_at && rc_at < term_at && term_at < delete_line && delete_line < so_at)) ||
  fail "replay --open-docs's order is not the reset, the drive's Job, its start, its holding line, loadgen run, its end, the drive's SIGTERM, the Job's delete, the stored-order check (kubectl.log lines $reset_at, $create_line, $start_at, $hold_at, $lg_at, $rc_at, $term_at, $delete_line, $so_at)"
start=$(sed -n "${start_at}p" "$fake/kubectl.log")
[[ $start == *" -multiple 1 -mix /work/open-docs-2026-11-30.json -project LNX -token-file "*" -warmup 5m -duration 950s -updates-per-minute 1 -out /work/out" ]] ||
  fail "the drive beside a 5 min replay does not hold its 30 s, 5 min and 20 s and 10 min more in the bundle's project LNX: $start"
grep -qxF -- "open-docs-series -cgroup $run_dir/cgroup.jsonl -role dispatch -drive $rdir/open-docs.json -project example-project -namespace $ns -run $run -snapshot-before $rdir/containers-before.tsv -snapshot-after $rdir/containers-after.tsv -from 2026-10-28T10:00:00Z -to 2026-10-28T10:01:00Z -out $rdir" "$fake/loadgen.log" ||
  fail "replay --open-docs did not run open-docs-series over the load's window: $(grep '^open-docs-series' "$fake/loadgen.log" | tail -n1)"
{ [ -f "$rdir/REPORT.md" ] && [ ! -f "$rdir/step-failed.json" ]; } || fail "replay --open-docs wrote no REPORT.md, or failed: $(ls "$rdir")"
pass "replay --open-docs starts the drive in the replay bundle's project after the reset and before loadgen run, and stops it after the load and before the stored-order check"

# collect packs the phase open-docs, and its curves leave out the drive's steps.
run_cluster collect --namespace "$ns"
((RC == 0)) || fail "collect of the drive's run exited $RC"
part=$run_dir/upload/cluster-load-test-$run-raw-open-docs.tar.zst.part00
{ [ -f "$part" ] && tar -tf "$part" | grep -x 'od-pass/REPORT.md' >/dev/null; } || fail "collect did not pack the phase open-docs with od-pass/REPORT.md"
curves=" $(logged_steps 'curves -out') "
for s in od-pass od-miss od-step od-step-miss od-dead od-replay; do
  [[ $curves != *" $s "* ]] || fail "collect's curves took the drive's step $s:$curves"
done
[[ $curves == *" od-after "* ]] || fail "collect's curves left out the step with no drive:$curves"
pass "collect packs the phase open-docs, and its curves leave out every step the drive ran in"

# Defect 1: the drive's sampler loop ends once its step shell is killed (SIGKILL/OOM), without
# drive_sample_stop being called.
jq -n '{items: [{metadata: {name: "drive-x7k2p", labels: {"dispatch-loadtest/role": "drive"}},
  status: {phase: "Running", containerStatuses: [{name: "drive", restartCount: 0, lastState: {}}]}}]}' >"$fake/pods.role.drive.json"
rm -f -- "$tmp/od-sampler.pid" "$tmp/od-sampler-kill/drive-cgroup.jsonl"
mkdir -p "$tmp/od-sampler-kill"
(
  # shellcheck source=packages/envoy/loadtest/cluster/cluster.sh
  source "$cluster"
  NS=$ns
  set_run "$run"
  DRIVE_DIR=$tmp/od-sampler-kill
  mkdir -p "$RUN_DIR/tmp"
  FAKE_SAMPLE=1 FAKE_FAST_SLEEP="5" drive_sample_start
  printf '%s\n' "$DRIVE_SAMPLER" >"$tmp/od-sampler.pid"
  while [ -d "$tmp" ]; do sleep 0.05; done
) &
step_pid=$!
# shellcheck disable=SC2329 # wait_for calls it by name
od_sampler_started() { [ -s "$tmp/od-sampler.pid" ] && grep -qsF '"error":""' "$tmp/od-sampler-kill/drive-cgroup.jsonl"; }
wait_for "the drive's sampler loop to write a good sample" od_sampler_started
sampler_pid=$(<"$tmp/od-sampler.pid")
kill -KILL "$step_pid" 2>/dev/null || true
wait "$step_pid" 2>/dev/null || true
# shellcheck disable=SC2329 # wait_for calls it by name
od_sampler_gone() { ! kill -0 "$sampler_pid" 2>/dev/null; }
wait_for "the drive's sampler loop to end after its step shell was SIGKILLed" od_sampler_gone
rm -f -- "$fake/pods.role.drive.json"
pass "the drive's sampler loop ends once its step shell is gone, without drive_sample_stop"

# Defect 5: drive_sample_stop removes sample_role_once's temp file on TERM (no sampler.* leak).
jq -n '{items: [{metadata: {name: "drive-x7k2p", labels: {"dispatch-loadtest/role": "drive"}},
  status: {phase: "Running", containerStatuses: [{name: "drive", restartCount: 0, lastState: {}}]}}]}' >"$fake/pods.role.drive.json"
rm -rf -- "$tmp/od-sampler-leak"
mkdir -p "$tmp/od-sampler-leak/tmp"
(
  # shellcheck source=packages/envoy/loadtest/cluster/cluster.sh
  source "$cluster"
  NS=$ns
  RUN_DIR=$tmp/od-sampler-leak
  RUN=$run
  DRIVE_DIR=$tmp/od-sampler-leak
  drive_sample_start
  # Wait until sample_role_once has written a good line and is blocked inside parse_samples with errf open.
  for ((c = 0; c < 200; c++)); do
    grep -qsF '"error":""' "$DRIVE_DIR/drive-cgroup.jsonl" && compgen -G "$RUN_DIR/tmp/sampler.*" >/dev/null && break
    sleep 0.05
  done
  compgen -G "$RUN_DIR/tmp/sampler.*" >/dev/null || fail "sample_role_once held no sampler.* temp file while streaming"
  drive_sample_stop
)
leftovers=$(find "$tmp/od-sampler-leak/tmp" -name 'sampler.*' 2>/dev/null)
[ -z "$leftovers" ] || fail "drive_sample_stop left sampler temp file(s) behind: $leftovers"
rm -f -- "$fake/pods.role.drive.json"
pass "drive_sample_stop removes sample_role_once's temp file on TERM"

# Defect 2: a leftover drive Job makes drive_create fail naming the kubectl delete job command.
: >"$fake/pods.role.drive.json"
run_cluster open-docs --namespace "$ns" od-leftover --multiple 1 --warmup 1m --duration 2m
((RC != 0)) || fail "open-docs with a leftover drive Job exited 0"
grep -qF "kubectl -n $ns delete job -l dispatch-loadtest/run=$run,dispatch-loadtest/role=drive" "$tmp/out" ||
  fail "drive_create's failure note did not name the delete job command: $(cat "$tmp/out")"
rm -f -- "$fake/pods.role.drive.json"
pass "drive_create's failure note names the kubectl delete job command for a leftover drive Job"

# Defect 3: open-docs counts its wait from the Job's create (DRIVE_ENDS_AT), so even after a long
# pod wait its SIGTERM fallback, grace and copy-back finish before activeDeadlineSeconds; and
# drive_wait_end polls every 1 s after SIGTERM.
rm -f -- "$fake/drive-pod-wait-polls" "$fake/drive-term" "$fake/drive-term-at"
: >"$fake/sleep.log"
# 1m + 2m + 30m = 1980 s activeDeadlineSeconds; 100 pod-wait polls × 3 s = 300 s;
# remaining wait_s = 1980 - 300 - 300 (grace) - 60 = 1320 s, so SIGTERM fires at clock_start + 1620.
FAKE_DRIVE_POD_WAIT_POLLS=100 FAKE_DRIVE_HOLD=1 run_cluster_fake_clock open-docs --namespace "$ns" od-deadline --multiple 1 --warmup 1m --duration 2m
((RC == 0)) || fail "open-docs od-deadline exited $RC: $(cat "$tmp/out")"
grep -qF 'the drive recorded no exit status within 1320 s, so it is sent SIGTERM' "$tmp/out" ||
  fail "open-docs did not subtract pod wait and stop margin from DRIVE_ENDS_AT: $(cat "$tmp/out")"
[ -f "$fake/drive-term" ] && [ -s "$fake/drive-term-at" ] || fail "open-docs did not send SIGTERM before the Job's deadline"
(($(<"$fake/drive-term-at") <= clock_start + 1980 - 360)) ||
  fail "open-docs sent SIGTERM at $(<"$fake/drive-term-at"), not at least 360 s before activeDeadlineSeconds ($((clock_start + 1980)))"
[ -f "$run_dir/steps/od-deadline/open-docs.json" ] && [ -f "$run_dir/steps/od-deadline/open-docs.log" ] ||
  fail "open-docs did not copy back open-docs.json and open-docs.log after its SIGTERM fallback"
jq -e '[.reasons[] | select(.kind == "open_docs" and (.detail | contains("so it was sent SIGTERM")))] | length == 1' \
  "$run_dir/steps/od-deadline/step-failed.json" >/dev/null 2>&1 ||
  fail "a drive that needed the SIGTERM fallback is not one open_docs failure in step-failed.json: $(cat "$run_dir/steps/od-deadline/step-failed.json" 2>&1)"
pass "open-docs counts its wait from the Job's create (DRIVE_ENDS_AT), so its SIGTERM fallback, grace and copy-back finish before activeDeadlineSeconds; a drive that needed that SIGTERM is an open_docs failure"

# Defect 4: a drive pod that is gone ends drive_wait_holding (naming it), drive_wait_end and
# drive_finish at once, skipping SIGTERM, the grace and the copy-back.
rm -f -- "$fake/pods.role.drive.json"
: >"$fake/sleep.log"
mark=$(wc -l <"$fake/kubectl.log")
(
  # shellcheck source=packages/envoy/loadtest/cluster/cluster.sh
  source "$cluster"
  NS=$ns
  set_run "$run"
  DRIVE_DIR=$tmp/od-gone
  DRIVE_POD=drive-x7k2p
  mkdir -p "$DRIVE_DIR"
  drive_wait_holding od-gone 1200 && fail "drive_wait_holding returned 0 for a pod that is gone"
  [ -z "$DRIVE_POD" ] || fail "drive_wait_holding did not clear DRIVE_POD when gone"
  DRIVE_POD=drive-x7k2p
  [ "$(drive_wait_end 1800)" = gone ] || fail "drive_wait_end did not answer gone at once for a missing pod"
  drive_finish od-gone 1800
  [ "$DRIVE_RC" = gone ] || fail "drive_finish did not record DRIVE_RC=gone, got $DRIVE_RC"
) >"$tmp/od-gone.out" 2>&1
grep -qF "the drive's pod drive-x7k2p is gone before it held its documents" "$tmp/od-gone.out" ||
  fail "drive_wait_holding did not name the gone pod: $(cat "$tmp/od-gone.out")"
grep -qF "the drive's pod drive-x7k2p is gone with no exit status recorded" "$tmp/od-gone.out" ||
  fail "drive_finish did not report the gone pod: $(cat "$tmp/od-gone.out")"
[ ! -s "$fake/sleep.log" ] || fail "waiting on a gone drive pod slept instead of returning at once: $(cat "$fake/sleep.log")"
! tail -n "+$((mark + 1))" "$fake/kubectl.log" | grep -F 'kill -TERM' >/dev/null ||
  fail "drive_finish sent SIGTERM to a pod that was already gone"
! tail -n "+$((mark + 1))" "$fake/kubectl.log" | grep -F 'cat /work/out/open-docs.json' >/dev/null ||
  fail "drive_finish tried to copy back from a pod that was already gone"
pass "a drive pod that is gone ends drive_wait_holding (naming it), drive_wait_end and drive_finish at once, skipping SIGTERM, the grace and the copy-back"

run_cluster down --namespace "$ns"
((RC == 0)) || fail "down of the drive's run exited $RC"
unset FAKE_FAST_SLEEP
}

part_checker_quota() {

# up --stored-order-source: the checker is the dispatch tree (commit_old, without the command) with
# the source's INFRA-707 files copied into its scratch copy and the source's stored-order entry
# registered on the line after the table's opener; state.json records the overlay.
reset_fake
export LOADTEST_CLUSTER_ROOT=$tmp/root-overlay
run_cluster up "${up_args[@]}" --dispatch-commit "$commit_old" --stored-order-source "$commit_so"
((RC == 0)) || fail "up --stored-order-source exited $RC: $(cat "$tmp/out")"
run_dir=$LOADTEST_CLUSTER_ROOT/$(jq -r .data.run "$fake/lock.json")
jq -e --arg d "$commit_old" --arg s "$commit_so" --argjson f "$(printf '%s\n' "${so_files[@]}" | jq -Rnc '[inputs]')" --arg r "$so_registry" \
  --arg sha "$(sha256sum <"$run_dir/envoy-dispatch" | cut -d' ' -f1)" \
  '.stored_order == {dispatch_commit: $d, built_from: $d, overlay_source: $s, overlay_files: $f, registration: $r, renderer_matches: true, sha256: $sha}' \
  "$run_dir/state.json" >/dev/null || fail "state.json does not record the overlaid checker: $(jq -c .stored_order "$run_dir/state.json")"
repo=$(cd -- "$here/../../../.." && pwd)
grep -qx -- "-C $repo archive $commit_old packages/envoy" "$fake/git.log" || fail "up did not archive the dispatch commit's tree: $(cat "$fake/git.log")"
grep -qx -- "-C $repo archive $commit_so ${so_files[*]}" "$fake/git.log" || fail "up did not archive the source's INFRA-707 files: $(cat "$fake/git.log")"
[ "$(cat "$fake/go-dispatch-tree.log")" = ./cmd/dispatch/storedorder.go$'\n'./internal/dispatch/docs/storedorder.go ] ||
  fail "the checker's tree does not hold the source's INFRA-707 files: $(cat "$fake/go-dispatch-tree.log")"
printf 'package main\n\n%s\n' "$(printf '%s\n' "$so_opener" "$so_entry" "$so_census" '}')" | diff -u - "$fake/go-subcommands.go" >&2 ||
  fail "the overlay did not register the source's stored-order entry right after the table's opener"
grep -qF "building the stored-order checker, envoy-dispatch (static) of dispatch commit $commit_old with INFRA-707's files of source commit $commit_so" "$tmp/out" ||
  fail "up did not name the dispatch and source commits of the checker"
! grep -q WARNING "$tmp/out" || fail "up warned about an overlaid checker: $(grep WARNING "$tmp/out")"
run_cluster down --namespace "$ns"
((RC == 0)) || fail "down of the overlay run exited $RC"
pass "up --stored-order-source adds the source's INFRA-707 files and stored-order registration to a scratch copy of the dispatch tree, builds it and records the overlay with renderer_matches true"

# up --stored-order-checker-commit: the checker wholly from another commit, a warning, and
# renderer_matches false.
reset_fake
export LOADTEST_CLUSTER_ROOT=$tmp/root-escape
run_cluster up "${up_args[@]}" --dispatch-commit "$commit_old" --stored-order-checker-commit "$commit_so"
((RC == 0)) || fail "up --stored-order-checker-commit exited $RC: $(cat "$tmp/out")"
run_dir=$LOADTEST_CLUSTER_ROOT/$(jq -r .data.run "$fake/lock.json")
jq -e --arg d "$commit_old" --arg c "$commit_so" --arg sha "$(sha256sum <"$run_dir/envoy-dispatch" | cut -d' ' -f1)" \
  '.stored_order == {dispatch_commit: $d, built_from: $c, overlay_source: null, overlay_files: [], registration: null, renderer_matches: false, sha256: $sha}' \
  "$run_dir/state.json" >/dev/null || fail "state.json does not record the escape's checker with renderer_matches false: $(jq -c .stored_order "$run_dir/state.json")"
grep -qF "WARNING: --stored-order-checker-commit $commit_so: the stored-order checker is built wholly from $commit_so, not from dispatch commit $commit_old, so its renderer may differ from Dispatch's" "$tmp/out" ||
  fail "up --stored-order-checker-commit did not warn that the renderer may differ: $(cat "$tmp/out")"
grep -qx -- "-C $repo archive $commit_so packages/envoy" "$fake/git.log" || fail "up did not archive the checker commit's tree: $(cat "$fake/git.log")"
! grep -q -- "archive $commit_old" "$fake/git.log" || fail "up --stored-order-checker-commit archived the dispatch tree"
cmp -s "$fake/go-subcommands.go" "$fake/git-files/$commit_so/$so_registry" || fail "up --stored-order-checker-commit changed the checker commit's subcommand table"
run_cluster down --namespace "$ns"
((RC == 0)) || fail "down of the escape run exited $RC"
pass "up --stored-order-checker-commit builds the checker wholly from that commit, warns that its renderer may differ from Dispatch's, and records renderer_matches false"

[ -s "$fake/kubectl.log" ] || fail "no kubectl call was recorded"
if [ -s "$fake/kubectl-no-ns.log" ]; then
  fail "kubectl calls without -n $ns: $(head -n5 "$fake/kubectl-no-ns.log")"
fi
pass "every kubectl call ($(wc -l <"$fake/kubectl.log") of them, the heartbeat's and sampler's included) carries -n $ns"

# ---- (d) apply_manifest's retry of the quota race ---------------------------------------------------

readonly race='Error from server (Conflict): Operation cannot be fulfilled on resourcequotas "loadtest": the object has been modified; please apply your changes to the latest version and try again'
readonly forbidden='Error from server (Forbidden): error when creating "STDIN": statefulsets.apps "postgres" is forbidden: exceeded quota: loadtest, requested: requests.cpu=16, used: requests.cpu=60, limited: requests.cpu=64'

# applies: the number of kubectl apply calls so far.
applies() { grep -c "^-n $ns apply " "$fake/kubectl.log" || true; }

reset_fake
printf '%s\n' "$race" >"$fake/apply-errors"
FAKE_APPLY_FAIL=nats.yaml run_cluster up "${up_args[@]}" --dispatch-commit "$commit_ok"
((RC == 0)) || fail "up with one quota race on nats.yaml exited $RC"
grep -qF 'kubectl apply of manifests/nats.yaml: the quota was updated under it (try 1 of 5); retrying in 3 s' "$tmp/out" ||
  fail "up's log does not name the retry of nats.yaml"
[ "$(cat "$fake/sleep.log" 2>/dev/null)" = 3 ] || fail "up did not wait 3 s exactly once before the retry: $(cat "$fake/sleep.log" 2>/dev/null)"
[ "$(applies)" = 7 ] || fail "up made $(applies) applies, not the six manifests' and one retry"
[ "$(grep -c '^# nats.yaml:' "$fake/applied.yaml")" = 1 ] || fail "nats.yaml was not applied once after the race"
grep -q '^# dispatch.yaml:' "$fake/applied.yaml" || fail "up did not go on to the manifests after nats.yaml"
grep -q 'the copy is up' "$tmp/out" || fail "up did not finish after the retry"
run_cluster down --namespace "$ns"
((RC == 0)) || fail "down after the retried up exited $RC"
pass "up retries an apply refused by the quota race 3 s later, says so, and goes on"

reset_fake
printf '%s\n' "$forbidden" "$forbidden" >"$fake/apply-errors"
FAKE_APPLY_FAIL=postgres.yaml run_cluster up "${up_args[@]}" --dispatch-commit "$commit_ok"
((RC == 1)) || fail "up with a quota refusal of postgres.yaml exited $RC, not 1"
grep -qF 'kubectl apply of manifests/postgres.yaml failed' "$tmp/out" || fail "up's failure does not name manifests/postgres.yaml"
grep -qF "$forbidden" "$tmp/out" || fail "up's failure does not show kubectl's error"
! grep -q 'retrying' "$tmp/out" || fail "up retried an apply error that is not the quota race"
[ ! -s "$fake/sleep.log" ] || fail "up waited before failing on an apply error that is not the quota race"
[ "$(applies)" = 2 ] || fail "up made $(applies) applies, not secrets.yaml.tmpl's and postgres.yaml's one"
! grep -q '^# nats.yaml:' "$fake/applied.yaml" || fail "up went on to nats.yaml after postgres.yaml failed"
run_cluster down --namespace "$ns"
((RC == 0)) || fail "down after the failed up exited $RC"
pass "up stops at once on an apply error other than the quota race, naming the manifest and showing the error"

reset_fake
printf '%s\n' "$race" "$race" "$race" "$race" "$race" "$race" >"$fake/apply-errors"
FAKE_APPLY_FAIL=nats.yaml run_cluster up "${up_args[@]}" --dispatch-commit "$commit_ok"
((RC == 1)) || fail "up with six quota races on nats.yaml exited $RC, not 1"
grep -qF '(try 4 of 5); retrying in 3 s' "$tmp/out" || fail "up did not retry the fourth race"
! grep -qF '(try 5 of 5)' "$tmp/out" || fail "up retried after the fifth try"
grep -qF 'kubectl apply of manifests/nats.yaml failed' "$tmp/out" || fail "up's failure after five races does not name manifests/nats.yaml"
grep -qF "$race" "$tmp/out" || fail "up's failure after five races does not show kubectl's error"
[ "$(wc -l <"$fake/sleep.log")" = 4 ] || fail "up waited $(wc -l <"$fake/sleep.log") times, not 4, between five tries"
[ "$(applies)" = 7 ] || fail "up made $(applies) applies, not two manifests' and four retries"
[ "$(wc -l <"$fake/apply-errors")" = 1 ] || fail "up did not stop at the fifth try"
! grep -q '^# listener.yaml:' "$fake/applied.yaml" || fail "up went on to listener.yaml after five races on nats.yaml"
run_cluster down --namespace "$ns"
((RC == 0)) || fail "down after the failed up exited $RC"
pass "up stops after five quota races in a row on one manifest"
}

part_identity() {

# ---- (d2) Dispatch's identity at the copy's listener: up's refusals ---------------------------------

# A listener that does not take the role mark from Dispatch's token stops up, naming its answer.
for answer in $'{"error":"role is taken from Dispatch\'s own principal alone, and this request\'s credential proves no principal","expected":["role"]}\n403' \
  $'{"error":"unauthorized"}\n401'; do
  reset_fake
  FAKE_IDENTITY_ANSWER=$answer run_cluster up "${up_args[@]}" --dispatch-commit "$commit_ok"
  ((RC == 1)) || fail "up whose listener answered ${answer##*$'\n'} to Dispatch's role-marked send exited $RC, not 1"
  grep -qF "the listener does not take a send's role mark from Dispatch's token" "$tmp/out" &&
    grep -qF "was answered ${answer##*$'\n'} ${answer%$'\n'*}" "$tmp/out" ||
    fail "up's refusal does not name the listener's ${answer##*$'\n'} answer"
  ! grep -q 'the copy is up' "$tmp/out" || fail "up said the copy is up after the listener refused Dispatch's role mark"
  [ "$(wc -l <"$fake/identity-probes")" = 1 ] ||
    fail "up sent Dispatch's role-marked send $(wc -l <"$fake/identity-probes") times to a listener that answered ${answer##*$'\n'}, not once"
  run_cluster down --namespace "$ns"
  ((RC == 0)) || fail "down after the refused up exited $RC"
done
pass "up stops when the listener answers Dispatch's role-marked send 403 or 401, after one send, naming the answer"

# A listener rendered without ENVOY_DISPATCH_PRINCIPAL takes a send's source dispatch from no one,
# so it refuses every send Dispatch makes: up stops, naming the setting and why, and sends nothing.
reset_fake
FAKE_LISTENER_NO_PRINCIPAL=1 run_cluster up "${up_args[@]}" --dispatch-commit "$commit_ok"
((RC == 1)) || fail "up whose listener names no ENVOY_DISPATCH_PRINCIPAL exited $RC, not 1"
grep -qF "the listener names no ENVOY_DISPATCH_PRINCIPAL (kubectl -n $ns get deployment listener), so it takes a send's source dispatch from no one: it refuses every send Dispatch makes, and Dispatch sends no direct message through its send route (a message to a session no store of the listener knows still goes, as Dispatch publishes it itself)" "$tmp/out" ||
  fail "up's refusal of a listener that names no principal does not name the setting and why"
! grep -q 'the copy is up' "$tmp/out" || fail "up said the copy is up at a listener that names no principal"
[ ! -e "$fake/identity-probes" ] || fail "up sent Dispatch's role-marked send to a listener that names no principal"
run_cluster down --namespace "$ns"
((RC == 0)) || fail "down after the up refused for no principal exited $RC"
pass "up stops at a listener that names no Dispatch principal, naming the setting and why, and sends nothing"

# A listener still starting answers 503 (its readiness passes on /healthz's "starting"): up sends
# again 3 s later and goes on once it is taken.
reset_fake
printf '%s\n' '503 {"error":"service starting"}' >"$fake/identity-answers"
run_cluster up "${up_args[@]}" --dispatch-commit "$commit_ok"
((RC == 0)) || fail "up whose listener answered 503 once before it took Dispatch's role mark exited $RC"
[ "$(wc -l <"$fake/identity-probes")" = 2 ] || fail "up did not send Dispatch's role-marked send again after a 503: $(cat "$fake/identity-probes")"
grep -qx 3 "$fake/sleep.log" || fail "up did not wait 3 s before it sent again: $(cat "$fake/sleep.log" 2>/dev/null)"
grep -q 'the copy is up' "$tmp/out" || fail "up did not finish once the listener took Dispatch's role mark"
run_cluster down --namespace "$ns"
((RC == 0)) || fail "down after the up with a starting listener exited $RC"
pass "up sends Dispatch's role-marked send again 3 s after a starting listener's 503, and goes on once it is taken"

# The identity check's rows on the fake clock (run_cluster_fake_clock): the check keeps its real
# 120 s bound (deadline clock_start + 120), costs no real second, and is judged by counts alone.
# identity_sends_span_the_bound WHAT: the check's sends were 41, at clock_start and after each of
# 40 waits of 3 s, and none came after its deadline.
identity_sends_span_the_bound() {
  local late probes
  late=$(awk -v d=$((clock_start + 120)) '$1 > d' "$fake/identity-probe-times" 2>/dev/null | tr '\n' ' ')
  [ -z "$late" ] || fail "up made Dispatch's role-marked send to $1 after the check's deadline, fake second $((clock_start + 120)): at $late"
  probes=$(wc -l <"$fake/identity-probes")
  ((probes == 41)) ||
    fail "up made Dispatch's role-marked send to $1 $probes times over the check's 120 s, not 41 (one at its start and one after each 3 s wait up to its deadline)"
  [ "$(grep -cx 3 "$fake/sleep.log" || true)" = 40 ] && [ "$(wc -l <"$fake/sleep.log")" = 40 ] ||
    fail "up waited '$(tr '\n' ' ' <"$fake/sleep.log" 2>/dev/null)' between its sends to $1, not 40 waits of 3 s"
}

# A listener that cannot read its issuer answers Dispatch's token 503 for as long as it cannot:
# up sends again every 3 s until IDENTITY_CHECK_SECONDS (120 s) have passed, then stops, naming
# the 503 as a listener still starting or one that cannot read its issuer.
reset_fake
FAKE_IDENTITY_ANSWER=$'{"error":"this identity token could not be checked; try again in a minute"}\n503' \
  run_cluster_fake_clock up "${up_args[@]}" --dispatch-commit "$commit_ok"
((RC == 1)) || fail "up whose listener answered Dispatch's role-marked send 503 past the check's bound exited $RC, not 1"
grep -qF "the listener does not take a send's role mark from Dispatch's token" "$tmp/out" &&
  grep -qF 'was answered 503 {"error":"this identity token could not be checked; try again in a minute"}' "$tmp/out" &&
  grep -qF 'and a 503 for all of 120 s a listener still starting or one that cannot read its issuer' "$tmp/out" ||
  fail "up's refusal of a listener that answered 503 past the check's bound does not name the 503 as a listener still starting or one that cannot read its issuer: $(cat "$tmp/out")"
! grep -q 'the copy is up' "$tmp/out" || fail "up said the copy is up after the listener answered 503 past the check's bound"
identity_sends_span_the_bound 'a listener that kept answering 503'
run_cluster down --namespace "$ns"
((RC == 0)) || fail "down after the up whose listener kept answering 503 exited $RC"
pass "up sends Dispatch's role-marked send again every 3 s while the listener answers 503, 41 sends over its 120 s bound and none after it, then stops, naming the 503 as a listener still starting or one that cannot read its issuer"

# A send that did not run (kubectl's or curl's error) wrote nothing: up makes it again 3 s later
# and goes on once it is answered, and stops once sends that do not run outlast the check's bound,
# naming the bound.
reset_fake
printf '%s\n' 'EXIT curl: (7) Failed to connect to listener port 8080 after 0 ms: Couldn'"'"'t connect to server' >"$fake/identity-answers"
run_cluster up "${up_args[@]}" --dispatch-commit "$commit_ok"
((RC == 0)) || fail "up whose first identity send did not run exited $RC, not 0: it gave up on a send that wrote nothing"
[ "$(wc -l <"$fake/identity-probes")" = 2 ] ||
  fail "up made Dispatch's role-marked send $(wc -l <"$fake/identity-probes") times after one that did not run, not 2"
[ "$(cat "$fake/sleep.log" 2>/dev/null)" = 3 ] || fail "up did not wait 3 s once before it sent again: $(cat "$fake/sleep.log" 2>/dev/null)"
grep -qF "the check of Dispatch's identity at the listener did not run in dispatch-5d9c (kubectl's or curl's words above); trying again in 3 s" "$tmp/out" &&
  grep -qF 'curl: (7) Failed to connect to listener port 8080' "$tmp/out" ||
  fail "up did not show curl's words and say it sends again: $(cat "$tmp/out")"
grep -q 'the copy is up' "$tmp/out" || fail "up did not finish once the send ran and the listener took Dispatch's role mark"
run_cluster down --namespace "$ns"
((RC == 0)) || fail "down after the up whose first identity send did not run exited $RC"
reset_fake
FAKE_IDENTITY_ANSWER=$'curl: (28) Operation timed out after 10002 milliseconds with 0 bytes received\nEXIT' \
  run_cluster_fake_clock up "${up_args[@]}" --dispatch-commit "$commit_ok"
((RC == 1)) || fail "up whose identity sends never ran exited $RC, not 1"
grep -qF "the check of Dispatch's identity at the listener did not run in dispatch-5d9c within 120 s (kubectl's or curl's words above)" "$tmp/out" ||
  fail "up's refusal after identity sends that never ran does not name the check's bound: $(cat "$tmp/out")"
! grep -q 'the copy is up' "$tmp/out" || fail "up said the copy is up although no identity send ran"
identity_sends_span_the_bound 'a listener no send reached'
run_cluster down --namespace "$ns"
((RC == 0)) || fail "down after the up whose identity sends never ran exited $RC"
pass "up makes an identity send that did not run again 3 s later and goes on once it runs; sends that never run stop it after 41 tries over its 120 s bound, naming the bound"
}

part_units() {

# A listener built before role marks reads no mark and refuses the send's missing target: it
# admitted Dispatch's token, and up goes on, saying so.
reset_fake
printf '%s\n' '400 {"error":"target_session is required","expected":["target_session"]}' >"$fake/identity-answers"
run_cluster up "${up_args[@]}" --dispatch-commit "$commit_ok"
((RC == 0)) || fail "up whose listener reads no role mark and admitted Dispatch's token exited $RC"
grep -qF "the listener admits Dispatch's token (system:serviceaccount:$ns:default, issued by http://oidc-issuer.$ns.svc:8080); its build reads no send's role mark" "$tmp/out" ||
  fail "up did not say the listener admits Dispatch's token and reads no role mark"
run_cluster down --namespace "$ns"
((RC == 0)) || fail "down after the up with a listener that reads no role mark exited $RC"
pass "up goes on at a listener built before role marks that admits Dispatch's token, and says it reads no mark"

# A mint that fails, or answers a token of another shape, stops up before any manifest.
for case_ in fail shape; do
  reset_fake
  if [ "$case_" = fail ]; then
    FAKE_LOADGEN_FAIL=oidc-mint run_cluster up "${up_args[@]}" --dispatch-commit "$commit_ok"
    want="up: loadgen oidc-mint failed, so the copy has no token issuer for its listener"
  else
    FAKE_MINT_TOKEN=not-a-token run_cluster up "${up_args[@]}" --dispatch-commit "$commit_ok"
    want="up: loadgen oidc-mint answered no P-256 key id, point and token of the shapes the copy's issuer serves"
    ! grep -qF not-a-token "$tmp/out" || fail "up's refusal of the minted token repeats it"
  fi
  ((RC == 1)) || fail "up with a mint that $case_ exited $RC, not 1"
  grep -qF "$want" "$tmp/out" || fail "up's refusal of a mint that $case_ does not say: $want"
  # The lock is the one thing up creates before the mint.
  ! grep -q "^-n $ns apply " "$fake/kubectl.log" && [ ! -s "$fake/applied.yaml" ] || fail "up applied a manifest after a mint that $case_"
  mint_run_dir=$LOADTEST_CLUSTER_ROOT/$(jq -r .data.run "$fake/lock.json")
  [ -d "$mint_run_dir/tmp" ] && [ -z "$(find "$mint_run_dir/tmp" -name 'account-token.*')" ] ||
    fail "up left the file for Dispatch's minted token in $mint_run_dir/tmp after a mint that $case_"
  run_cluster down --namespace "$ns"
  ((RC == 0)) || fail "down after the up whose mint $case_ exited $RC"
done
pass "up stops before any manifest when loadgen oidc-mint fails or answers a token of another shape, leaving no answer file"

# A loadgen that answers no oidc-mint -sub (one from before oidc-mint, as a prebuilt one can be) is
# refused before the lock: after it, up would stop at the mint with the lock taken.
reset_fake
FAKE_LOADGEN_NO_MINT=1 run_cluster up "${up_args[@]}" --dispatch-commit "$commit_ok"
((RC == 1)) || fail "up with a loadgen that answers no oidc-mint exited $RC, not 1"
grep -qF "answers no 'oidc-mint -sub <subject>=<file>', which mints the copy's token issuer once the lock is taken" "$tmp/out" ||
  fail "up's refusal of a loadgen that answers no oidc-mint does not say so"
[ "$(cat "$fake/mint-help.log" 2>/dev/null)" = "oidc-mint -h" ] || fail "up did not ask the loadgen for oidc-mint -h once: $(cat "$fake/mint-help.log" 2>/dev/null)"
[ ! -f "$fake/lock.json" ] && no_create || fail "up took the lock or created something before it refused a loadgen that answers no oidc-mint"
[ -z "$(find "$LOADTEST_CLUSTER_ROOT" -maxdepth 2 \( -name '.checker.*' -o -name '.build-src.*' \))" ] ||
  fail "up left its scratch directory after it refused a loadgen that answers no oidc-mint"
pass "up refuses, before it takes the lock or creates anything, a loadgen that answers no oidc-mint -sub, leaving no scratch directory"

# A run that a cluster.sh from before the copy's own issuer started: its state.json holds the
# cluster's https issuer and no oidc_key or account token, so none of its manifests renders. db-size
# and redeploy refuse it before they change anything (no scale, no apply, state.json as it was),
# naming down and then up.
reset_fake
run_cluster up "${up_args[@]}" --dispatch-commit "$commit_ok"
((RC == 0)) || fail "up exited $RC: $(cat "$tmp/out")"
old_state=$LOADTEST_CLUSTER_ROOT/$(jq -r .data.run "$fake/lock.json")/state.json
jq '.oidc_issuer = "https://container.googleapis.com/v1/projects/p/locations/l/clusters/c" | del(.oidc_key, .secrets.account_token)' \
  "$old_state" >"$tmp/old-state.json"
cat -- "$tmp/old-state.json" >"$old_state"
rm -f -- "$tmp/old-state.json"
old_state_before=$(cat -- "$old_state")
for sub in db-size redeploy; do
  case $sub in
  db-size) old_args=(db-size --namespace "$ns" 4 15Gi) ;;
  redeploy) old_args=(redeploy --namespace "$ns" --dispatch-commit "$commit_ok") ;;
  esac
  mark=$(own_calls_mark)
  run_cluster "${old_args[@]}"
  ((RC == 1)) || fail "$sub of a run whose state.json holds no oidc_key exited $RC, not 1"
  grep -qF "$sub: run $(jq -r .run "$old_state")'s state.json holds no oidc_key" "$tmp/out" &&
    grep -qF "Nothing was changed. Take it down and start a new run: cluster.sh down --namespace $ns, then cluster.sh up" "$tmp/out" ||
    fail "$sub's refusal of a run whose state.json holds no oidc_key does not name down then up: $(cat "$tmp/out")"
  writes=$(own_calls_since "$mark" | grep -E -- "^-n $ns (scale|apply|create|delete) " || true)
  [ -z "$writes" ] || fail "$sub changed the copy before it refused a run whose state.json holds no oidc_key: $writes"
  [ "$(cat -- "$old_state")" = "$old_state_before" ] || fail "$sub rewrote state.json before it refused a run whose state.json holds no oidc_key"
done
run_cluster down --namespace "$ns"
((RC == 0)) || fail "down of the run whose state.json holds no oidc_key exited $RC"
pass "db-size and redeploy refuse a run whose state.json a cluster.sh from before the copy's own issuer wrote, before any scale, apply or state change, naming down then up"

# ---- (e) templates ---------------------------------------------------------------------------------

(
  # shellcheck source=packages/envoy/loadtest/cluster/cluster.sh
  source "$cluster"
  NS=$ns
  digest=sha256:$(printf '%064d' 7)
  values=(NAMESPACE=loadtest RUN_ID=lt-20261028t120000-abcd STORAGE_CLASS=premium-rwo
    "OIDC_ISSUER=http://oidc-issuer.$ns.svc:8080"
    "ENVOY_IMAGE=ghcr.io/cybermonklabs/legion/envoy@$digest" "LISTENER_IMAGE=ghcr.io/cybermonklabs/legion/envoy@$digest"
    "PG_IMAGE=mirror.gcr.io/pgvector/pgvector@$digest" "SOCAT_IMAGE=mirror.gcr.io/alpine/socat@$digest"
    "RUNNER_IMAGE=mirror.gcr.io/library/debian@$digest")
  mapfile -t -O "${#values[@]}" values < <(pg_tier 16 60 | jq -r '"PG_TIER=\(.tier)", "PG_CPU=\(.cpu)", "PG_MEMORY=\(.memory)",
    (.settings | to_entries[] | "PG_\(.key | ascii_upcase)=\(.value)")')
  values+=(PG_VOLUME=100Gi DISPATCH_MEMORY=32Gi "PG_PASSWORD=$(random_hex 24)" "DISPATCH_TOKEN=$(random_hex 32)" "LISTENER_TOKEN=$(random_hex 32)" "SIGNING_KEY=$(random_hex 32)"
    "ACCOUNT_JWT=fake-jose-header.fake-claims.fake-signature" "OIDC_KEY_ID=$(printf 'k%.0s' {1..43})"
    "OIDC_KEY_X=$(printf 'x%.0s' {1..43})" "OIDC_KEY_Y=$(printf 'y%.0s' {1..43})")
  manifests=(secrets.yaml.tmpl postgres.yaml nats.yaml oidc-issuer.yaml listener.yaml dispatch.yaml runner.yaml)
  values+=("OMP_SESSION=$session_id")
  for m in "${manifests[@]}"; do
    out=$(render_manifest "$MANIFESTS/$m" "${values[@]}") || fail "$m did not render"
    ! grep -qE '__[A-Z][A-Z0-9_]*__' <<<"$out" || fail "$m keeps a placeholder once rendered"
    if grep -E '^[[:space:]]*image:' <<<"$out" | grep -vqE '@sha256:[0-9a-f]{64}$'; then
      fail "$m names an image not by digest"
    fi
  done
  grep -q 'shared_buffers=20480MB' <(render_manifest "$MANIFESTS/postgres.yaml" "${values[@]}") ||
    fail "postgres.yaml does not carry db-custom-16-61440's shared_buffers"
  # The session label: with a session, each of the seven pods the manifests make carries it, in
  # double quotes, and no other object does; with an empty one no line holds the label. A label
  # value YAML would read as a number is written as a string, and one that is no label value (a
  # character outside them, a dash at an end, 64 characters) is refused, naming it.
  # render_all VALUES...: every manifest rendered with VALUES, as one stream of documents.
  render_all() {
    local m
    for m in "${manifests[@]}"; do
      render_manifest "$MANIFESTS/$m" "$@" && printf -- '---\n'
    done
  }
  rendered=$(render_all "${values[@]}") || fail "the manifests did not render with a session"
  [ "$(pod_sessions <<<"$rendered" | LC_ALL=C sort)" = "$(pods_with "\"$session_id\"")" ] ||
    fail "the pods the manifests make do not each carry the session in double quotes: $(pod_sessions <<<"$rendered")"
  [ "$(grep -c 'theorem.dev/omp-session' <<<"$rendered")" = 7 ] ||
    fail "the session label is on an object that is no pod: $(grep -n 'theorem.dev/omp-session' <<<"$rendered")"
  nosession=()
  for kv in "${values[@]}"; do
    [[ $kv == OMP_SESSION=* ]] || nosession+=("$kv")
  done
  rendered=$(render_all "${nosession[@]}" OMP_SESSION=) || fail "the manifests did not render with an empty session"
  [ "$(pod_sessions <<<"$rendered" | LC_ALL=C sort)" = "$(pods_with -)" ] && ! grep -q 'theorem.dev/omp-session' <<<"$rendered" ||
    fail "a manifest rendered with an empty session still holds the session label: $(grep -n 'theorem.dev/omp-session' <<<"$rendered")"
  grep -qxF '    theorem.dev/omp-session: "123"' <(render_manifest "$MANIFESTS/runner.yaml" "${nosession[@]}" OMP_SESSION=123) ||
    fail "runner.yaml does not write a session of digits in double quotes"
  (render_manifest "$MANIFESTS/runner.yaml" "${nosession[@]}" "OMP_SESSION=$(printf 'a%.0s' {1..63})") >/dev/null 2>&1 ||
    fail "render refused a session of 63 characters, the most a label value holds"
  for bad in not/a-label -leading-dash "$(printf 'a%.0s' {1..64})"; do
    refusal=$( (render_manifest "$MANIFESTS/runner.yaml" "${values[@]}" "OMP_SESSION=$bad") 2>&1) &&
      fail "render accepted the session '$bad', which is no label value"
    [[ $refusal == *"OMP_SESSION value '$bad' is not a valid label_value"* ]] ||
      fail "render's refusal of the session '$bad' does not name it: $refusal"
  done
  if (render_manifest "$MANIFESTS/runner.yaml" "${values[@]}" RUNNER_IMAGE=mirror.gcr.io/library/debian:bookworm-slim) 2>/dev/null; then
    fail "render accepted an image given by tag"
  fi
  if (render_manifest "$MANIFESTS/runner.yaml" NAMESPACE=loadtest) 2>/dev/null; then
    fail "render accepted a manifest with placeholders left"
  fi
  # The listener's issuer is the copy's own, inside the namespace: the cluster's, which no pod of
  # the copy can reach, is refused, and so is a token or a key of another shape, the token without
  # its value in the refusal.
  if (render_manifest "$MANIFESTS/listener.yaml" "${values[@]}" \
    OIDC_ISSUER=https://container.googleapis.com/v1/projects/example-project/locations/us-west1/clusters/example) 2>/dev/null; then
    fail "render accepted a listener issuer outside the namespace"
  fi
  # Another namespace's issuer, of the same shape, is refused too: the listener would verify against
  # keys outside the copy's namespace.
  refusal=$( (render_manifest "$MANIFESTS/listener.yaml" "${values[@]}" OIDC_ISSUER=http://oidc-issuer.kube-system.svc:8080) 2>&1) &&
    fail "render accepted another namespace's issuer, http://oidc-issuer.kube-system.svc:8080"
  [[ $refusal == *"OIDC_ISSUER value 'http://oidc-issuer.kube-system.svc:8080' is not a valid issuer"* ]] ||
    fail "render's refusal of another namespace's issuer does not name it: $refusal"
  if (render_manifest "$MANIFESTS/oidc-issuer.yaml" "${values[@]}" "OIDC_KEY_X=x'y") 2>/dev/null; then
    fail "render accepted a key coordinate that is not 43 base64url characters"
  fi
  refusal=$( (render_manifest "$MANIFESTS/secrets.yaml.tmpl" "${values[@]}" 'ACCOUNT_JWT=a.b.c|x') 2>&1) &&
    fail "render accepted an account token that is not three base64url segments"
  [[ $refusal == *"ACCOUNT_JWT value '<redacted>' is not a valid jwt"* && $refusal != *'a.b.c|x'* ]] ||
    fail "render's refusal of an account token does not name it redacted: $refusal"
)
pass "every manifest renders with no placeholder left and every image by digest; a tag, a missing value, an issuer outside the namespace or of another namespace, a key or token of another shape and a session that is no label value are refused, the token redacted; the seven pods carry the session label in double quotes and no other object does, and with an empty session none does"

# ---- (hh) the session label on the copy's pods ------------------------------------------------------

# up under a session: OMP_SESSION_ID is set but empty (a host whose session has no id yet), so the
# session is DISPATCH_SESSION_ID's, the next one, and not PI_SESSION_ID's, the last.
reset_fake
export LOADTEST_CLUSTER_ROOT=$tmp/root-session
OMP_SESSION_ID="" DISPATCH_SESSION_ID=$session_id PI_SESSION_ID=$other_session run_cluster up "${up_args[@]}" --dispatch-commit "$commit_ok"
((RC == 0)) || fail "up under a session exited $RC: $(tail -5 "$tmp/out")"
session_dir=$LOADTEST_CLUSTER_ROOT/$(jq -r .data.run "$fake/lock.json")
[ "$(jq -r .session "$session_dir/state.json")" = "$session_id" ] ||
  fail "state.json does not record the session that ran up: $(jq -c .session "$session_dir/state.json")"
[ "$(grep -c "theorem.dev/omp-session" "$tmp/out")" = 1 ] &&
  grep -qF "the copy's pods carry theorem.dev/omp-session=$session_id (DISPATCH_SESSION_ID)" "$tmp/out" ||
  fail "up did not name the session its pods carry, and its variable, in one note: $(grep 'omp-session' "$tmp/out")"
[ "$(pod_sessions "$fake/applied.yaml" "$fake/created.yaml" | LC_ALL=C sort)" = "$(pods_with "\"$session_id\"")" ] ||
  fail "the pods up applied and created do not each carry the session that ran up: $(pod_sessions "$fake/applied.yaml" "$fake/created.yaml")"
# The pods a later command of the run makes carry the session up recorded, whoever runs it:
# db-size's Postgres under another session, and redeploy's Dispatch under none.
: >"$fake/applied.yaml"
echo '400000 100000' >"$fake/cpu.max"
OMP_SESSION_ID=$other_session run_cluster db-size --namespace "$ns" 4 15Gi
((RC == 0)) || fail "db-size under another session exited $RC: $(tail -5 "$tmp/out")"
run_cluster redeploy --namespace "$ns" --dispatch-commit "$commit_ok"
((RC == 0)) || fail "redeploy exited $RC: $(tail -5 "$tmp/out")"
[ "$(pod_sessions "$fake/applied.yaml" | LC_ALL=C sort)" = "$(printf '%s "%s"\n' Deployment/dispatch "$session_id" StatefulSet/postgres "$session_id")" ] ||
  fail "the pods db-size and redeploy applied do not carry the session that ran up: $(pod_sessions "$fake/applied.yaml")"
run_cluster down --namespace "$ns"
((RC == 0)) || fail "down of the run under a session exited $RC"

# up under no session: one note says so, state.json records session null, and no pod is labelled.
reset_fake
export LOADTEST_CLUSTER_ROOT=$tmp/root-nosession
run_cluster up "${up_args[@]}" --dispatch-commit "$commit_ok"
((RC == 0)) || fail "up under no session exited $RC: $(tail -5 "$tmp/out")"
[ "$(grep -c "theorem.dev/omp-session" "$tmp/out")" = 1 ] &&
  grep -qF "none of OMP_SESSION_ID, DISPATCH_SESSION_ID and PI_SESSION_ID is set, so the copy's pods carry no theorem.dev/omp-session label" "$tmp/out" ||
  fail "up under no session did not say so in one note: $(grep 'omp-session' "$tmp/out")"
jq -e '.session == null' "$LOADTEST_CLUSTER_ROOT/$(jq -r .data.run "$fake/lock.json")/state.json" >/dev/null ||
  fail "state.json of a run under no session does not record session null"
[ "$(pod_sessions "$fake/applied.yaml" "$fake/created.yaml" | LC_ALL=C sort)" = "$(pods_with -)" ] &&
  ! grep -q 'theorem.dev/omp-session' "$fake/applied.yaml" "$fake/created.yaml" ||
  fail "up under no session labelled a pod with a session: $(grep -n 'theorem.dev/omp-session' "$fake/applied.yaml" "$fake/created.yaml")"
run_cluster down --namespace "$ns"
((RC == 0)) || fail "down of the run under no session exited $RC"

# up refuses a session that is no Kubernetes label value, the first set one, before it creates or
# builds anything, although a later variable holds a good one.
reset_fake
export LOADTEST_CLUSTER_ROOT=$tmp/root-badsession
for bad in not/a-label -leading-dash "$(printf 'a%.0s' {1..64})"; do
  OMP_SESSION_ID=$bad DISPATCH_SESSION_ID=$session_id run_cluster up "${up_args[@]}" --dispatch-commit "$commit_ok"
  ((RC != 0)) || fail "up accepted OMP_SESSION_ID '$bad', which is no Kubernetes label value"
  grep -qF "up: OMP_SESSION_ID '$bad' is not a Kubernetes label value (at most 63 characters, letters, digits, '-', '_' and '.', beginning and ending with a letter or digit)" "$tmp/out" ||
    fail "up's refusal of OMP_SESSION_ID '$bad' does not name the variable and the rule: $(cat "$tmp/out")"
  checker_refused "OMP_SESSION_ID '$bad'"
done
pass "up labels each pod it applies and creates with the first session of OMP_SESSION_ID, DISPATCH_SESSION_ID and PI_SESSION_ID set, named in one note and kept in state.json, and db-size's and redeploy's pods carry it under another session or none; under no session one note says so and no pod is labelled; a session that is no label value is refused, naming its variable, before anything is created or built"

# ---- (f) a restart between the two reads ------------------------------------------------------------

(
  # shellcheck source=packages/envoy/loadtest/cluster/cluster.sh
  source "$cluster"
  NS=$ns
  set_run lt-20261028t120000-abcd
  dir=$tmp/restart-step
  mkdir -p "$dir"
  write_pods 0
  container_snapshot "$dir/before.tsv"
  write_pods 1 OOMKilled
  container_snapshot "$dir/after.tsv"
  crash_check "$dir/before.tsv" "$dir/after.tsv" "$dir" 2>/dev/null
  jq -e '(.reasons | length) == 1 and .reasons[0].kind == "restart" and .reasons[0].role == "dispatch"
    and (.reasons[0].detail | test("restartCount 0 -> 1") and test("OOMKilled"))' "$dir/step-failed.json" >/dev/null ||
    fail "step-failed.json does not hold the restart: $(cat "$dir/step-failed.json" 2>/dev/null)"
  record_failure "$dir" loadgen_exit "" "loadgen run ended with exit status 1" 2>/dev/null
  jq -e '(.reasons | map(.kind)) == ["restart", "loadgen_exit"]' "$dir/step-failed.json" >/dev/null ||
    fail "a second reason did not keep the first"
)
pass "a restart between the before and after container reads writes step-failed.json kind restart"

# ---- (g) the sampler --------------------------------------------------------------------------------

(
  # shellcheck source=packages/envoy/loadtest/cluster/cluster.sh
  source "$cluster"
  NS=$ns
  # shellcheck disable=SC2030 # this root stays in (g)'s subshell; (i) sources cluster.sh in its own
  LOADTEST_CLUSTER_ROOT=$tmp/root-sampler
  CLUSTER_ROOT=$LOADTEST_CLUSTER_ROOT
  set_run lt-20261028t120000-abcd
  mkdir -p "$RUN_DIR/tmp"
  write_pods 0
  out=$RUN_DIR/cgroup.jsonl
  FAKE_EXEC_FAIL=1 sample_role_once dispatch "$out"
  [ "$(wc -l <"$out")" = 1 ] || fail "a failed exec wrote $(wc -l <"$out") lines, not 1"
  jq -e '.role == "dispatch" and .pod == "dispatch-5d9c" and .container == "envoy-dispatch" and (.error | test("container not found"))
    and .usage_usec == null and .throttled_usec == null and .memory_current == null and .inactive_file == null' "$out" >/dev/null ||
    fail "the failed exec's line is not an error line with no number: $(cat "$out")"
  : >"$out"
  FAKE_SAMPLE=1 sample_role_once nats-1 "$out"
  head -n1 "$out" | jq -e '.role == "nats-1" and .pod == "nats-1" and .container == "nats" and .usage_usec == 123456
    and .throttled_usec == 0 and .cpu_max == "1600000 100000" and .memory_current == 1048576 and .inactive_file == 4096
    and .error == "" and (.at | test("^[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9:]{8}\\.[0-9]{6}Z$"))' >/dev/null ||
    fail "the sampler's numeric line is wrong: $(head -n1 "$out")"
  tail -n1 "$out" | jq -e '.error != "" and .usage_usec == null' >/dev/null || fail "the end of an exec stream wrote no error line"
)
pass "the sampler writes an error line with no number when its exec fails, and a numeric line when it reads"

# ---- (g2) a runner job's credential directory ----------------------------------------------------

# The runner's own scripts (RUNNER_CREDENTIALS, RUNNER_SECRETS_CLEANUP), run here under dash, the
# runner image's sh, against a directory under this test's own root standing in for /work/secrets.
# Without dash this section cannot run them as the runner does, so it fails naming dash rather than
# blaming the scripts for a 127.
command -v dash >/dev/null ||
  fail "(g2) needs dash, the runner image's sh, to run the runner's credential scripts as the runner does; install dash (Debian and Ubuntu: apt-get install dash)"
(
  # shellcheck source=packages/envoy/loadtest/cluster/cluster.sh
  source "$cluster"
  NS=$ns
  secrets_root=$tmp/secrets-work/secrets
  creds=$'agent-token\nlistener-token\npostgres://dispatch:pw@postgres/dispatch'
  # Two starts of one job name -- this command's, or another command's of the same run -- are
  # given two directories, so neither's end removes the other's credentials.
  endpoints seed
  first=$JOB_SECRETS
  endpoints seed
  [[ $first == /work/secrets/seed.* && $JOB_SECRETS == /work/secrets/seed.* && $first != "$JOB_SECRETS" ]] ||
    fail "two starts of the job seed were given the directories $first and $JOB_SECRETS, not one of their own each"
  # A start claims its directory with one mkdir: given one that is there, it writes nothing into
  # it, removes nothing of it and ends with 1, so its job is never started.
  mkdir -p "$secrets_root/seed.taken"
  printf 'keep\n' >"$secrets_root/seed.taken/dispatch-token"
  rc=0
  # shellcheck disable=SC2016 # expanded by dash
  dash -c 'secrets=$1; '"$RUNNER_CREDENTIALS"'; echo started' sh "$secrets_root/seed.taken" <<<"$creds" >"$tmp/claim.out" 2>&1 || rc=$?
  ((rc == 1)) || fail "a start given a directory that is there ended with $rc, not 1"
  [ "$(cat "$secrets_root/seed.taken/dispatch-token")" = keep ] || fail "a start wrote into a directory another start holds"
  ! grep -q started "$tmp/claim.out" || fail "a start whose claim failed went on to start its job"
  # The shell that waits on a job -- in the foreground, as replay_checksum's, or with the job in
  # the background, as runner_start's -- removes the directory on a TERM or a HUP of its own, on
  # which dash otherwise ends without running its EXIT trap, and so does a foreground one on an
  # INT, which reaches a foreground shell, one not started ignoring it (env --default-signal gives
  # that shell INT back, which bash's background job here would start ignoring).
  #
  # The job is a stand-in that holds until this case opens its gate, a FIFO the case holds open:
  # it reads one line of it, and then writes `kept` or `gone` beside the directory, as it finds the
  # directory then. So the signal always lands while the job runs, however slow the box, and the
  # job is let go only once the signal has been sent.
  # credentials_written DIR PID: whether the shell PID wrote its last credential, pg-url, into
  # DIR, for wait_for; a shell that ended never will.
  # shellcheck disable=SC2317 # wait_for calls it by name
  credentials_written() {
    [ -f "$1/pg-url" ] && return 0
    kill -0 "$2" 2>/dev/null || wait_impossible="the shell (pid $2) ended before it wrote $1/pg-url"
    return 1
  }
  # shellcheck disable=SC2016 # expanded by dash, and by the job's sh
  for case in foreground:TERM foreground:HUP foreground:INT detached:TERM detached:HUP detached:INT; do
    wrapper=${case%:*} sig=${case#*:}
    dir=$secrets_root/job-$wrapper-$sig
    start_cmd=(dash)
    case $wrapper in
      foreground)
        script='secrets=$1; shift; '"$RUNNER_CREDENTIALS"'; '"$RUNNER_SECRETS_CLEANUP"'"$@"'
        start_cmd=(env --default-signal=INT dash)
        ;;
      detached) script='secrets=$1; shift; '"$RUNNER_CREDENTIALS"'; trap - HUP INT TERM; '"$RUNNER_SECRETS_CLEANUP"'"$@" & wait $!' ;;
    esac
    gate=$tmp/gate-$wrapper-$sig
    mkfifo "$gate"
    exec {gate_fd}<>"$gate"
    "${start_cmd[@]}" -c "$script" sh "$dir" \
      sh -c 'read -r _ <"$1"; if [ -d "$2" ]; then echo kept; else echo gone; fi >"$3"' job "$gate" "$dir" "$dir.job" \
      <<<"$creds" &
    pid=$!
    wait_for "the $wrapper shell to write its job's credentials into $dir" credentials_written "$dir" "$pid"
    [ "$(perm_bits "$dir")" = 700 ] && [ "$(stat -c %a "$dir/pg-url")" = 600 ] ||
      fail "the $wrapper shell's directory is mode $(perm_bits "$dir") and its pg-url $(stat -c %a "$dir/pg-url"), not 700 and 600"
    kill -"$sig" "$pid"
    printf 'go\n' >&"$gate_fd"
    exec {gate_fd}>&-
    rc=0
    wait "$pid" || rc=$?
    if [ "$case" = detached:INT ]; then
      # A background job of a non-interactive sh ignores INT, the runner's detached wait shell as
      # much as this one, so an INT ends neither it nor its job: the job, let go after the INT,
      # finds the directory still there, and the shell ends with the job's own 0, where an INT it
      # took would have ended it with 130, or 143 through its trap.
      ((rc == 0)) || fail "the detached shell given an INT ended with $rc, not its job's 0: the INT ended it"
      [ "$(cat "$dir.job" 2>/dev/null)" = kept ] ||
        fail "the detached shell's job, let go after the INT, found its credentials '$(cat "$dir.job" 2>/dev/null)', not kept: the INT removed them while the job ran"
    else
      ((rc == 143)) || fail "the $wrapper shell ended with $rc on a $sig, not 143"
    fi
    [ ! -e "$dir" ] || fail "the $wrapper shell left its job's credentials in $dir after a $sig"
  done
)
pass "two starts of one runner job name get directories of their own, a start never writes into or removes one it did not claim, and the shell that waits on a job removes its directory on a TERM or a HUP, and a foreground one on an INT, while an INT leaves a detached one running until its job ends"

# ---- (h) nats.yaml against a fresh render of the vendored chart ---------------------------------

# A copy of render-nats.sh's tree whose vendored chart has its last byte changed. render-nats.sh
# refuses that archive before it runs go, so this half needs neither go nor the network: it runs on
# the fakes' PATH, where the fake go records any call.
# shellcheck disable=SC2031 # (e) to (g) source cluster.sh in subshells; its here and tmp stay there
(
  version=$(sed -n 's/^CHART_VERSION=//p' "$here/render-nats.sh")
  want=$(sed -n 's/^CHART_SHA256=//p' "$here/render-nats.sh")
  tree=$tmp/render-tree
  mkdir -p "$tree/loadtest/cluster"
  tree=$(cd -- "$tree" && pwd -P) # Match the directory spelling in render-nats.sh's refusal.
  chart=$tree/loadtest/cluster/nats-$version.tgz
  cp -- "$here/../common.sh" "$tree/loadtest/"
  cp -- "$here/cluster.sh" "$here/render-nats.sh" "$here/nats-values.yaml" "$here/nats-$version.tgz" "$tree/loadtest/cluster/"
  vendored=$(sha256sum -- "$chart" | cut -d' ' -f1)
  [ "$vendored" = "$want" ] || fail "nats-$version.tgz has sha256 $vendored, not render-nats.sh's CHART_SHA256 '$want'"
  size=$(wc -c <"$chart")
  byte='\000'
  [ "$(tail -c1 "$chart" | od -An -tu1 | tr -d ' ')" != 0 ] || byte='\001'
  printf '%b' "$byte" | dd of="$chart" bs=1 seek=$((size - 1)) conv=notrunc status=none
  got=$(sha256sum -- "$chart" | cut -d' ' -f1)
  [ "$got" != "$want" ] || fail "the chart with its last byte changed still has sha256 $want"
  [ -f "$fake/go.log" ] || : >"$fake/go.log"
  go_calls=$(wc -l <"$fake/go.log")
  ! bash "$tree/loadtest/cluster/render-nats.sh" --pin-from "$here/manifests/nats.yaml" --out "$tmp/refused.yaml" 2>"$tmp/out" ||
    fail "render-nats.sh rendered a chart whose sha256 is $got"
  grep -qxF "render-nats.sh: $chart has sha256 $got, not $want; refusing it" "$tmp/out" ||
    fail "render-nats.sh's refusal of the changed chart does not name it and both sums"
  [ ! -e "$tmp/refused.yaml" ] && [ ! -e "$tmp/refused.yaml.tmp" ] || fail "render-nats.sh wrote a render of the refused chart"
  [ "$(wc -l <"$fake/go.log")" = "$go_calls" ] || fail "render-nats.sh ran go on the refused chart: $(tail -n1 "$fake/go.log")"
)
pass "render-nats.sh refuses its vendored chart with one byte changed, naming it and both sums, before it runs go or writes a render"

# The render runs on the real PATH with curl and jq taken off it: with --pin-from it reads no
# registry, so it needs neither, and the one thing it may fetch is helm. Where the helm on PATH
# answers the version render-nats.sh's HELM pins, as CI's .github/actions/install-helm installs
# it, it fetches nothing; otherwise go fetches the helm module itself, through its module proxy.
# Each directory of the real PATH that holds curl or jq gives way, in its place,
# to one that links each of its other entries, and every other directory stays as it is, so a
# wrapper that runs the next command of its name on PATH still finds it. The render's bash, and
# each bash it starts, runs a command_not_found_handle that logs each command its PATH search
# could not find, whatever that call's output was sent to, and the log must stay empty.
# shellcheck disable=SC2031 # (e) to (g) source cluster.sh in subshells; its here and tmp stay there
if PATH=$real_path command -v go >/dev/null; then
  (
    path="" farms=0
    IFS=: read -ra dirs <<<"$real_path"
    for dir in "${dirs[@]}"; do
      if [ -e "${dir:-.}/curl" ] || [ -e "${dir:-.}/jq" ]; then
        farms=$((farms + 1))
        mkdir -p "$tmp/no-registry/$farms"
        dir=$(cd -- "${dir:-.}" && pwd)
        links=()
        for entry in "$dir"/*; do
          case ${entry##*/} in
            curl | jq) ;;
            *) if [ -e "$entry" ]; then links+=("$entry"); fi ;;
          esac
        done
        [ ${#links[@]} -eq 0 ] || ln -s -- "${links[@]}" "$tmp/no-registry/$farms/"
        dir=$tmp/no-registry/$farms
      fi
      path+=${path:+:}$dir
    done
    PATH=$path command -v curl jq >"$tmp/out" || true
    [ ! -s "$tmp/out" ] || fail "the PATH built for the render still finds curl or jq"
    export RENDER_MISSING=$tmp/render-missing.log
    : >"$RENDER_MISSING"
    # Bash runs this, in a child of the shell that searched PATH, in place of its own "command not
    # found" error. It logs the command whatever the call sent its error output to, and each bash
    # that inherits it from the environment runs it too.
    # shellcheck disable=SC2329 # bash itself calls command_not_found_handle
    command_not_found_handle() {
      printf '%s\n' "$1" >>"$RENDER_MISSING"
      printf '%s: command not found\n' "$1" >&2
      return 127
    }
    export -f command_not_found_handle
    status=0
    PATH=$path bash "$here/render-nats.sh" --pin-from "$here/manifests/nats.yaml" --out "$tmp/nats.yaml" 2>"$tmp/out" ||
      status=$?
    [ ! -s "$RENDER_MISSING" ] ||
      fail "render-nats.sh --pin-from ran $(sort -u -- "$RENDER_MISSING" | paste -sd, -), which its PATH does not hold; curl and jq read a registry"
    [ "$status" = 0 ] ||
      fail "render-nats.sh --pin-from failed on a PATH with no curl and no jq; if go could not fetch helm with no network, run with GOPROXY=file://$(PATH=$real_path go env GOMODCACHE)/cache/download"
    diff -u "$here/manifests/nats.yaml" "$tmp/nats.yaml" >"$tmp/out" ||
      fail "manifests/nats.yaml differs from a fresh render; run render-nats.sh and commit its output"
  )
  pass "manifests/nats.yaml equals a fresh render of the vendored chart with nats-values.yaml, on a PATH with no curl and no jq"
else
  printf 'SKIP: go is not on PATH, so manifests/nats.yaml was not compared with a fresh render\n'
fi

# ---- (i) the replay residual's seed-check lines -------------------------------------------------

(
  # shellcheck source=packages/envoy/loadtest/cluster/cluster.sh
  source "$cluster"
  dir=$tmp/residual
  mkdir -p "$dir"
  printf -- '- First note.\n- Second note.\n' >"$dir/notes.md"
  write_manifest "$dir/full.json" '{"passed": true, "version_size_mismatches": 0, "anchors_outside_logged_block": 0, "sign_flipped": 21,
    "anchor_rules": {"logged_quote": 4110, "in_logged_block": 960, "nearest_surviving_block": 7002}}'
  printf '%s\n' '- First note.' '- Second note.' \
    '- Anchors by placement rule (seed check): 4110 on the logged quote, 960 on a sentence in the logged block, 7002 on the nearest surviving block, of 12072 (58.0% placed approximately).' \
    "- Seed versions with the size change's sign flipped (seed check): 21." >"$dir/want"
  replay_residual_notes "$dir/notes.md" "$dir/full.json" >"$dir/got" || fail "replay_residual_notes failed on a full seed check"
  diff -u "$dir/want" "$dir/got" >&2 || fail "replay_residual_notes of a full seed check is not the notes and the two exact lines"

  write_manifest "$dir/no-sign.json" '{"passed": true, "version_size_mismatches": 0, "anchors_outside_logged_block": 0,
    "anchor_rules": {"logged_quote": 2, "in_logged_block": 0, "nearest_surviving_block": 1}}'
  printf '%s\n' '- First note.' '- Second note.' \
    '- Anchors by placement rule (seed check): 2 on the logged quote, 0 on a sentence in the logged block, 1 on the nearest surviving block, of 3 (33.3% placed approximately).' \
    "- Seed versions with the size change's sign flipped (seed check): not recorded." >"$dir/want"
  replay_residual_notes "$dir/notes.md" "$dir/no-sign.json" >"$dir/got" || fail "replay_residual_notes failed on a seed check without sign_flipped"
  diff -u "$dir/want" "$dir/got" >&2 || fail "replay_residual_notes does not write a missing sign_flipped as not recorded"

  printf '%s\n' '- First note.' '- Second note.' \
    '- Anchors by placement rule (seed check): not recorded on the logged quote, not recorded on a sentence in the logged block, not recorded on the nearest surviving block, of not recorded (share placed approximately not recorded).' \
    "- Seed versions with the size change's sign flipped (seed check): not recorded." >"$dir/want"
  replay_residual_notes "$dir/notes.md" "$dir/absent.json" >"$dir/got" || fail "replay_residual_notes failed with no manifest"
  diff -u "$dir/want" "$dir/got" >&2 || fail "replay_residual_notes with no manifest does not write every count as not recorded"
)
pass "the replay residual is the notes, then the seed check's anchors by placement rule and sign-flipped versions, a missing count as not recorded"

# ---- (j) stored-order.json from the command's output ---------------------------------------------

(
  # shellcheck source=packages/envoy/loadtest/cluster/cluster.sh
  source "$cluster"
  dir=$tmp/stored-order
  mkdir -p "$dir"
  since=2026-10-28T10:00:00.123456789Z
  doc='stored-order: 11111111-1111-4111-8111-111111111111 base=4 updates_checked=9 updates_skipped=3 versions_checked=2 versions_skipped=1 mismatches=0'
  printf '%s\n' "$doc" 'stored-order: documents=1 clean=1 mismatched=0 refused=0 failed=0' >"$dir/clean.txt"
  printf '%s\n' "$doc" 'stored-order: 11111111-1111-4111-8111-111111111111 version number=3 doc_update_version=7 stored_md5=0cc175b9c0f1b6a831c399e269772661 stored_length=1 fold_md5=92eb5ffee6ae2fec3ad71c777531578f fold_length=2' \
    'stored-order: 22222222-2222-4222-8222-222222222222 error (read updates: context canceled)' \
    'stored-order: documents=4 clean=1 mismatched=2 refused=0 failed=1' >"$dir/mismatch.txt"
  printf '%s\n' 'stored-order: open database: failed to connect' 'command terminated with exit code 1' >"$dir/missing.txt"
  printf '%s\n' "$doc" 'stored-order: documents=2 clean=2' >"$dir/truncated.txt"
  printf '%s\n' "$doc" 'stored-order: documents=1 clean=1 mismatched=0 refused=0 failed=0' 'stored-order: timed out after 1800 s (exit 124)' >"$dir/timeout.txt"
  printf '%s\n' 'stored-order: not run: x/meta.json holds no RFC 3339 window_start' >"$dir/notrun.txt"
  nulls='documents: null, clean: null, mismatched: null, refused: null, failed: null, unchecked: null'
  checker=$(jq -nc --arg d "$commit_old" --arg s "$commit_so" '{dispatch_commit: $d, built_from: $d, overlay_source: $s,
    overlay_files: ["a.go", "b.go"], registration: "c.go", renderer_matches: true, sha256: "feed"}')
  for c in "clean|0|$since|\$k + {exit: 0, since: \$s, documents: 1, clean: 1, mismatched: 0, refused: 0, failed: 0, unchecked: null}" \
    "mismatch|1|$since|\$k + {exit: 1, since: \$s, documents: 4, clean: 1, mismatched: 2, refused: 0, failed: 1, unchecked: null}" \
    "missing|1|$since|\$k + {exit: 1, since: \$s, $nulls}" \
    "truncated|1|$since|\$k + {exit: 1, since: \$s, $nulls}" \
    "timeout|124|$since|\$k + {exit: 124, since: \$s, $nulls}" \
    "notrun|null||\$k + {exit: null, since: null, $nulls}"; do
    IFS='|' read -r name rc s want <<<"$c"
    stored_order_summary "$dir/$name.txt" "$checker" "$rc" "$s" >"$dir/$name.json" || fail "stored_order_summary failed on the $name output"
    jq -e --argjson k "$checker" --arg s "$since" ". == $want" "$dir/$name.json" >/dev/null ||
      fail "stored-order.json of the $name output is wrong: $(cat "$dir/$name.json")"
  done
  # The step's checker: state.json's, renderer_matches false once Dispatch runs another commit.
  RUN_DIR=$dir/run STATE=$dir/run/state.json
  mkdir -p "$RUN_DIR"
  jq -n --arg d "$commit_old" --argjson k "$checker" '{dispatch_commit: $d, stored_order: $k, browsertype: null}' >"$STATE"
  [ "$(stored_order_checker)" = "$checker" ] || fail "stored_order_checker is not state.json's checker: $(stored_order_checker)"
  jq --arg d "$commit_ok" '.dispatch_commit = $d' "$STATE" >"$STATE.tmp" && mv "$STATE.tmp" "$STATE"
  jq -e '.renderer_matches == false' <<<"$(stored_order_checker)" >/dev/null ||
    fail "stored_order_checker after a redeploy to another commit does not say renderer_matches false: $(stored_order_checker)"
  # STORED-ORDER.md names the overlay, and the escape's renderer skew.
  stored_order_table || fail "stored_order_table failed"
  grep -qF "The checker was built for dispatch commit $commit_old from that commit's tree with INFRA-707's files of source commit $commit_so added (\`a.go\`, \`b.go\`; its stored-order entry registered in \`c.go\`). renderer_matches: true. Binary sha256 feed." "$RUN_DIR/STORED-ORDER.md" ||
    fail "STORED-ORDER.md does not name the overlay: $(cat "$RUN_DIR/STORED-ORDER.md")"
  jq --arg c "$commit_so" '.stored_order += {built_from: $c, overlay_source: null, overlay_files: [], registration: null, renderer_matches: false}' "$STATE" >"$STATE.tmp" &&
    mv "$STATE.tmp" "$STATE"
  stored_order_table || fail "stored_order_table failed"
  grep -qF "The checker was built for dispatch commit $commit_old wholly from checker commit $commit_so (\`--stored-order-checker-commit\`), whose renderer may differ from Dispatch's: a mismatch may be renderer skew. renderer_matches: false." "$RUN_DIR/STORED-ORDER.md" ||
    fail "STORED-ORDER.md does not name the escape's renderer skew: $(cat "$RUN_DIR/STORED-ORDER.md")"
)
pass "stored-order.json holds the checker's fields, a clean and a mismatching run's counts, and nulls, never 0, for a missing or truncated summary line, a timeout and a check not run; a redeploy makes renderer_matches false; STORED-ORDER.md names the overlay and the escape's renderer skew"

# ---- (k) the documents whose stored-order evidence is exported -----------------------------------

(
  # shellcheck source=packages/envoy/loadtest/cluster/cluster.sh
  source "$cluster"
  dir=$tmp/stored-order-flagged
  mkdir -p "$dir"
  a=aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa b=bbbbbbbb-bbbb-4bbb-8bbb-bbbbbbbbbbbb c=cccccccc-cccc-4ccc-8ccc-cccccccccccc
  d=dddddddd-dddd-4ddd-8ddd-dddddddddddd e=eeeeeeee-eeee-4eee-8eee-eeeeeeeeeeee
  counts='updates_checked=2 updates_skipped=0 versions_checked=2 versions_skipped=0'
  printf '%s\n' "stored-order: $a base=1 $counts mismatches=0" \
    "stored-order: $b base=1 $counts mismatches=3" \
    "stored-order: $b version number=4 doc_update_version=9 stored_md5=0cc175b9c0f1b6a831c399e269772661 stored_length=1 fold_renders=false" \
    "stored-order: $b pending update=9 parked_items=1 parked_delete_ranges=0" \
    "stored-order: $b version number=12 doc_update_version=20 stored_md5=0cc175b9c0f1b6a831c399e269772661 stored_length=1 fold_md5=92eb5ffee6ae2fec3ad71c777531578f fold_length=2" \
    "stored-order: $c base=0 updates_checked=0 updates_skipped=0 versions_checked=0 versions_skipped=0 mismatches=0 refused=\"a prune checkpoint stands at update 4: the history above it is being rewritten\"" \
    "stored-order: $d error (read the document's stored updates: context canceled)" \
    "stored-order: $e base=2 $counts mismatches=1 refused=\"update 5 does not apply to the fold before it: x\"" \
    "stored-order: $e class update=3 stored=true expected=false" \
    'stored-order: documents=5 clean=1 mismatched=1 refused=2 failed=1' >"$dir/out.txt"
  printf '%s\n' "$b 4 12" "$c" "$e" >"$dir/want"
  stored_order_flagged "$dir/out.txt" >"$dir/got" || fail "stored_order_flagged failed"
  diff -u "$dir/want" "$dir/got" >&2 || fail "stored_order_flagged does not name each mismatched or refused document once, with its mismatched versions"
  printf 'a,b\n1,"x\n""y"",\n"\n2,z\n' >"$dir/rows.csv"
  [ "$(csv_rows "$dir/rows.csv")" = 2 ] || fail "csv_rows counts $(csv_rows "$dir/rows.csv") records, not 2, past a quoted line break"
  printf 'a,b\n' >"$dir/header.csv"
  [ "$(csv_rows "$dir/header.csv")" = 0 ] || fail "csv_rows of a header alone is not 0"
)
pass "the stored-order evidence takes each mismatched or refused document once with its mismatched versions, never a clean or failed one, and counts CSV records past quoted line breaks"

# ---- (l) the databases of the evidence export -----------------------------------------------------

(
  # shellcheck source=packages/envoy/loadtest/cluster/cluster.sh
  source "$cluster"
  NS=$ns
  dir=$tmp/stored-order-databases
  mkdir -p "$dir/replay" "$dir/none"
  id=aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa since=2026-10-28T09:30:00.5Z
  printf 'stored-order: %s base=1 updates_checked=2 updates_skipped=0 versions_checked=2 versions_skipped=0 mismatches=1\n' "$id" >"$dir/out.txt"
  ends='{"artifacts.csv.gz": 1, "doc_checkpoints.csv.gz": 0, "artifact_versions.csv.gz": 2, "doc_updates.csv.gz": 3, "doc_snapshots.csv.gz": 1, "issue-events-in-window.csv.gz": 2}'
  # A replay's step: reset from dispatch_replay, so its start-* tables come from there.
  echo '{"template": "dispatch_replay"}' >"$dir/replay/reset.json"
  : >"$fake/kubectl.log"
  stored_order_evidence r "$dir/out.txt" "$dir/replay" "$since" >"$dir/replay.json" 2>"$dir/replay.err" || fail "stored_order_evidence of a replay step failed: $(cat "$dir/replay.err")"
  evidence_calls "$dir/replay-calls" || fail "a replay step's evidence export has a statement_timeout over its 600 s"
  for t in "doc_checkpoints where artifact_id = '$id'" "artifact_versions where artifact_id = '$id' order by number" \
    "doc_updates where artifact_id = '$id' order by version" "doc_snapshots where artifact_id = '$id' order by name"; do
    grep -qxF -- "$(psql_call dispatch_replay) \\copy (select * from $t) to stdout with csv header" "$dir/replay-calls" ||
      fail "a replay step's evidence export did not \\copy $t from its template dispatch_replay: $(cat "$dir/replay-calls")"
  done
  grep -qxF -- "$(psql_call dispatch) \\copy (select e.* from events e where (e.artifact_id = '$id' or e.issue_key = (select issue_key from artifacts where id = '$id')) and e.created_at >= '$since' order by e.seq) to stdout with csv header" "$dir/replay-calls" ||
    fail "a replay step's evidence export did not \\copy the issue events since its window start from database dispatch: $(cat "$dir/replay-calls")"
  [ "$(grep -cF -- ' -d dispatch_replay ' "$dir/replay-calls") $(grep -cF -- ' -d dispatch ' "$dir/replay-calls") $(wc -l <"$dir/replay-calls")" = "4 6 10" ] ||
    fail "a replay step's evidence export is not 4 calls on dispatch_replay and 6 on dispatch: $(cat "$dir/replay-calls")"
  jq -e --argjson ends "$ends" --arg a "$id" '. == [{artifact: $a, versions: [], files: ($ends + {"start-doc_checkpoints.csv.gz": 0,
    "start-artifact_versions.csv.gz": 0, "start-doc_updates.csv.gz": 1, "start-doc_snapshots.csv.gz": 0})}]' "$dir/replay.json" >/dev/null ||
    fail "a replay step's evidence is wrong: $(cat "$dir/replay.json")"
  # A step whose reset.json names no template: no start-* export, each named in error.
  : >"$fake/kubectl.log"
  stored_order_evidence n "$dir/out.txt" "$dir/none" "$since" >"$dir/none.json" 2>"$dir/none.err" || fail "stored_order_evidence without a template failed: $(cat "$dir/none.err")"
  ! grep -qF -- '-d dispatch_' "$fake/kubectl.log" || fail "the evidence export without a template read a template database: $(grep -F -- '-d dispatch_' "$fake/kubectl.log")"
  jq -e --argjson ends "$ends" --arg a "$id" --arg why "not exported: the step's reset.json names no template database" \
    '. == [{artifact: $a, versions: [], files: $ends,
      error: ["doc_checkpoints", "artifact_versions", "doc_updates", "doc_snapshots" | "start-\(.).csv.gz: \($why)"]}]' "$dir/none.json" >/dev/null ||
    fail "the evidence without a template does not name each start-* table as not exported: $(cat "$dir/none.json")"
)
pass "the evidence export reads the start-* tables from the template the step was reset from (dispatch_replay for a replay), the rest and the issue events since the window start from dispatch, and names each start-* table when reset.json names no template"

# ---- (m) browser typing's documents ---------------------------------------------------------------

(
  # shellcheck source=packages/envoy/loadtest/cluster/cluster.sh
  source "$cluster"
  dir=$tmp/typing-docs
  write_typing_bundle "$dir/bundle" "$dir/ids"
  # 0-5m: doc-1 (3 writes), then doc-2 and doc-3 (2 each, doc-2 first by logged id); doc-4 has no
  # replay_ids row, file-1 is a file, doc-5 is not in the state.
  [ "$(typing_docs_replay "$dir/bundle" 0 300 2 "$dir/ids" | tr '\n' ' ')" = "$typing_l1 $typing_l2 " ] ||
    fail "the replay's 2 typing documents in 0-5m are not doc-1 and doc-2's copy ids: $(typing_docs_replay "$dir/bundle" 0 300 2 "$dir/ids" | tr '\n' ' ')"
  [ "$(typing_docs_replay "$dir/bundle" 0 300 20 "$dir/ids" | tr '\n' ' ')" = "$typing_l1 $typing_l2 $typing_l3 " ] ||
    fail "the replay's typing documents in 0-5m are not doc-1, doc-2 and doc-3's copy ids, most writes first"
  [ "$(typing_docs_replay "$dir/bundle" 300 600 20 "$dir/ids")" = "$typing_l3" ] ||
    fail "the replay's typing documents in 5-10m are not doc-3's copy id alone: $(typing_docs_replay "$dir/bundle" 300 600 20 "$dir/ids")"
  [ -z "$(typing_docs_replay "$dir/bundle" 0 300 20 /dev/null)" ] || fail "a replay with no replay_ids rows still chose typing documents"
  # A load step: loadgen plan-docs' documents, most planned versions first, with their counts and,
  # under 10 planned versions for the Kth, one warning line.
  LOADGEN=$dir/loadgen RUN_DIR=$dir
  cat >"$LOADGEN" <<'PLAN'
#!/usr/bin/env bash
# A plan-docs that prints its flags on the first line of FAKE_DIR/plan-docs.args and the plan
# PLAN_DOCS_JSON holds, cut to -top.
printf '%s\n' "$*" >"$FAKE_DIR/plan-docs.args"
top=20 prev=""
for a in "$@"; do
  [ "$prev" != -top ] || top=$a
  prev=$a
done
jq -c --argjson top "$top" '.[:$top]' <<<"$PLAN_DOCS_JSON"
PLAN
  chmod +x "$LOADGEN"
  plan() { jq -nc --args '[$ARGS.positional[] | split(":") | {artifact: .[0], edits: (.[1] | tonumber), uploads: (.[2] | tonumber), versions: ((.[1] | tonumber) + (.[2] | tonumber))}]' "$@"; }
  export PLAN_DOCS_JSON
  PLAN_DOCS_JSON=$(plan d-a:30:30 d-b:20:20 d-c:8:1)
  TYPING_LIST=() TYPING_PLANNED=null
  typing_plan_step 10x-typing "$dir/seed.json" 400 2 40 30s 10m 1 2>"$dir/warn" || fail "typing_plan_step failed: $(cat "$dir/warn")"
  [ "${TYPING_LIST[*]}" = "d-a d-b" ] || fail "a load step's typing documents are not plan-docs' first 2: ${TYPING_LIST[*]}"
  [ "$TYPING_PLANNED" = '{"d-a":60,"d-b":40}' ] || fail "the planned versions of the typed documents are wrong: $TYPING_PLANNED"
  [ ! -s "$dir/warn" ] || fail "a step whose 2nd typed document has 40 planned versions warned: $(cat "$dir/warn")"
  [ "$(cat "$FAKE_DIR/plan-docs.args")" = "plan-docs -json -seed $dir/seed.json -sessions 400 -top 2 -events 40 -warmup 30s -duration 10m -rng-seed 1" ] ||
    fail "typing_plan_step did not run plan-docs with the step's own flags: $(cat "$FAKE_DIR/plan-docs.args")"
  # The Kth document under 10 planned versions, and fewer documents than K: one warning line each.
  typing_plan_step thin "$dir/seed.json" 400 3 40 30s 10m 1 2>"$dir/warn" || fail "typing_plan_step failed: $(cat "$dir/warn")"
  { [ "$(wc -l <"$dir/warn")" = 1 ] && grep -qF 'WARNING: step thin: typed document number 3 has 9 planned versions, under the 10 versions' "$dir/warn"; } ||
    fail "a step whose third typed document has 9 planned versions did not warn once: $(cat "$dir/warn")"
  [ "${TYPING_LIST[*]}" = "d-a d-b d-c" ] || fail "a warned step's typing documents are not plan-docs' 3: ${TYPING_LIST[*]}"
  typing_plan_step thin "$dir/seed.json" 400 4 40 30s 10m 1 2>"$dir/warn" || fail "typing_plan_step failed: $(cat "$dir/warn")"
  { grep -qF 'typed document number 4 has 0 planned versions' "$dir/warn" && grep -qF 'named 3 documents of --typing-docs 4' "$dir/warn"; } ||
    fail "a step with fewer planned documents than --typing-docs did not warn with 0: $(cat "$dir/warn")"
)
pass "a replay types into the documents with the most agent writes in its sub-window, mapped through replay_ids; a load step into the documents loadgen plan-docs says its own writes plan the most versions for, recording each one's planned count and warning when the Kth has fewer than 10"

# ---- (n) the retry of a read-only kubectl exec ----------------------------------------------------

(
  # shellcheck source=packages/envoy/loadtest/cluster/cluster.sh
  source "$cluster"
  NS=$ns
  export FAKE_EXEC_ERRORS=$tmp/exec-errors FAKE_FAST_SLEEP=5
  dial='Error from server: error dialing backend: dial timeout, backstop'
  notfound='Error from server (NotFound): pods "postgres-0" not found'
  # calls_after ERRORS... CMD...: CMD after the exec errors ERRORS (up to --), with its output in
  # $tmp/retry.out and .err, its status in RC, and the kubectl calls and sleeps it made in CALLS
  # and SLEEPS.
  calls_after() {
    : >"$FAKE_EXEC_ERRORS"
    while [ "$1" != -- ]; do
      printf '%s\n' "$1" >>"$FAKE_EXEC_ERRORS"
      shift
    done
    shift
    : >"$fake/kubectl.log"
    rm -f "$fake/sleep.log"
    local mark
    mark=$(own_calls_mark)
    RC=0
    "$@" >"$tmp/retry.out" 2>"$tmp/retry.err" || RC=$?
    CALLS=$(own_calls_since "$mark" | wc -l)
    SLEEPS=""
    [ ! -f "$fake/sleep.log" ] || SLEEPS=$(tr '\n' ' ' <"$fake/sleep.log")
  }
  calls_after "$dial" -- psql_at postgres 'select version()'
  { ((RC == 0)) && [ "$(cat "$tmp/retry.out")" = 'PostgreSQL 18.6 (fake)' ] && ((CALLS == 2)) && [ "$SLEEPS" = "5 " ]; } ||
    fail "a psql read did not retry once 5 s after a dial timeout: rc $RC, $CALLS calls, sleeps '$SLEEPS', output $(cat "$tmp/retry.out")"
  grep -qF "retrying once in 5 s" "$tmp/retry.err" || fail "the retry was not said: $(cat "$tmp/retry.err")"
  for e in 'The connection to the server 10.0.0.1:443 was refused - did you specify the right host or port?' \
    'error: read tcp 10.0.0.2:41000->10.0.0.1:443: read: connection reset by peer' \
    'Error from server: error dialing backend: dial tcp 10.0.0.3:10250: connect: connection refused'; do
    calls_after "$e" -- runner_has "$fake/token" /work/none -f
    { ((CALLS == 2)) && [ "$SLEEPS" = "5 " ]; } || fail "a runner read was not retried after '$e': $CALLS calls, sleeps '$SLEEPS'"
  done
  calls_after "$dial" "$dial" -- psql_at postgres 'select version()'
  { ((RC != 0)) && ((CALLS == 2)) && [ "$SLEEPS" = "5 " ] && grep -qxF "$dial" "$tmp/retry.err"; } ||
    fail "two dial timeouts in a row were not one retry, then the failure: rc $RC, $CALLS calls, sleeps '$SLEEPS'"
  calls_after "$notfound" -- psql_at postgres 'select version()'
  { ((RC != 0)) && ((CALLS == 1)) && [ -z "$SLEEPS" ] && grep -qxF "$notfound" "$tmp/retry.err"; } ||
    fail "a read was retried after an error that is not transient: rc $RC, $CALLS calls, sleeps '$SLEEPS'"
  # The write itself is one call; the lock read before it is postgres_exec's guard.
  calls_after "$dial" -- psql_write postgres 'drop database if exists dispatch with (force)'
  psql_calls=$(grep -c -- 'exec postgres-0 -c postgres -- psql' "$fake/kubectl.log" || true)
  { ((RC != 0)) && [ "$psql_calls" = 1 ] && [ -z "$SLEEPS" ]; } ||
    fail "a psql write was retried after a dial timeout: rc $RC, $psql_calls psql calls of $CALLS"
  NATS_BOX_POD='nats-box-7f6d'
  calls_after "$dial" -- nats_box stream ls --names
  { ((RC == 0)) && ((CALLS == 2)) && [ "$(cat "$tmp/retry.out")" = ENVOY_NOTIFICATIONS ]; } || fail "a nats-box listing was not retried after a dial timeout"
  calls_after "$dial" -- nats_box kv del interests -f
  { ((RC != 0)) && ((CALLS == 1)) && [ -z "$SLEEPS" ]; } || fail "a nats-box removal was retried after a dial timeout"
)
pass "a read-only kubectl exec is retried once 5 s after a dial timeout or a refused or reset API server connection, and never after another error; a write is never retried"

# (o) The heartbeat renews the lock only while a command of its run is alive. The daemons run in a
# session of their own, so a run whose command dies without its EXIT trap (a killed process, a
# worker turn the daemon interrupts, an OOM) leaves the heartbeat patching the lock every 60 s for
# ever: the lock never ages, up never calls it stale and never names the down command, and the
# full-size copy runs on with nothing driving it.
reset_fake
export LOADTEST_CLUSTER_ROOT=$tmp/root-orphan FAKE_FAST_SLEEP=60
# The daemons stay in their first period until the heartbeat's pid is read (FAKE_SLEEP_GATE): with
# fast periods the heartbeat could otherwise stop, and take its pidfile with it, before that read.
FAKE_SLEEP_GATE=$fake/root-orphan.gate run_cluster up "${up_args[@]}" --dispatch-commit "$commit_ok"
((RC == 0)) || fail "up exited $RC"
orphan_dir=$(find "$LOADTEST_CLUSTER_ROOT" -mindepth 1 -maxdepth 1 -type d)
orphan_hb=$(<"$orphan_dir/heartbeat.pid")
kill -0 "$orphan_hb" 2>/dev/null ||
  fail "the heartbeat up started (pid $orphan_hb) is not running, though the gate holds it in its first period: $(cat "$orphan_dir/logs/heartbeat.log")"
: >"$fake/root-orphan.gate"
# up has returned, so no cluster.sh command of this run is alive any more.
for ((i = 0; i < 50; i++)); do
  kill -0 "$orphan_hb" 2>/dev/null || break
  sleep 0.1
done
orphan_alive=no
kill -0 "$orphan_hb" 2>/dev/null && orphan_alive=yes
[ "$orphan_alive" = no ] ||
  fail "the heartbeat daemon (pid $orphan_hb) still runs 5 s after the last command of its run ended: it renews the lock for ever, so the lock never goes stale and the copy is never reclaimed"
orphan_patches=$(grep -c "patch configmap dispatch-loadtest-lock" "$fake/kubectl.log" || true)
# Once the heartbeat's session is gone, nothing in it can patch the lock again.
wait_for "the heartbeat (pid $orphan_hb) and every process of its session to end after up has returned" \
  session_gone "$orphan_hb"
orphan_patches_after=$(grep -c "patch configmap dispatch-loadtest-lock" "$fake/kubectl.log" || true)
run_cluster down --namespace "$ns"
[ "$orphan_patches_after" = "$orphan_patches" ] ||
  fail "the lock was patched $((orphan_patches_after - orphan_patches)) more times after the last command of the run ended: an abandoned run keeps its lock fresh"
unset FAKE_FAST_SLEEP
pass "the heartbeat stops once no command of its run is alive, so an abandoned run's lock goes stale"

# (p) stored_order_summary reads the summary line of INFRA-707's checker at eb0fe0be and later,
# which ends it with ` unchecked=N` (a document the run compared nothing of) and exits 1. The
# regex anchored at `failed=N$` matches no such line, so every count of stored-order.json and of
# STORED-ORDER.md reads null, as if the checker had never printed a summary.
(
  so_checker=$(jq -nc --arg c "$commit_ok" '{dispatch_commit: $c, built_from: $c, overlay_source: null,
    overlay_files: [], registration: null, renderer_matches: true, sha256: "f00d"}')
  # shellcheck source=packages/envoy/loadtest/cluster/cluster.sh
  source "$cluster"
  printf 'stored-order: documents=5 clean=2 mismatched=1 refused=0 failed=0 unchecked=2\n' >"$tmp/so-unchecked.txt"
  stored_order_summary "$tmp/so-unchecked.txt" "$so_checker" 1 2026-10-29T00:00:00Z >"$tmp/so-unchecked.json"
  jq -e '.documents == 5 and .clean == 2 and .mismatched == 1 and .refused == 0 and .failed == 0 and .unchecked == 2' \
    "$tmp/so-unchecked.json" >/dev/null ||
    fail "stored-order.json of a summary line ending ' unchecked=2' is $(jq -c '{documents, clean, mismatched, refused, failed, unchecked}' "$tmp/so-unchecked.json"): the checker's counts are lost"
  printf 'stored-order: documents=3 clean=3 mismatched=0 refused=0 failed=0\n' >"$tmp/so-plain.txt"
  stored_order_summary "$tmp/so-plain.txt" "$so_checker" 0 2026-10-29T00:00:00Z >"$tmp/so-plain.json"
  jq -e '.documents == 3 and .clean == 3 and (.unchecked == null)' "$tmp/so-plain.json" >/dev/null ||
    fail "stored-order.json of a summary line without unchecked is $(jq -c '{documents, clean, unchecked}' "$tmp/so-plain.json")"
)
pass "stored_order_summary reads a summary line that ends with unchecked=N, and one without it"
}

part_daemons() {

# (q) A copy-back of a step's files from the runner that failed. The step's files are then missing
# here, so the step is a failed one (step-failed.json kind copy_back), not a complete step whose
# directory holds no summary.json; the cut stream leaves no truncated file behind, since a
# truncated summary.json fails loadgen curves and tables for the whole run; and the files stay in
# the runner, so nothing of the step is removed there.
reset_fake
export LOADTEST_CLUSTER_ROOT=$tmp/root-copyback
run_cluster up "${up_args[@]}" --dispatch-commit "$commit_ok"
((RC == 0)) || fail "up exited $RC"
run=$(jq -r .data.run "$fake/lock.json")
run_dir=$LOADTEST_CLUSTER_ROOT/$run
run_cluster seed --namespace "$ns"
((RC == 0)) || fail "seed exited $RC"
FAKE_COPY_BACK_FAIL=1 run_cluster step --namespace "$ns" cut 1 --duration 1m
unset FAKE_COPY_BACK_FAIL
((RC == 0)) || fail "a step whose copy-back failed exited $RC"
cut_dir=$run_dir/steps/cut
jq -e '[.reasons[] | select(.kind == "copy_back")] | length == 1' "$cut_dir/step-failed.json" >/dev/null 2>&1 ||
  fail "a step whose copy-back failed holds no step-failed.json reason of kind copy_back: $(cat "$cut_dir/step-failed.json" 2>/dev/null)"
jq -e '[.reasons[] | select(.kind == "copy_back")][0].detail | test("/work/steps/cut")' "$cut_dir/step-failed.json" >/dev/null ||
  fail "the copy_back reason does not say where the step's files stayed: $(cat "$cut_dir/step-failed.json")"
for f in summary.json meta.json; do
  [ ! -e "$cut_dir/$f" ] ||
    fail "the cut stream left $f ($(stat -c %s "$cut_dir/$f") bytes) in the step directory: a truncated file fails loadgen curves and tables for the whole run"
done
[ -z "$(find "$cut_dir" -maxdepth 1 -name '.copy-back.*')" ] || fail "the copy-back left its scratch directory in $cut_dir"
grep -qF 'step cut failed: copy_back' "$tmp/out" || fail "the step did not say that it failed because the copy-back did"
! grep -q -- "exec runner -c runner -- rm -rf /work/steps/cut " "$fake/kubectl.log" ||
  fail "the step directory was removed from the runner although the copy back failed"
run_cluster down --namespace "$ns"
pass "a step whose copy-back from the runner failed is marked failed with kind copy_back, keeps no truncated file of the cut stream, and leaves its files in the runner"

# (r) The sampler ends with its run's heartbeat. Its eight role loops, each holding a kubectl exec
# of a copy container, outlived every command of the run and the heartbeat alike: a killed run
# kept eight execs open for ever, and a run torn down from elsewhere appended an error line of
# each to cgroup.jsonl every 5 s with nothing left to read.
reset_fake
export LOADTEST_CLUSTER_ROOT=$tmp/root-sampler-stop FAKE_FAST_SLEEP=60
# Gated as in (o), so the sampler cannot stop, and take its pidfile with it, before its pid is read.
FAKE_SLEEP_GATE=$fake/root-sampler-stop.gate run_cluster up "${up_args[@]}" --dispatch-commit "$commit_ok"
((RC == 0)) || fail "up exited $RC"
sampler_dir=$LOADTEST_CLUSTER_ROOT/$(jq -r .data.run "$fake/lock.json")
sampler_pid=$(<"$sampler_dir/sampler.pid")
kill -0 "$sampler_pid" 2>/dev/null ||
  fail "the sampler up started (pid $sampler_pid) is not running, though the gate holds it in its first period: $(cat "$sampler_dir/logs/sampler.log")"
: >"$fake/root-sampler-stop.gate"
# up has returned, so no command of this run is alive: its heartbeat stops, and the sampler with it.
sampler_alive=yes
for ((i = 0; i < 200; i++)); do
  kill -0 "$sampler_pid" 2>/dev/null || {
    sampler_alive=no
    break
  }
  sleep 0.1
done
[ "$sampler_alive" = no ] ||
  fail "the sampler daemon (pid $sampler_pid) still runs 20 s after the last command of its run ended and its heartbeat stopped: its eight kubectl execs stay open and it appends an error line of each to cgroup.jsonl every 5 s for ever"
sampler_lines=$(wc -l <"$sampler_dir/cgroup.jsonl" 2>/dev/null || echo 0)
# Wait for the whole session so no role loop or its kubectl exec can still be running.
wait_for "the sampler (pid $sampler_pid) and every role loop and kubectl exec of its session to end after the heartbeat stops" \
  session_gone "$sampler_pid"
sampler_lines_after=$(wc -l <"$sampler_dir/cgroup.jsonl" 2>/dev/null || echo 0)
# Check before down, which removes the pidfile even if the sampler left it behind.
[ ! -f "$sampler_dir/sampler.pid" ] || fail "the sampler that stopped left its pidfile $sampler_dir/sampler.pid"
run_cluster down --namespace "$ns"
[ "$sampler_lines_after" = "$sampler_lines" ] ||
  fail "cgroup.jsonl grew by $((sampler_lines_after - sampler_lines)) lines while the sampler's session was ending: a role loop of it still sampled"
unset FAKE_FAST_SLEEP
pass "the sampler stops once no heartbeat of its run is alive, with the kubectl exec of every role loop, and removes its pidfile"

# (hh) A daemon that ends between two reads of its pidfile. The heartbeat and the sampler each
# remove their own pidfile when they end. stop_daemon read the pidfile twice: once to see that the
# daemon was alive, and once to get the pid it stops. A heartbeat that ended between those reads
# made the second read fail under set -e, and down of the typing run exited 1 (envoy-go-checks run
# 46180025050). Here the pidfile goes right after its first read. stop_daemon must still stop the
# daemon that read named, write nothing and exit 0.
(
  race_dir=$tmp/stop-race race_run=lt-20261128t000000-race
  mkdir -p "$race_dir"
  # A stand-in with the heartbeat's command line, in a session of its own as start_daemon starts
  # one: with job control off, setsid runs it in place, so $! is the stand-in itself. The subshell
  # that starts it ends at once, so the stand-in is no child of this shell and leaves no zombie
  # that kill -0 still finds.
  (
    set +m
    setsid bash -c 'trap "exit 0" TERM; while :; do "$0" 0.1; done' "$real_sleep" \
      _heartbeat --namespace "$ns" --run "$race_run" </dev/null >/dev/null 2>&1 &
    printf '%s\n' "$!" >"$race_dir/heartbeat.pid"
  )
  race_hb=$(<"$race_dir/heartbeat.pid")
  race_named() { tr '\0' ' ' <"/proc/$1/cmdline" 2>/dev/null | grep -qF -- "_heartbeat --namespace $ns --run $race_run"; }
  wait_for "the stand-in heartbeat (pid $race_hb) to carry the heartbeat's command line" race_named "$race_hb"
  # A bash of its own, as down is, so its set -e holds whatever context this case runs in. Its cat
  # removes the pidfile right after it reads it, as a heartbeat that ends there does.
  race_rc=0
  bash -c 'source "$1"
    NS=$2 RUN=$3 RUN_DIR=$4
    cat() {
      command cat "$@" || return
      [ "$*" != "-- $RUN_DIR/heartbeat.pid" ] || rm -f -- "$RUN_DIR/heartbeat.pid"
    }
    stop_daemon heartbeat' bash "$cluster" "$ns" "$race_run" "$race_dir" >"$tmp/stop-race.out" 2>&1 || race_rc=$?
  ((race_rc == 0)) || fail "stop_daemon exited $race_rc when the heartbeat's pidfile went right after its first read: $(<"$tmp/stop-race.out")"
  [ ! -s "$tmp/stop-race.out" ] || fail "stop_daemon wrote output when the heartbeat's pidfile went right after its first read: $(<"$tmp/stop-race.out")"
  [ ! -e "$race_dir/heartbeat.pid" ] || fail "the pidfile $race_dir/heartbeat.pid is back after stop_daemon"
  wait_for "the stand-in heartbeat (pid $race_hb), which stop_daemon's one read of its pidfile named, to end after its TERM" \
    all_gone "$race_hb"
)
pass "stop_daemon stops the daemon that its one read of the pidfile names, writes nothing and exits 0 when the daemon's pidfile goes right after that read"

# (s) The hold. all --keep leaves the copy up for the typing steps and replays its caller types by
# hand, but the heartbeat stops 60 s after the last command, so 15 min later any worker's up calls
# that lock stale and prints the down that deletes a copy an hour of seeding made. --keep-for, and
# cluster.sh hold, hold the run: the heartbeat renews the lock while the hold lasts, and only an
# expired hold lets the run age as an abandoned one.
reset_fake
export LOADTEST_CLUSTER_ROOT=$tmp/root-hold
run_cluster all "${up_args[@]}" --dispatch-commit "$commit_ok" --profile quick --keep-for 1h
((RC != 0)) || fail "all --keep-for without --keep was not refused"
grep -q -- '--keep-for is valid only with --keep' "$tmp/out" ||
  fail "all --keep-for without --keep did not say that the flag needs --keep: $(cat "$tmp/out")"
no_create || fail "all --keep-for without --keep created something before it refused"
export FAKE_FAST_SLEEP=60
run_cluster up "${up_args[@]}" --dispatch-commit "$commit_ok"
((RC == 0)) || fail "up exited $RC"
hold_run=$(jq -r .data.run "$fake/lock.json")
hold_dir=$LOADTEST_CLUSTER_ROOT/$hold_run
# up has returned, so no command of the run is alive and its heartbeat stops, as (o) proves.
for ((i = 0; i < 100; i++)); do
  [ -f "$hold_dir/heartbeat.pid" ] || break
  sleep 0.1
done
run_cluster hold --namespace "$ns" --for 1h
((RC == 0)) || fail "cluster.sh hold exited $RC: $(cat "$tmp/out")"
[ -f "$hold_dir/hold-until" ] || fail "hold wrote no hold-until in $hold_dir: $(cat "$tmp/out")"
hold_hb=$(<"$hold_dir/heartbeat.pid")
hold_patches=$(grep -c "patch configmap dispatch-loadtest-lock" "$fake/kubectl.log" || true)
# Wait on events, not on time: the fake sleep makes each 60 s cycle return at once, so a held
# heartbeat patches again and again; three more patches after hold returned, with no command of
# the run alive, are three cycles the hold kept going. The 300 s is a hang's backstop only.
hold_patches_after=$hold_patches
for ((i = 0; i < 3000; i++)); do
  hold_patches_after=$(grep -c "patch configmap dispatch-loadtest-lock" "$fake/kubectl.log" || true)
  ((hold_patches_after < hold_patches + 3)) || break
  kill -0 "$hold_hb" 2>/dev/null || break
  sleep 0.1
done
hold_alive=no
kill -0 "$hold_hb" 2>/dev/null && hold_alive=yes
[ "$hold_alive" = yes ] ||
  fail "the heartbeat of a held run stopped although no command of it runs: 15 min later another worker's up calls the kept copy stale and prints the down that deletes it"
((hold_patches_after >= hold_patches + 3)) ||
  fail "the heartbeat of a held run patched the lock no more than before ($hold_patches_after, was $hold_patches): the kept run's lock ages and goes stale"
run_cluster status --namespace "$ns"
grep -q 'hold: until ' "$tmp/out" || fail "status does not show the hold's expiry: $(cat "$tmp/out")"
# An expired hold holds nothing, so an abandoned kept run goes stale as any other.
printf '%s\n' "$((EPOCHSECONDS - 1))" >"$hold_dir/hold-until"
hold_expired_alive=yes
for ((i = 0; i < 200; i++)); do
  kill -0 "$hold_hb" 2>/dev/null || {
    hold_expired_alive=no
    break
  }
  sleep 0.1
done
run_cluster down --namespace "$ns"
[ "$hold_expired_alive" = no ] ||
  fail "the heartbeat went on renewing the lock 20 s after the hold expired: a kept run nobody extends never goes stale"
[ ! -f "$hold_dir/hold-until" ] || fail "down left the run's hold in $hold_dir"
unset FAKE_FAST_SLEEP
pass "all refuses --keep-for without --keep; a hold keeps the heartbeat renewing the lock with no command of the run alive, status shows its expiry, down removes it, and an expired hold stops the heartbeat"

# (t) The refusal of a stale lock. The heartbeat's age alone is no proof that the run is
# abandoned: a run held for typing steps may have outlived its hold, and the down command deletes
# a copy that hours of seeding and steps made. So the refusal names the lock's holder and issue
# and says to confirm with that issue's holder, before it gives the command.
reset_fake
export LOADTEST_CLUSTER_ROOT=$tmp/root-stale
write_lock "$other_run" "$(date -u -d '-20 minutes' +%Y-%m-%dT%H:%M:%SZ)"
run_cluster up "${up_args[@]}" --dispatch-commit "$commit_ok"
((RC == 2)) || fail "up against a stale lock exited $RC, not 2"
stale_confirm=$(grep -n -i 'confirm' "$tmp/out" | head -n1 | cut -d: -f1 || true)
[ -n "$stale_confirm" ] ||
  fail "up's stale refusal does not say to confirm with the holder that the run is abandoned before clearing it: $(cat "$tmp/out")"
grep -qi 'confirm with issue OTHER-9' "$tmp/out" ||
  fail "the confirm instruction does not name the holder's issue OTHER-9: $(cat "$tmp/out")"
grep -q 'holder is stale: pod other-worker-3, issue OTHER-9' "$tmp/out" ||
  fail "the stale line does not name the holder pod and issue the lock holds: $(cat "$tmp/out")"
stale_down=$(grep -n -- "cluster.sh down --namespace $ns --run $other_run" "$tmp/out" | head -n1 | cut -d: -f1 || true)
[ -n "$stale_down" ] || fail "up's stale refusal no longer gives the down command: $(cat "$tmp/out")"
((stale_confirm < stale_down)) ||
  fail "up gives the down command (line $stale_down) before it says to confirm with the holder (line $stale_confirm)"
rm -f "$fake/lock.json"
pass "up's refusal of a stale lock names the holder pod and issue and says to confirm with that issue's holder that the run is abandoned, before the down command that clears it"

# (u) One PID namespace drives a run. A Legion pod runs each role in a PID namespace of its own
# over one LOADTEST_CLUSTER_ROOT, so the pids another role recorded (the run's command files, the
# daemons' pidfiles) name nothing here: a command from this one would register itself as alive for
# a heartbeat it cannot see, and ensure_daemons would start a second pair of daemons on the same
# run. Only status and down, which register no command, run from another namespace.
reset_fake
export LOADTEST_CLUSTER_ROOT=$tmp/root-pidns
# Gated as in (o), and never opened: the daemons are killed below, still in their first period,
# however long up took after it started them.
FAKE_SLEEP_GATE=$fake/root-pidns.gate run_cluster up "${up_args[@]}" --dispatch-commit "$commit_ok"
((RC == 0)) || fail "up exited $RC"
pidns_run=$(jq -r .data.run "$fake/lock.json")
pidns_dir=$LOADTEST_CLUSTER_ROOT/$pidns_run
[ "$(jq -r '.pid_ns // ""' "$pidns_dir/state.json")" = "$(readlink /proc/self/ns/pid)" ] ||
  fail "up did not record its PID namespace in state.json: pid_ns is '$(jq -r '.pid_ns // ""' "$pidns_dir/state.json")', not $(readlink /proc/self/ns/pid)"
# The run as another role of the pod finds it: started in a PID namespace that is not this one.
jq '.pid_ns = "pid:[1]"' "$pidns_dir/state.json" >"$tmp/pidns-state.json"
mv "$tmp/pidns-state.json" "$pidns_dir/state.json"
chmod 600 "$pidns_dir/state.json"
for d in heartbeat sampler; do
  pidns_pid=$(<"$pidns_dir/$d.pid")
  kill -TERM -- "-$pidns_pid" 2>/dev/null || true
  rm -f "$pidns_dir/$d.pid"
done
rm -rf "$pidns_dir/commands"
run_cluster step --namespace "$ns" foreign 1 --duration 1m
((RC != 0)) || fail "a step of a run that another PID namespace started was not refused"
grep -qF 'pid:[1]' "$tmp/out" ||
  fail "the refusal does not name the PID namespace the run recorded: $(cat "$tmp/out")"
grep -qF 'only the role that ran up' "$tmp/out" ||
  fail "the refusal does not say that only the role that ran up can drive the run: $(cat "$tmp/out")"
grep -qF 'test-worker-0' "$tmp/out" || fail "the refusal does not name the holder pod: $(cat "$tmp/out")"
grep -qF 'TEST-1' "$tmp/out" || fail "the refusal does not name the holder's issue: $(cat "$tmp/out")"
[ ! -e "$pidns_dir/commands" ] ||
  fail "a command refused for its PID namespace registered itself in $pidns_dir/commands: $(ls "$pidns_dir/commands")"
[ ! -e "$pidns_dir/steps/foreign" ] || fail "the refused step made the step directory $pidns_dir/steps/foreign"
for d in heartbeat sampler; do
  [ ! -f "$pidns_dir/$d.pid" ] || fail "the refused command started the $d daemon of a run it cannot drive"
done
run_cluster status --namespace "$ns"
((RC == 0)) || fail "status of a run that another PID namespace started exited $RC: $(cat "$tmp/out")"
grep -q "run $pidns_run" "$tmp/out" || fail "status does not name the run: $(cat "$tmp/out")"
run_cluster down --namespace "$ns"
((RC == 0)) || fail "down of a run that another PID namespace started exited $RC: $(cat "$tmp/out")"
[ ! -f "$fake/lock.json" ] || fail "down of a run that another PID namespace started left the lock"
grep -q 'PID namespace pid:\[1\]' "$tmp/out" ||
  fail "down does not say that it cannot stop the daemons of a run another PID namespace started: $(cat "$tmp/out")"
pass "a command of a run another PID namespace started is refused before it registers anything or starts a daemon, while status still reads the run and down still deletes it"

# (v) The Postgres data volume. On a 20Gi volume, a live replay with browser typing on the
# reference seed filled it mid-run: Postgres crash-looped with `FATAL: could not write to file
# "pg_wal/xlogtemp.49": No space left on device`, and the step's stored-order check could not even
# connect, so the step and every later one of that run measured nothing. up now sizes the claim
# (--pg-volume, refused above what the namespace's quota leaves beside NATS's three 20Gi claims),
# and every step reads the volume before its load and every 30 s while the load runs: too little
# free space is a failed step (kind pg_disk) that sends no load, or whose load the watcher stops,
# never a Postgres that fills its volume.
reset_fake
export LOADTEST_CLUSTER_ROOT=$tmp/root-pgdisk
# A fifth of the volume is used in the second reading of the step that keeps its room.
readonly pg_used_mid=32212254720 pg_free_mid=128849018880
run_cluster up "${up_args[@]}" --dispatch-commit "$commit_ok" --pg-volume 300Gi
((RC != 0)) || fail "up accepted --pg-volume 300Gi, which the namespace's quota cannot hold beside NATS"
grep -q -- '--pg-volume 300Gi is more than the 240Gi' "$tmp/out" ||
  fail "up's refusal of --pg-volume 300Gi does not name what the quota leaves: $(cat "$tmp/out")"
no_create || fail "up created something before refusing --pg-volume 300Gi"
run_cluster up "${up_args[@]}" --dispatch-commit "$commit_ok" --pg-volume 150
{ ((RC != 0)) && grep -q -- "--pg-volume '150' is not a whole number of Gi" "$tmp/out"; } ||
  fail "up accepted a --pg-volume that is not a whole number of Gi: $(cat "$tmp/out")"
no_create || fail "up created something before refusing a --pg-volume that is not Gi"
run_cluster up "${up_args[@]}" --dispatch-commit "$commit_ok" --pg-volume 150Gi
((RC == 0)) || fail "up --pg-volume 150Gi exited $RC: $(cat "$tmp/out")"
pg_run=$(jq -r .data.run "$fake/lock.json")
pg_dir=$LOADTEST_CLUSTER_ROOT/$pg_run
[ "$(grep -c '^ *storage: 150Gi$' "$fake/applied.yaml")" = 1 ] ||
  fail "the Postgres claim is not the --pg-volume 150Gi it was given: $(grep -n 'storage:' "$fake/applied.yaml")"
[ "$(jq -r .postgres.volume "$pg_dir/state.json")" = 150Gi ] ||
  fail "state.json does not record the data volume: $(jq -c .postgres "$pg_dir/state.json")"
grep -q 'data volume (claim data-postgres-0 on premium-rwo): 150Gi' "$tmp/out" ||
  fail "up did not print the Postgres data volume with the other sizes: $(cat "$tmp/out")"
run_cluster seed --namespace "$ns"
((RC == 0)) || fail "seed exited $RC: $(cat "$tmp/out")"

# A step that starts with less than 15% of the volume free sends no load at all.
df_seq "$pg_size $pg_used_high $pg_free_high"
FAKE_PG_DF_SEQ=$fake/df-seq run_cluster step --namespace "$ns" pgfull 1 --duration 1m
((RC != 0)) || fail "a step that started under the free-space threshold exited 0"
! grep -q '^step-pgfull ' "$fake/runner-starts" ||
  fail "a step that started under the free-space threshold still sent load: $(grep '^step-pgfull ' "$fake/runner-starts")"
jq -e '[.reasons[] | select(.kind == "pg_disk")] | length == 1' "$pg_dir/steps/pgfull/step-failed.json" >/dev/null 2>&1 ||
  fail "a step refused for free space holds no step-failed.json reason of kind pg_disk: $(cat "$pg_dir/steps/pgfull/step-failed.json" 2>/dev/null)"
for want in '/var/lib/postgresql/copy is 150.0 GiB' '135.0 GiB used' '15.0 GiB free (10% of it)' 'under the 15% (22.5 GiB)' '--pg-volume'; do
  grep -qF -- "$want" "$tmp/out" || fail "the refusal does not name '$want': $(cat "$tmp/out")"
done
jq -e --argjson u "$pg_used_high" '.samples | length == 1 and (.[0].used_bytes == $u)' "$pg_dir/steps/pgfull/pg-disk.json" >/dev/null ||
  fail "a refused step's pg-disk.json does not hold its one reading: $(cat "$pg_dir/steps/pgfull/pg-disk.json" 2>/dev/null)"

# A step whose free space falls under the threshold mid-run: the watcher stops its runner job and
# marks the step failed, and pg-disk.json keeps the peak it reached.
df_seq "$pg_size $pg_used_low $pg_free_low" "$pg_size $pg_used_high $pg_free_high"
FAKE_PG_DF_SEQ=$fake/df-seq FAKE_RC_UNTIL_STOP=1 FAKE_FAST_SLEEP="15 30" \
  run_cluster step --namespace "$ns" pgmid 1 --duration 1m
((RC == 0)) || fail "a step whose volume filled mid-run exited $RC: $(cat "$tmp/out")"
grep -q '^step-pgmid ' "$fake/runner-starts" || fail "the step sent no load, so it tests no watcher"
jq -e '[.reasons[] | select(.kind == "pg_disk")] | length == 1' "$pg_dir/steps/pgmid/step-failed.json" >/dev/null 2>&1 ||
  fail "a step whose volume filled mid-run holds no step-failed.json reason of kind pg_disk: $(cat "$pg_dir/steps/pgmid/step-failed.json" 2>/dev/null)"
grep -qx 'step-pgmid' "$fake/runner-stops" ||
  fail "the disk watcher did not stop the step's runner job: $(cat "$fake/runner-stops" 2>/dev/null)"
jq -e --argjson peak "$pg_used_high" --argjson before "$pg_used_low" --argjson free "$pg_free_high" '
  .used_peak == $peak and .used_before == $before and .free_min == $free and .threshold_pct == 15' \
  "$pg_dir/steps/pgmid/pg-disk.json" >/dev/null ||
  fail "pg-disk.json does not hold the peak the step reached: $(cat "$pg_dir/steps/pgmid/pg-disk.json" 2>/dev/null)"
grep -q 'cgroup-merge .*/steps/pgmid ' "$fake/loadgen.log" ||
  fail "the step's after-work did not run after the watcher stopped its load"

# A step that keeps its room: no failure, and pg-disk.json holds the readings around the load.
df_seq "$pg_size $pg_used_low $pg_free_low" "$pg_size $pg_used_mid $pg_free_mid"
FAKE_PG_DF_SEQ=$fake/df-seq run_cluster step --namespace "$ns" pgok 1 --duration 1m
((RC == 0)) || fail "a step with room on the volume exited $RC: $(cat "$tmp/out")"
[ ! -f "$pg_dir/steps/pgok/step-failed.json" ] ||
  fail "a step with room on the volume was marked failed: $(cat "$pg_dir/steps/pgok/step-failed.json")"
jq -e --argjson size "$pg_size" --argjson before "$pg_used_low" --argjson after "$pg_used_mid" --argjson free "$pg_free_mid" '
  .size_bytes == $size and .used_before == $before and .used_after == $after and .used_peak == $after
  and .free_min == $free and .threshold_pct == 15 and (.samples | length) == 2
  and (.samples | map(has("at")) | all)' "$pg_dir/steps/pgok/pg-disk.json" >/dev/null ||
  fail "a normal step's pg-disk.json is wrong: $(cat "$pg_dir/steps/pgok/pg-disk.json" 2>/dev/null)"
[ "$(jq -r .postgres.volume "$pg_dir/steps/pgok/copy-meta.json")" = 150Gi ] ||
  fail "copy-meta.json does not record the data volume: $(jq -c .postgres "$pg_dir/steps/pgok/copy-meta.json")"
! grep -qx 'step-pgok' "$fake/runner-stops" 2>/dev/null ||
  fail "a step with room on the volume had its runner job stopped: $(cat "$fake/runner-stops")"
[ -z "$(find "$pg_dir/steps" -name '.pg-disk.jsonl')" ] || fail "a step left its readings file beside pg-disk.json"
unset FAKE_FAST_SLEEP
run_cluster down --namespace "$ns"
pass "up sizes the Postgres claim with --pg-volume and refuses one the quota cannot hold; a step under the free-space threshold sends no load, one that falls under it mid-run has its load stopped, both failed with kind pg_disk, and each step writes pg-disk.json"
}

part_stops() {

# (w) The liveness of what a step leaves on this pod. A step killed outright (a SIGKILL, an OOM, a
# worker turn cut short) runs neither pg_disk_watch_stop nor its EXIT trap, so its disk watcher
# read the volume every 30 s for ever and its wait on the runner job polled that job's .rc file on
# to its deadline. Step names, job names and pods repeat across runs, so the watcher would later
# record pg_disk in a dead step's directory and stop a new run's job of the same name, and the
# wait would TERM a new run's job of that name at the dead step's deadline.
reset_fake
export LOADTEST_CLUSTER_ROOT=$tmp/root-watchkill
run_cluster up "${up_args[@]}" --dispatch-commit "$commit_ok" --pg-volume 150Gi
((RC == 0)) || fail "up exited $RC: $(cat "$tmp/out")"
kill_run=$(jq -r .data.run "$fake/lock.json")
kill_dir=$LOADTEST_CLUSTER_ROOT/$kill_run/steps/pgkill
run_cluster seed --namespace "$ns"
((RC == 0)) || fail "seed exited $RC: $(cat "$tmp/out")"
# The step's load never ends (FAKE_RC_UNTIL_STOP) and the volume has room, so the watcher polls
# on. Its own 30 s poll is a fast sleep, which it records in sleep.log. The step's shell sits in
# runner_wait's 15 s nap when the kill arrives, as a step does while its load runs: that nap holds
# at a gate (FAKE_SLEEP_GATE on 15 s) until the case has killed the step, and every nap of the wait
# from then on is a fast one.
df_seq "$pg_size $pg_used_low $pg_free_low"
: >"$fake/sleep.log"
FAKE_PG_DF_SEQ=$fake/df-seq FAKE_RC_UNTIL_STOP=1 FAKE_FAST_SLEEP="15 30" \
  FAKE_SLEEP_GATE=$fake/root-watchkill.gate FAKE_SLEEP_GATE_SECONDS=15 \
  bash "$cluster" step --namespace "$ns" pgkill 1 --duration 1m >"$tmp/out" 2>&1 &
kill_step=$!
# The waits in this case are the step's own doing, never a stretch of wall clock: this one ends
# once the watcher has taken its first nap, which the fake sleep records, and the wait on the
# runner job has read the job's .rc once (FAKE_RC_UNTIL_STOP counts it in rc-polls), after which it
# naps at the gate; and at once if the step ends first.
watching=no
while kill -0 "$kill_step" 2>/dev/null; do
  if grep -qx 30 "$fake/sleep.log" && [ -f "$fake/rc-polls" ]; then
    watching=yes
    break
  fi
  sleep 0.05
done
[ "$watching" = yes ] ||
  fail "the step ended before its disk watcher took its first 30 s nap and its wait read the job's .rc, so it read the volume through no watcher or waited on no job: $(cat "$tmp/out")"
# The two subshells the SIGKILL leaves behind: the disk watcher, and the wait on the runner job
# in its command substitution. Each ends at its own next poll, and the assertions below wait for
# exactly these pids, so no clock decides how long a loaded box may take to reach that poll.
mapfile -t kill_kids < <(pgrep -P "$kill_step")
((${#kill_kids[@]} >= 2)) ||
  fail "the step shell has ${#kill_kids[@]} children, not its disk watcher and its wait on the runner job: $(cat "$tmp/out")"
kill -KILL "$kill_step"
# The zombie reaped, so the pid the watcher and the wait hold names no process any more. A watcher
# that is gone takes no 30 s nap and reads the volume no more; the step's runner_wait, in a
# command substitution the kill leaves behind too, naps at the gate and reads no volume, so the
# fake kubectl's df is the watcher's read alone.
wait "$kill_step" 2>/dev/null || true
# The wait's reads of its job's .rc so far, every one made before the kill: it naps at the gate
# until the gate opens just below, so its next poll is its first after the kill.
kill_rcs=$(grep -c -- 'exec runner -c runner -- cat /work/logs/step-pgkill.rc' "$fake/kubectl.log" || true)
: >"$fake/root-watchkill.gate"
# The watcher's own poll after the kill, which it says it stops at, or both subshells gone: no
# assertion, since a watcher that polls on fails the counts below.
# watcher_stopped_or_gone: the watcher said it stops, or the watcher and the wait have both ended.
watcher_stopped_or_gone() { grep -q 'disk watcher' "$tmp/out" || all_gone "${kill_kids[@]}"; }
wait_for "the killed step's disk watcher to say it stops at its poll after the kill, or it and the wait on the runner job (pids ${kill_kids[*]}) to end" \
  watcher_stopped_or_gone
# From here the volume is under the threshold: a watcher still polling records the dead step
# failed and stops the job step-pgkill, which a later run of a step of that name would be.
df_seq "$pg_size $pg_used_high $pg_free_high"
: >"$fake/sleep.log"
kill_dfs=$(grep -c -- 'df -B1 --output' "$fake/kubectl.log" || true)
# The step's wait on its runner job is a command substitution, a subshell of its own that the
# SIGKILL does not reach either. Left alone it polls /work/logs/step-pgkill.rc on and, at the
# step's deadline, TERMs the pid that job's .pid file names in whatever pod is named runner --
# which a later run's step of that name would be. Given the step shell's pid and start time it
# ends at its next poll instead, as the watcher does, so the kill leaves nothing of the step
# running here and no job is stopped. Nothing but cluster.sh ends them: the cleanup's kill of
# this suite's steps runs long after this.
# own_kids_gone PID...: whether none of the pids runs, for wait_for; prints this suite's step
# processes still running when one does.
own_kids_gone() {
  all_gone "$@" && return 0
  own_steps
  return 1
}
wait_for "the killed step's disk watcher and its wait on the runner job (pids ${kill_kids[*]}) to end at their next poll; polling on, the watcher records pg_disk in a dead step's directory and the wait stops the job step-pgkill at the step's deadline, which a later run's step of that name would be" \
  own_kids_gone "${kill_kids[@]}"
kill_rcs_after=$(grep -c -- 'exec runner -c runner -- cat /work/logs/step-pgkill.rc' "$fake/kubectl.log" || true)
[ "$kill_rcs_after" = "$kill_rcs" ] ||
  fail "the killed step's wait on its runner job read the job's .rc $((kill_rcs_after - kill_rcs)) more times after the kill before it ended: it polls on, and at the step's deadline stops the job step-pgkill, which a later run's step of that name would be"
kill_dfs_after=$(grep -c -- 'df -B1 --output' "$fake/kubectl.log" || true)
! grep -qx 'step-pgkill' "$fake/runner-stops" 2>/dev/null ||
  fail "the disk watcher of a killed step stopped the runner job step-pgkill after the kill: $(cat "$fake/runner-stops")"
[ ! -f "$kill_dir/step-failed.json" ] ||
  fail "the disk watcher of a killed step recorded it failed: $(cat "$kill_dir/step-failed.json")"
[ "$kill_dfs_after" = "$kill_dfs" ] ||
  fail "the killed step's disk watcher made $((kill_dfs_after - kill_dfs)) more reads of the volume before it ended: it reads on under the threshold"
! grep -qx 30 "$fake/sleep.log" ||
  fail "the killed step's disk watcher took $(grep -cx 30 "$fake/sleep.log") more 30 s naps after it was reaped: it polls on for ever"
[ -z "$(own_steps)" ] ||
  fail "the step still runs here although its disk watcher and its wait on the runner job ended: $(own_steps | tr '\n' ';')"
! grep -qx 'step-pgkill' "$fake/runner-stops" 2>/dev/null ||
  fail "the killed step's wait on its runner job stopped step-pgkill: $(cat "$fake/runner-stops")"
unset FAKE_FAST_SLEEP
run_cluster down --namespace "$ns"
# The same rule with a bound small enough to reach, the step's own being its window, grace and
# drain away: a wait whose step shell is gone ends at its first poll, printing nothing its caller
# would read as an exit status; a wait at its deadline stops nothing once the lock names another
# run, and neither does the step's own way out, which that wait starts (the step shell reads the
# wait's output under errexit, so it ends there and runs its EXIT trap: step_at_exit,
# typing_stop_at_exit, typing_stop, which would TERM typing-<name> and remove that step's
# document list in
# the pod named runner -- another run's by then); and a wait with no pid and start time (seed,
# seed-refs, seed-finish and typing_stop) is what it was, stopping its job at the deadline while
# the lock is its own run's.
(
  # shellcheck source=packages/envoy/loadtest/cluster/cluster.sh
  source "$cluster"
  NS=$ns
  set_run "$kill_run"
  mkdir -p "$RUN_DIR/logs" "$kill_dir"
  rm -f -- "$fake/runner-stops" "$fake/rc-polls"
  # The wait's own 15 s poll is a fast sleep here: the last wait below stops its job and then
  # polls its .rc once more, as a wait that stopped a job does, and no assertion waits on a clock.
  export FAKE_RC_UNTIL_STOP=1 FAKE_FAST_SLEEP=15
  sleep 60 &
  gone=$!
  gone_start=$(proc_start "$gone")
  kill -KILL "$gone"
  wait "$gone" 2>/dev/null || true
  wait_rc=0
  wait_out=$(runner_wait step-pgkill 2 "$RUN_DIR/logs" "$gone" "$gone_start" 2>/dev/null) || wait_rc=$?
  ! grep -qx 'step-pgkill' "$fake/runner-stops" 2>/dev/null ||
    fail "a wait whose step shell is gone stopped the runner job step-pgkill: $(cat "$fake/runner-stops")"
  [ -z "$wait_out" ] ||
    fail "a wait whose step shell is gone printed '$wait_out', which its caller reads as the job's exit status"
  ((wait_rc != 0)) || fail "a wait whose step shell is gone returned 0, which its caller reads as a job that ended"
  write_lock "$other_run" "$(utc_now)"
  self=$BASHPID
  self_start=$(proc_start "$self")
  wait_rc=0
  wait_out=$(runner_wait step-pgkill 0 "$RUN_DIR/logs" "$self" "$self_start" 2>/dev/null) || wait_rc=$?
  ! grep -qx 'step-pgkill' "$fake/runner-stops" 2>/dev/null ||
    fail "a wait at its deadline stopped step-pgkill although the lock names run $other_run: $(cat "$fake/runner-stops")"
  ((wait_rc != 0)) || fail "a wait that ended because the lock names another run returned 0"
  # What the step shell does next on that path: its EXIT trap, with the typing of a --typing step
  # still running as job typing-pgkill and its document list in TYPING_DIR.
  TYPING=1 TYPING_PEERS=2 TYPING_RATE=5 TYPING_DOCS=1
  TYPING_LIST=(doc-1)
  TYPING_STEP=(pgkill "$kill_dir")
  docs_rms=$(grep -c -- "rm -f $TYPING_DIR/pgkill.docs" "$fake/kubectl.log" || true)
  typing_stop_at_exit
  ! grep -qx 'typing-pgkill' "$fake/runner-stops" 2>/dev/null ||
    fail "the EXIT trap of a step that ended because the lock names run $other_run stopped the browser typing job typing-pgkill, which that run's typing is: $(cat "$fake/runner-stops")"
  [ "$(grep -c -- "rm -f $TYPING_DIR/pgkill.docs" "$fake/kubectl.log" || true)" = "$docs_rms" ] ||
    fail "that EXIT trap removed the step's typing document list from the runner, which is run $other_run's pod now"
  [ ! -e "$kill_dir/browsertype.json" ] && [ ! -e "$kill_dir/browsertype.txt" ] ||
    fail "that EXIT trap wrote a browsertype record of a job it must not touch: $(names "$kill_dir")"
  # The lock is this run's again, so a wait with no pid and start time stops its job as it did.
  write_lock "$kill_run" "$(utc_now)"
  rm -f -- "$fake/rc-polls"
  wait_out=$(runner_wait step-pgkill 0 "$RUN_DIR/logs" 2>/dev/null)
  [ "$wait_out" = timeout ] ||
    fail "a wait with no pid and start time printed '$wait_out' past its deadline, not timeout"
  grep -qx 'step-pgkill' "$fake/runner-stops" ||
    fail "a wait with no pid and start time did not stop its job past its deadline: $(cat "$fake/runner-stops" 2>/dev/null)"
)
rm -f -- "$fake/lock.json"
pass "the disk watcher and the runner-job wait of a step that was killed outright stop at their next poll, record nothing and stop no runner job; a wait stops no job at its deadline once the lock names another run, and the step's EXIT trap then stops no browser typing and removes no document list there"

# (x) A copy-back where heap.txt alone did not come back. Every other file of the step is here,
# so the step is a complete one: marking it failed (kind copy_back) would drop its row from the
# curves and the tables for a heap profile they take no number from. It is a note and the marker
# heap-missing.txt instead, and the runner keeps that heap.txt, the step's other files removed
# from it; an existence check that failed says so in its own words and leaves the runner whole,
# since the heap.txt that may be there would go with the rest. The marker is collected with the
# step, inside its tar, so it must say what the removal did and not what it was about to try: a
# removal that failed leaves every file of the step in the runner, and the marker says so.
reset_fake
export LOADTEST_CLUSTER_ROOT=$tmp/root-heapback
run_cluster up "${up_args[@]}" --dispatch-commit "$commit_ok"
((RC == 0)) || fail "up exited $RC: $(cat "$tmp/out")"
heap_dir=$LOADTEST_CLUSTER_ROOT/$(jq -r .data.run "$fake/lock.json")/steps/heapcut
run_cluster seed --namespace "$ns"
((RC == 0)) || fail "seed exited $RC: $(cat "$tmp/out")"
FAKE_HEAP_COPY_FAIL=1 run_cluster step --namespace "$ns" heapcut 1 --duration 1m
unset FAKE_HEAP_COPY_FAIL
((RC == 0)) || fail "a step whose heap.txt alone did not come back exited $RC: $(cat "$tmp/out")"
[ ! -f "$heap_dir/step-failed.json" ] ||
  fail "a step whose heap.txt alone did not come back was marked failed, so the curves and the tables lose its row: $(cat "$heap_dir/step-failed.json")"
[ -f "$heap_dir/summary.json" ] || fail "the step's summary.json did not come back: $(names "$heap_dir")"
[ ! -e "$heap_dir/heap.txt" ] && [ ! -e "$heap_dir/heap.txt.part" ] ||
  fail "the step directory holds a heap.txt the runner never sent whole: $(names "$heap_dir")"
heap_note='heap.txt (the step-end heap profile in text) was not copied back; it stays in the runner at /work/steps/heapcut/heap.txt; every other file of the step is here and was removed from the runner, and codepaths shows - for the MemStats rows.'
grep -qF "step heapcut: $heap_note" "$tmp/out" ||
  fail "the step does not say that heap.txt alone was not copied back: $(cat "$tmp/out")"
[ "$(cat "$heap_dir/heap-missing.txt" 2>/dev/null)" = "$heap_note" ] ||
  fail "the step directory keeps no heap-missing.txt holding the note: $(cat "$heap_dir/heap-missing.txt" 2>/dev/null)"
! grep -q -- "exec runner -c runner -- rm -rf /work/steps/heapcut " "$fake/kubectl.log" ||
  fail "the runner's step directory was removed whole although heap.txt stayed in it"
grep -qx heapcut "$fake/runner-heap-kept" 2>/dev/null ||
  fail "the step's other files were not removed from the runner, heap.txt apart: $(grep -c . "$fake/runner-heap-kept" 2>/dev/null)"
# The existence check itself failing: nothing of the step is removed from the runner, since a
# heap.txt that is there would go with it, and the note says what could not be read.
rm -f -- "$fake/runner-heap-kept"
heap_dir=$LOADTEST_CLUSTER_ROOT/$(jq -r .data.run "$fake/lock.json")/steps/heapask
FAKE_HEAP_EXISTS_FAIL=1 run_cluster step --namespace "$ns" heapask 1 --duration 1m
unset FAKE_HEAP_EXISTS_FAIL
((RC == 0)) || fail "a step whose heap.txt existence check failed exited $RC: $(cat "$tmp/out")"
[ ! -f "$heap_dir/step-failed.json" ] ||
  fail "a step whose heap.txt existence check failed was marked failed: $(cat "$heap_dir/step-failed.json")"
[ -f "$heap_dir/summary.json" ] || fail "the step's summary.json did not come back: $(names "$heap_dir")"
heap_ask_note='could not read whether /work/steps/heapask/heap.txt exists; the rest of the step is here, and codepaths shows - for the MemStats rows. Nothing of the step was removed from the runner.'
grep -qF "step heapask: $heap_ask_note" "$tmp/out" ||
  fail "the step does not say that the heap.txt existence check failed: $(cat "$tmp/out")"
[ "$(cat "$heap_dir/heap-missing.txt" 2>/dev/null)" = "$heap_ask_note" ] ||
  fail "the step directory keeps no heap-missing.txt holding that note: $(cat "$heap_dir/heap-missing.txt" 2>/dev/null)"
{ ! grep -q -- "exec runner -c runner -- rm -rf /work/steps/heapask " "$fake/kubectl.log" && [ ! -s "$fake/runner-heap-kept" ]; } ||
  fail "something of the step was removed from the runner although it is not known whether heap.txt is there"
# The removal of the step's other files failing too: the note and the marker say that every file
# of the step stays in the runner, never that they were removed.
rm -f -- "$fake/runner-heap-kept"
heap_dir=$LOADTEST_CLUSTER_ROOT/$(jq -r .data.run "$fake/lock.json")/steps/heapstay
FAKE_HEAP_COPY_FAIL=1 FAKE_HEAP_KEEP_REMOVE_FAIL=1 run_cluster step --namespace "$ns" heapstay 1 --duration 1m
unset FAKE_HEAP_COPY_FAIL FAKE_HEAP_KEEP_REMOVE_FAIL
((RC == 0)) || fail "a step whose heap.txt and whose removal both failed exited $RC: $(cat "$tmp/out")"
[ ! -f "$heap_dir/step-failed.json" ] ||
  fail "a step whose heap.txt alone did not come back was marked failed because the removal failed too: $(cat "$heap_dir/step-failed.json")"
[ -f "$heap_dir/summary.json" ] || fail "the step's summary.json did not come back: $(names "$heap_dir")"
heap_stay_note='heap.txt (the step-end heap profile in text) was not copied back; it stays in the runner at /work/steps/heapstay/heap.txt; every other file of the step is here; removing them from the runner failed, so they stay at /work/steps/heapstay, and codepaths shows - for the MemStats rows.'
[ "$(cat "$heap_dir/heap-missing.txt" 2>/dev/null)" = "$heap_stay_note" ] ||
  fail "heap-missing.txt, which collect packs with the step, does not say that the removal failed and the step's files stay in the runner: $(cat "$heap_dir/heap-missing.txt" 2>/dev/null)"
grep -qF "step heapstay: $heap_stay_note" "$tmp/out" ||
  fail "the step does not say that the removal of its files from the runner failed: $(cat "$tmp/out")"
[ ! -s "$fake/runner-heap-kept" ] ||
  fail "the runner recorded a removal although it failed: $(cat "$fake/runner-heap-kept")"
run_cluster down --namespace "$ns"
pass "a step whose heap.txt alone did not come back is complete, says so in a note and in heap-missing.txt written from what the removal did, and the runner keeps that heap.txt alone, or every file of the step when that removal failed; an existence check that failed removes nothing there"

# (y) The copy answers to fixed names -- the pods runner and postgres-0, the deployments dispatch
# and listener -- so every one of them reaches whatever run holds the namespace now. Once the
# lock names another run this run's files, pids and job names say nothing about who owns what
# they point at, and a stop, a write, a scale or a removal of this run's would hit that run's
# copy. So every write, kill and removal in those pods goes through one of five helpers that
# read the lock first -- runner_exec, postgres_exec, psql_write, runner_put, scale_to -- and each
# leaves the copy alone, saying which pod or deployment; a command whose --run names a run the
# lock does not is refused before it registers itself, naming both runs; and collect, which
# reads this pod's run directory and reaches no pod at all, packs and uploads its own run with
# such a --run, since nothing it does can touch the run that holds the namespace.
reset_fake
export LOADTEST_CLUSTER_ROOT=$tmp/root-othersrun
run_cluster up "${up_args[@]}" --dispatch-commit "$commit_ok" --browsertype-commit "$commit_bt"
((RC == 0)) || fail "up exited $RC: $(cat "$tmp/out")"
own_run=$(jq -r .data.run "$fake/lock.json")
own_dir=$LOADTEST_CLUSTER_ROOT/$own_run
# A run with results of its own, for the collect below.
run_cluster seed --namespace "$ns"
((RC == 0)) || fail "seed exited $RC: $(cat "$tmp/out")"
run_cluster step --namespace "$ns" packed 1 --duration 1m
((RC == 0)) || fail "the step packed exited $RC: $(cat "$tmp/out")"
# The namespace is another run's from here: the lock says so, whatever this pod still holds.
write_lock "$other_run" "$(date -u +%Y-%m-%dT%H:%M:%SZ)"
guard_out=$tmp/guard.out
(
  # shellcheck source=packages/envoy/loadtest/cluster/cluster.sh
  source "$cluster"
  NS=$ns
  set_run "$own_run"
  rm -f -- "$fake/runner-stops" "$fake/runner-starts" "$fake/runner-heap-kept"
  guard_rc=0
  runner_stop step-guard 2>"$guard_out" || guard_rc=$?
  ((guard_rc != 0)) || fail "runner_stop returned 0 although the lock names run $other_run"
  [ ! -s "$fake/runner-stops" ] ||
    fail "runner_stop TERMed the runner job step-guard, which is run $other_run's now: $(cat "$fake/runner-stops")"
  grep -qF "the lock no longer names run $own_run" "$guard_out" ||
    fail "runner_stop did not say why it stopped nothing: $(cat "$guard_out")"
  grep -qF 'the runner pod' "$guard_out" ||
    fail "runner_stop did not name the pod it left alone: $(cat "$guard_out")"
  guard_rc=0
  runner_step_remove guard 2>"$guard_out" || guard_rc=$?
  ((guard_rc != 0)) || fail "runner_step_remove returned 0 although the lock names run $other_run"
  ! grep -q -- 'exec runner -c runner -- rm -rf /work/steps/guard ' "$fake/kubectl.log" ||
    fail "runner_step_remove removed a step directory from run $other_run's runner"
  grep -qF 'they stay at /work/steps/guard' "$guard_out" ||
    fail "runner_step_remove did not say what it left in the runner: $(cat "$guard_out")"
  TYPING=1 TYPING_PEERS=2 TYPING_RATE=5 TYPING_DOCS=1
  TYPING_LIST=(doc-1)
  mkdir -p "$own_dir/steps/guard"
  # The document list: the runner holds /work/browsertype already (up put it there), so
  # put_executable copies nothing and that list's runner_put is typing_start's first call that
  # reaches the pod. Unguarded it would write this run's documents into the runner pod of run
  # $other_run and type into that run's copy.
  guard_rc=0
  starts=$(grep -c -- 'typing-guard /work/browsertype' "$fake/runner-starts" 2>/dev/null || true)
  copies=$(grep -c -- ' cp ' "$fake/kubectl.log" || true)
  (typing_start guard "$own_dir/steps/guard" 60) 2>"$guard_out" || guard_rc=$?
  ((guard_rc != 0)) || fail "typing_start returned 0 although the lock names run $other_run"
  [ ! -e "$fake/runner$TYPING_DIR/guard.docs" ] ||
    fail "typing_start's document list lies in the pod named runner, which is run $other_run's now"
  [ "$(grep -c -- ' cp ' "$fake/kubectl.log" || true)" = "$copies" ] ||
    fail "typing_start copied a file into run $other_run's runner: the runner holds browsertype already, so put_executable must copy nothing and the document list's runner_put must guard itself"
  [ "$(grep -c -- 'typing-guard /work/browsertype' "$fake/runner-starts" 2>/dev/null || true)" = "$starts" ] ||
    fail "typing_start started the browser typing job in run $other_run's runner pod: $(grep -- 'typing-guard /work/browsertype' "$fake/runner-starts")"
  grep -qF 'the runner pod' "$guard_out" ||
    fail "typing_start did not name the pod it left alone: $(cat "$guard_out")"
  typing_stop guard "$own_dir/steps/guard" 2>"$guard_out" ||
    fail "typing_stop returned non-zero while the lock names run $other_run; its callers treat that as a failure"
  [ ! -s "$fake/runner-stops" ] ||
    fail "typing_stop TERMed the browser typing job of run $other_run's copy: $(cat "$fake/runner-stops")"
  [ ! -e "$own_dir/steps/guard/browsertype.json" ] ||
    fail "typing_stop wrote a browsertype record of a job it never stopped"
  grep -qF 'typing-guard' "$guard_out" || fail "typing_stop did not name what it left alone: $(cat "$guard_out")"
  scales=$(grep -c -- 'scale deployment' "$fake/kubectl.log" || true)
  guard_rc=0
  (stop_copy) 2>"$guard_out" || guard_rc=$?
  ((guard_rc != 0)) || fail "stop_copy returned 0 although the lock names run $other_run"
  [ "$(grep -c -- 'scale deployment' "$fake/kubectl.log" || true)" = "$scales" ] ||
    fail "stop_copy scaled run $other_run's Dispatch or listener: $(grep -- 'scale deployment' "$fake/kubectl.log" | tail -n2)"
  grep -qF 'refusing to scale deployment dispatch to 0' "$guard_out" ||
    fail "stop_copy did not refuse the scale in its own words: $(cat "$guard_out")"
  grep -qF "the lock no longer names run $own_run" "$guard_out" ||
    fail "stop_copy did not say whose copy it left alone: $(cat "$guard_out")"
  guard_rc=0
  (runner_start step-guard /work/loadgen run) 2>"$guard_out" || guard_rc=$?
  ((guard_rc != 0)) || fail "runner_start returned 0 although the lock names run $other_run"
  [ ! -s "$fake/runner-starts" ] ||
    fail "runner_start sent a job into run $other_run's runner pod: $(cat "$fake/runner-starts")"
  grep -qF 'the runner pod' "$guard_out" || fail "runner_start did not say which pod it left alone: $(cat "$guard_out")"
  guard_rc=0
  calls=$(own_calls_mark)
  (runner_put "$cluster" /work/loadgen) 2>"$guard_out" || guard_rc=$?
  ((guard_rc != 0)) || fail "runner_put returned 0 although the lock names run $other_run"
  new_calls=$(own_calls_since "$calls")
  ! grep -q -- ' cp ' <<<"$new_calls" || fail "runner_put copied into run $other_run's runner pod: $(grep -- ' cp ' <<<"$new_calls")"
  guard_rc=0
  psqls=$(grep -c -- 'exec postgres-0 -c postgres -- psql' "$fake/kubectl.log" || true)
  psql_write postgres 'drop database if exists dispatch with (force)' 2>"$guard_out" || guard_rc=$?
  ((guard_rc != 0)) || fail "psql_write returned 0 although the lock names run $other_run"
  [ "$(grep -c -- 'exec postgres-0 -c postgres -- psql' "$fake/kubectl.log" || true)" = "$psqls" ] ||
    fail "psql_write ran SQL in run $other_run's Postgres pod: $(grep -- 'exec postgres-0 -c postgres -- psql' "$fake/kubectl.log" | tail -n1)"
  grep -qF 'the Postgres pod postgres-0' "$guard_out" ||
    fail "psql_write did not name the pod it left alone: $(cat "$guard_out")"
)
# collect reads this pod's run directory and runs loadgen here, so it packs and uploads run
# $own_run while run $other_run holds the namespace, without reading the lock at all.
: >"$fake/dispatch.log"
collect_calls=$(own_calls_mark)
run_cluster collect --namespace "$ns" --run "$own_run" --upload-issue TEST-1
((RC == 0)) || fail "collect --run $own_run exited $RC while the lock names run $other_run: $(cat "$tmp/out")"
[ -f "$own_dir/TABLES.md" ] || fail "collect --run $own_run wrote no TABLES.md: $(cat "$tmp/out")"
own_results=$(find "$own_dir/upload" -name 'cluster-load-test-*-raw-results.tar.zst.part00' | head -n1)
[ -n "$own_results" ] || fail "collect --run $own_run packed no part of phase results"
grep -q -- "--name ${own_results##*/}" "$fake/dispatch.log" ||
  fail "collect --run $own_run uploaded no part: $(cat "$fake/dispatch.log")"
collect_own=$(own_calls_since "$collect_calls")
! grep -q 'configmap dispatch-loadtest-lock' <<<"$collect_own" ||
  fail "collect --run $own_run read the lock, which names another run, although it reaches no pod of the copy"
# A command that drives the copy, named by --run, is refused before it drives run $other_run's.
run_cluster step --namespace "$ns" --run "$own_run" guardstep 1 --duration 1m
((RC != 0)) || fail "step --run $own_run ran although the lock names run $other_run: $(cat "$tmp/out")"
{ grep -qF "$own_run" "$tmp/out" && grep -qF "$other_run" "$tmp/out"; } ||
  fail "the refusal of --run $own_run does not name both runs: $(cat "$tmp/out")"
[ ! -e "$own_dir/steps/guardstep" ] || fail "the refused step made the step directory $own_dir/steps/guardstep"
run_cluster down --namespace "$ns" --run "$own_run"
((RC == 0)) || fail "down --run $own_run exited $RC: $(cat "$tmp/out")"
[ -f "$fake/lock.json" ] || fail "down --run $own_run deleted run $other_run's lock"
rm -f -- "$fake/lock.json"
pass "with the lock naming another run, runner_stop, runner_step_remove and typing_stop touch nothing of the copy, runner_start, runner_put, typing_start's document list, psql_write and stop_copy refuse outright, each naming the pod or deployment it left alone, a command whose --run names this run is refused, naming both runs, and collect packs and uploads that run without reading the lock"

# (z) The daemons' lock read. cmd__heartbeat and cmd__sampler come through use_run any-run,
# which reads no lock when --run names their run, as the daemons' own --run does; only after
# that do they write the pidfile that start_daemon waits for. So a refused API server
# connection would kill both daemons and the command
# that started them -- up right after it took the lock, every later command at ensure_daemons --
# although the parent read the lock already and the heartbeat's own loop was built to outlive
# exactly these errors (its patch tests the lock's run id, and a lock that names another run
# ends it).
#
# The guard fails closed ((aa) below), so up itself now stops at the first write into the copy
# it cannot read the lock for -- the scale that starts Dispatch and the listener, which comes
# after the heartbeat and before the sampler. This case takes that refusal and starts the
# sampler the way up starts it, the reads still failing, so that both daemons' pidfiles are
# still proved written with no lock read of their own.
reset_fake
export LOADTEST_CLUSTER_ROOT=$tmp/root-lockread
# Gated as in (o), and never opened: down below stops both daemons, and until then they stay in
# their first period. Past it the heartbeat, with no command of the run alive, would stop and take
# its pidfile with it, so the checks below would depend on coming within 60 s of its start.
FAKE_LOCK_GET_FAIL=1 FAKE_FAST_SLEEP=2 FAKE_SLEEP_GATE=$fake/root-lockread.gate run_cluster up "${up_args[@]}" --dispatch-commit "$commit_ok"
((RC != 0)) ||
  fail "up ran through although no read of the lock answered after it took one: the guard before a write into the copy fails closed: $(cat "$tmp/out")"
grep -qF "could not read the lock dispatch-loadtest-lock in $ns after 3 tries" "$tmp/out" ||
  fail "up did not stop at the guard of a write into the copy, naming the reads that failed: $(cat "$tmp/out")"
lockread_dir=$LOADTEST_CLUSTER_ROOT/$(jq -r .data.run "$fake/lock.json")
# The sampler, which up starts after that scale, started here exactly as up starts it.
(
  # shellcheck source=packages/envoy/loadtest/cluster/cluster.sh
  source "$cluster"
  NS=$ns
  set_run "${lockread_dir##*/}"
  export FAKE_LOCK_GET_FAIL=1 FAKE_SLEEP_GATE=$fake/root-lockread.gate
  start_daemon sampler
) || fail "the sampler did not start while every read of the lock fails: $(cat "$lockread_dir/logs/sampler.log" 2>/dev/null)"
for daemon in heartbeat sampler; do
  [ -f "$lockread_dir/$daemon.pid" ] ||
    fail "no $daemon started: it writes its pidfile only after a lock read that nothing retries ($(cat "$lockread_dir/logs/$daemon.log" 2>/dev/null))"
  kill -0 "$(<"$lockread_dir/$daemon.pid")" 2>/dev/null ||
    fail "the $daemon of run ${lockread_dir##*/} is not running: $(cat "$lockread_dir/logs/$daemon.log" 2>/dev/null)"
  ! grep -q 'could not read ConfigMap' "$lockread_dir/logs/$daemon.log" ||
    fail "the $daemon read the lock before it wrote its pidfile: $(cat "$lockread_dir/logs/$daemon.log")"
done
unset FAKE_LOCK_GET_FAIL
run_cluster down --namespace "$ns"
((RC == 0)) || fail "down exited $RC: $(cat "$tmp/out")"
pass "the daemons write their pidfile without reading the lock, so both start although every read of the lock fails, while the guard stops up itself at the first write into the copy"

# (aa) The guard fails closed. Reading the lock is how a write, a kill or a removal in the copy's
# fixed names -- the pods runner and postgres-0, the deployments dispatch and listener -- tells
# this run's copy from the copy of the run that holds the namespace now. A read that fails says
# nothing about whose that copy is, so it may not pass for this run's: the guard reads again, 3
# tries 2 s apart, and once every try has failed it stops its caller, which then kills, removes
# and writes nothing there and says why, in the words of that last failed read: the guard is the
# only one who saw them, and without them the note says a read failed and not what the API
# server answered. A read that answers after one that failed is an answer, and the caller acts
# on it.
reset_fake
export LOADTEST_CLUSTER_ROOT=$tmp/root-lockclosed
run_cluster up "${up_args[@]}" --dispatch-commit "$commit_ok"
((RC == 0)) || fail "up exited $RC: $(cat "$tmp/out")"
closed_run=$(jq -r .data.run "$fake/lock.json")
closed_out=$tmp/guard-closed.out
(
  # shellcheck source=packages/envoy/loadtest/cluster/cluster.sh
  source "$cluster"
  NS=$ns
  set_run "$closed_run"
  # The 2 s between two tries is the guard's own nap, which the fake sleep records and returns
  # from at once.
  export FAKE_FAST_SLEEP=2 FAKE_LOCK_GET_FAIL=1
  rm -f -- "$fake/runner-stops" "$fake/lock-get-fails"
  : >"$fake/sleep.log"
  reads=$(grep -c 'get configmap dispatch-loadtest-lock' "$fake/kubectl.log" || true)
  guard_rc=0
  runner_stop step-closed 2>"$closed_out" || guard_rc=$?
  ((guard_rc != 0)) || fail "runner_stop returned 0 although no read of the lock answered"
  [ ! -s "$fake/runner-stops" ] ||
    fail "runner_stop TERMed the runner job step-closed although it could not read the lock: $(cat "$fake/runner-stops")"
  grep -qF "could not read the lock dispatch-loadtest-lock in $ns after 3 tries" "$closed_out" ||
    fail "runner_stop did not say that no read of the lock answered: $(cat "$closed_out")"
  grep -qF 'The connection to the server 10.0.0.1:443 was refused' "$closed_out" ||
    fail "runner_stop's note does not carry what the failed read of the lock said: $(cat "$closed_out")"
  grep -qF 'the runner pod' "$closed_out" ||
    fail "runner_stop did not name the pod it left alone: $(cat "$closed_out")"
  tries=$(($(grep -c 'get configmap dispatch-loadtest-lock' "$fake/kubectl.log" || true) - reads))
  ((tries == 3)) || fail "the guard read the lock $tries times, not the 3 tries it gives a read that fails"
  [ "$(grep -cx 2 "$fake/sleep.log")" = 2 ] ||
    fail "the guard waited $(grep -cx 2 "$fake/sleep.log") times 2 s between its tries, not twice"
  guard_rc=0
  runner_step_remove closed 2>"$closed_out" || guard_rc=$?
  ((guard_rc != 0)) || fail "runner_step_remove returned 0 although no read of the lock answered"
  ! grep -q -- 'exec runner -c runner -- rm -rf /work/steps/closed ' "$fake/kubectl.log" ||
    fail "runner_step_remove removed a step directory from a runner pod it could not read the lock for"
  grep -qF 'they stay at /work/steps/closed' "$closed_out" ||
    fail "runner_step_remove did not say what it left in the runner: $(cat "$closed_out")"
  guard_rc=0
  removals=$(grep -c -- 'exec postgres-0 -c postgres -- rm -f' "$fake/kubectl.log" || true)
  postgres_exec rm -f /var/lib/postgresql/copy/replay-seed.dump 2>"$closed_out" || guard_rc=$?
  ((guard_rc != 0)) || fail "postgres_exec returned 0 although no read of the lock answered"
  [ "$(grep -c -- 'exec postgres-0 -c postgres -- rm -f' "$fake/kubectl.log" || true)" = "$removals" ] ||
    fail "postgres_exec removed the replay dump from a Postgres pod it could not read the lock for: $(grep -- 'exec postgres-0 -c postgres -- rm -f' "$fake/kubectl.log" | tail -n1)"
  grep -qF "could not read the lock dispatch-loadtest-lock in $ns after 3 tries" "$closed_out" ||
    fail "postgres_exec did not say that no read of the lock answered: $(cat "$closed_out")"
  grep -qF 'the Postgres pod postgres-0' "$closed_out" ||
    fail "postgres_exec did not name the pod it left alone: $(cat "$closed_out")"
  # The other side: the first read fails and the next answers the lock, which names this run, so
  # the caller acts.
  export FAKE_LOCK_GET_FAIL_TIMES=1
  rm -f -- "$fake/lock-get-fails" "$fake/runner-stops"
  runner_stop step-closed 2>"$closed_out" ||
    fail "runner_stop returned non-zero although the read after the failed one answered the lock: $(cat "$closed_out")"
  grep -qx step-closed "$fake/runner-stops" 2>/dev/null ||
    fail "runner_stop TERMed no job although the read after the failed one answered the lock: $(cat "$closed_out")"
)
run_cluster down --namespace "$ns"
((RC == 0)) || fail "down exited $RC: $(cat "$tmp/out")"
rm -f -- "$fake/lock-get-fails"
pass "a guarded write, kill or removal whose every read of the lock fails stops after 3 tries 2 s apart, touching nothing of the copy, saying so and carrying what that read said, and one whose read answers after a failed try acts"
}

part_waits() {

# keep_timer_readings FILE: in a shell that has sourced cluster.sh, timer_now also appends each
# reading to FILE, "WHAT SECOND" a line: the record of the clock runner_wait and pg_disk_watch_stop
# judge their bounds by, which the bounds of (dd) and (ee) are held to, rather than to this test's
# own clock. Where the case has made FAKE_DIR/clock, that clock is the fake one, which only the
# fake sleep's recorded waits move: a wait whose polls are fast sleeps then reaches a bound of
# seconds or minutes at the poll that would reach it in production, with no real second passing.
# shellcheck disable=SC2317 # timer_now runs where cluster.sh's waits call it, by name
keep_timer_readings() {
  timer_readings=$1
  : >"$timer_readings"
  timer_now() {
    if [ -f "$FAKE_DIR/clock" ]; then NOW=$(<"$FAKE_DIR/clock"); else NOW=$EPOCHSECONDS; fi
    printf '%s %s\n' "$*" "$NOW" >>"$timer_readings"
  }
}

# timer_lags PREFIX: for each reading in timer_readings whose WHAT starts with PREFIX, how many
# seconds past the second it judged (its due= or deadline=) it was read, one a line, in order.
timer_lags() {
  awk -v p="$1 " 'index($0, p) == 1 { d = $0; sub(/^.*(due|deadline)=/, "", d); sub(/ .*/, "", d); print $NF - d }' \
    "$timer_readings"
}

# ends_at_bound PREFIX BOUND: the readings of PREFIX (timer_lags) stay under BOUND seconds past
# their second until the last, which is at or past it: the wait ended at its first judgment past
# its bound, by its own clock, neither before its bound nor at a later one. Prints the lags when not.
ends_at_bound() {
  timer_lags "$1" | awk -v b="$2" '
    { lag[NR] = $1 }
    END {
      ok = NR > 0 && lag[NR] >= b
      for (i = 1; i < NR; i++) if (lag[i] >= b) ok = 0
      if (!ok) { for (i = 1; i <= NR; i++) printf "%s ", lag[i]; exit 1 }
    }'
}

# armed_after AT NEXT SECONDS: the first reading whose WHAT starts with NEXT, after the last that
# starts with AT, judges the second SECONDS after that reading of AT: the deadline the wait armed
# when it acted at AT. Prints both readings when not.
armed_after() {
  awk -v at="$1 " -v next_="$2 " -v s="$3" '
    index($0, at) == 1 { t = $NF; armed = ""; seen = 1; next }
    seen && armed == "" && index($0, next_) == 1 { armed = $0 }
    END {
      d = armed; sub(/^.*(due|deadline)=/, "", d); sub(/ .*/, "", d)
      if (!seen || armed == "" || d + 0 != t + s) { printf "%s at %s, then %s", at, t, armed; exit 1 }
    }' "$timer_readings"
}

# (bb) A lock no read answered is "act on nothing this time", never "stop watching". Failing
# closed is right either way, but the two cases are not the same: a lock that names another run
# says this run's copy is gone, while a lock the API server would not answer for says nothing at
# all -- and the step whose volume is filling, or whose job is past its deadline, is still
# running here. So the two guarded paths that come back, a step's disk watcher and its wait on
# the runner job, record nothing and stop nothing at a poll whose every read of the lock failed,
# and read the lock again at the next poll, where a read that answers decides it. Ending there
# instead would leave the watcher watching nothing while Postgres fills the volume, and would
# end the step at its deadline with the job it never stopped still sending load.
reset_fake
export LOADTEST_CLUSTER_ROOT=$tmp/root-lockunknown
run_cluster up "${up_args[@]}" --dispatch-commit "$commit_ok"
((RC == 0)) || fail "up exited $RC: $(cat "$tmp/out")"
unknown_run=$(jq -r .data.run "$fake/lock.json")
unknown_dir=$LOADTEST_CLUSTER_ROOT/$unknown_run/steps/pgunknown
unknown_out=$tmp/lock-unknown.out
(
  # shellcheck source=packages/envoy/loadtest/cluster/cluster.sh
  source "$cluster"
  NS=$ns
  set_run "$unknown_run"
  mkdir -p "$unknown_dir" "$RUN_DIR/logs"
  self=$BASHPID
  self_start=$(proc_start "$self")
  # The first three reads of the lock fail, which is one whole copy_is_ours (its 3 tries), and
  # every read after them answers the lock, which names this run. The naps the fake sleep
  # returns from at once are the guard's 2 s between tries, the watcher's 30 s poll and the
  # wait's 15 s poll, so no assertion below waits on a clock.
  export FAKE_FAST_SLEEP="2 15 30" FAKE_LOCK_GET_FAIL=1 FAKE_LOCK_GET_FAIL_TIMES=3 FAKE_RC_UNTIL_STOP=1
  export FAKE_PG_DF_SEQ=$fake/df-seq
  # The volume is under the threshold at every reading, so the watcher is about to act at its
  # first poll, where no read of the lock answers.
  df_seq "$pg_size $pg_used_high $pg_free_high"
  rm -f -- "$fake/lock-get-fails"
  : >"$fake/sleep.log"
  pg_disk_watch pgunknown "$unknown_dir" step-pgunknown "$unknown_dir/.pg-disk.jsonl" "$self" "$self_start" 2>"$unknown_out"
  grep -qF "could not read the lock dispatch-loadtest-lock in $ns after 3 tries" "$unknown_out" ||
    fail "the disk watcher did not say that no read of the lock answered: $(cat "$unknown_out")"
  [ "$(grep -cx 30 "$fake/sleep.log")" -ge 2 ] ||
    fail "the disk watcher took $(grep -cx 30 "$fake/sleep.log") poll(s): it stopped watching at the poll whose every read of the lock failed instead of reading again at the next one"
  jq -e '[.reasons[] | select(.kind == "pg_disk")] | length == 1' "$unknown_dir/step-failed.json" >/dev/null 2>&1 ||
    fail "the disk watcher recorded no pg_disk failure at the poll whose read of the lock answered: $(cat "$unknown_dir/step-failed.json" 2>/dev/null)"
  grep -qx 'step-pgunknown' "$fake/runner-stops" ||
    fail "the disk watcher stopped no runner job at the poll whose read of the lock answered: $(cat "$fake/runner-stops" 2>/dev/null)"
  # The wait on a runner job at its deadline: the stop it was refused because no read of the
  # lock answered is tried again at the next poll, and the job's .rc is polled on meanwhile.
  rm -f -- "$fake/lock-get-fails" "$fake/runner-stops" "$fake/rc-polls"
  : >"$fake/sleep.log"
  wait_rc=0
  wait_out=$(runner_wait step-pgunknown 0 "$RUN_DIR/logs" "$self" "$self_start" 2>"$unknown_out") || wait_rc=$?
  ((wait_rc == 0)) ||
    fail "a wait whose deadline fell on a poll where no read of the lock answered ended with status $wait_rc, giving up the step instead of trying the stop again at its next poll: $(cat "$unknown_out")"
  [ "$wait_out" = timeout ] ||
    fail "that wait printed '$wait_out', not the timeout its caller reads past the deadline: $(cat "$unknown_out")"
  grep -qx 'step-pgunknown' "$fake/runner-stops" ||
    fail "that wait stopped no job at the poll whose read of the lock answered: $(cat "$fake/runner-stops" 2>/dev/null)"
  grep -qF "could not read the lock dispatch-loadtest-lock in $ns after 3 tries" "$unknown_out" ||
    fail "that wait did not say why it stopped no job at the deadline whose reads all failed: $(cat "$unknown_out")"
  [ "$(grep -cx 15 "$fake/sleep.log")" -ge 1 ] ||
    fail "that wait polled no more after the deadline it stopped nothing at: it must keep polling the job's .rc"
  [ "$(cat "$fake/rc-polls" 2>/dev/null)" -ge 2 ] ||
    fail "that wait read the job's .rc $(cat "$fake/rc-polls" 2>/dev/null) time(s) after the deadline it stopped nothing at"
)
run_cluster down --namespace "$ns"
((RC == 0)) || fail "down exited $RC: $(cat "$tmp/out")"
rm -f -- "$fake/lock-get-fails"
pass "a poll whose every read of the lock failed stops nothing and records nothing, and the disk watcher and the runner-job wait read the lock again at their next poll, where an answer has the watcher record pg_disk and both stop the job"

# (cc) One option parse for both guarded execs. runner_exec and postgres_exec are one copy_exec,
# which reads the lock for the pod it is given and then runs kubectl: -t SECONDS and -i come in
# either order, the parse ends at the first argument that is neither, and the bound a -t gives
# is kube_for's, which no kubectl call records (it is timeout's own argument).
reset_fake
export LOADTEST_CLUSTER_ROOT=$tmp/root-copyexec
copyexec_calls=$tmp/kube-for.log
(
  # shellcheck source=packages/envoy/loadtest/cluster/cluster.sh
  source "$cluster"
  NS=$ns
  set_run lt-20261030t101010-cafe
  write_lock "$RUN" "$(utc_now)"
  kube_for() { printf '%s\n' "$*" >>"$copyexec_calls"; }
  : >"$copyexec_calls"
  runner_exec -i -t 900 tar -C /work -xf - </dev/null ||
    fail "runner_exec -i -t 900 returned non-zero although the lock names this run"
  runner_exec -t 900 -i tar -C /work -xf - </dev/null ||
    fail "runner_exec -t 900 -i returned non-zero although the lock names this run"
  runner_exec rm -rf /work/steps/x ||
    fail "runner_exec with no option returned non-zero although the lock names this run"
  postgres_exec -t 3600 -i sh -c 'cat >"$1"' sh /tmp/dump </dev/null ||
    fail "postgres_exec -t 3600 -i returned non-zero although the lock names this run"
  mapfile -t copyexec_got <"$copyexec_calls"
  copyexec_want=(
    '900 exec -i runner -c runner -- tar -C /work -xf -'
    '900 exec -i runner -c runner -- tar -C /work -xf -'
    '300 exec runner -c runner -- rm -rf /work/steps/x'
    '3600 exec -i postgres-0 -c postgres -- sh -c cat >"$1" sh /tmp/dump'
  )
  for i in "${!copyexec_want[@]}"; do
    [ "${copyexec_got[i]:-}" = "${copyexec_want[i]}" ] ||
      fail "copy_exec call $((i + 1)) reached kube_for as '${copyexec_got[i]:-}', not '${copyexec_want[i]}'"
  done
)
rm -f -- "$fake/lock.json"
pass "copy_exec takes -t and -i in either order, stops its parse at the first argument that is neither, and gives kube_for the bound, the pod and its container"

# (dd) One read of the lock per poll, and a TERM the disk watcher cannot lose. The two pollers
# stop a job through runner_stop, which reads the lock once there and kills on that one answer:
# a second read inside the kill could fail where the first answered, and the watcher would then
# leave with the load still running, or the wait end its step with the job it never stopped. And
# while the watcher acts its TERM only sets a flag, so a TERM that lands inside its read of the
# lock is not lost; pg_disk_watch_stop bounds the wait for it and kills a watcher that is stuck.
reset_fake
export LOADTEST_CLUSTER_ROOT=$tmp/root-oneread
run_cluster up "${up_args[@]}" --dispatch-commit "$commit_ok" --pg-volume 150Gi
((RC == 0)) || fail "up exited $RC: $(cat "$tmp/out")"
oneread_run=$(jq -r .data.run "$fake/lock.json")
oneread_dir=$LOADTEST_CLUSTER_ROOT/$oneread_run/steps/pgonce
oneread_out=$tmp/one-read.out
oneread_stop=$tmp/one-read-stop.out
# lock_reads: how many reads of the lock the fake kubectl has answered for or failed so far.
lock_reads() { grep -c 'get configmap dispatch-loadtest-lock' "$fake/kubectl.log" || true; }
# rc_reads JOB: how many times the job's exit status file has been read.
rc_reads() { grep -c -- "exec runner -c runner -- cat /work/logs/$1.rc" "$fake/kubectl.log" || true; }
# stop_watchdog PID, stop_watchdog_end: the hang guard of one call of cluster.sh's own bounded
# waits, which (dd) and (ee) judge by the wait's own clock (timer_now) once the call returns. Where
# the CI step exports the suite's deadline (proof_guard_from_env), the guard kills PID at that
# deadline and leaves $fake/stop-late behind, so a call that never returns fails its case by name
# before GitHub ends the step. With no deadline exported there is no guard, as for every wait of
# the suite, so no span of wall clock, and no stall of the whole machine, decides a case. The nap
# is a real one (never one of FAKE_FAST_SLEEP's), a child the guard waits on and kills when
# stop_watchdog_end TERMs the guard: a TERM to the subshell alone left its `sleep` running past the
# suite's own exit.
stop_watchdog() {
  rm -f -- "$fake/stop-late"
  stop_guard=""
  [ -n "$proof_deadline_ms" ] || return 0
  (
    left=$(((LEGION_PROOF_DEADLINE_MS - $(proof_now_ms) + 999) / 1000))
    ((left > 0)) || left=0
    "$real_sleep" "$left" &
    nap=$!
    trap 'kill "$nap" 2>/dev/null; exit 0' TERM
    wait "$nap"
    kill -KILL "$1" 2>/dev/null || true
    : >"$fake/stop-late"
  ) &
  stop_guard=$!
}
stop_watchdog_end() {
  [ -n "$stop_guard" ] || return 0
  kill "$stop_guard" 2>/dev/null || true
  wait "$stop_guard" 2>/dev/null || true
}
(
  # shellcheck source=packages/envoy/loadtest/cluster/cluster.sh
  source "$cluster"
  keep_timer_readings "$tmp/timer-oneread"
  NS=$ns
  set_run "$oneread_run"
  mkdir -p "$oneread_dir" "$RUN_DIR/logs"
  self=$BASHPID
  self_start=$(proc_start "$self")
  export FAKE_PG_DF_SEQ=$fake/df-seq FAKE_RC_UNTIL_STOP=1
  # The guard's 2 s between tries, the wait's 15 s poll and the watcher's 30 s poll are fast
  # sleeps, and the waits read their clock on FAKE_DIR/clock, which only those sleeps move
  # (keep_timer_readings), so no assertion below waits on a clock.
  printf '%s\n' "$clock_start" >"$fake/clock"
  export FAKE_FAST_SLEEP="2 15 30"
  # The volume is under the threshold at every reading, so the watcher acts at its first poll.
  df_seq "$pg_size $pg_used_high $pg_free_high"
  # The watcher's own read of the lock answers; every read after it fails. A watcher that read
  # the lock again inside the stop would be refused there and leave the step's load running.
  export FAKE_LOCK_GET_FAIL=1 FAKE_LOCK_GET_OK_TIMES=1
  rm -f -- "$fake/lock-get-fails" "$fake/lock-get-oks" "$fake/runner-stops" "$fake/runner-kills"
  reads=$(lock_reads)
  pg_disk_watch pgonce "$oneread_dir" step-pgonce "$oneread_dir/.pg-disk.jsonl" "$self" "$self_start" 2>"$oneread_out" ||
    fail "the disk watcher returned non-zero after the poll its read of the lock answered: $(cat "$oneread_out")"
  jq -e '[.reasons[] | select(.kind == "pg_disk")] | length == 1' "$oneread_dir/step-failed.json" >/dev/null 2>&1 ||
    fail "the disk watcher did not record the step failed once at the poll its read of the lock answered: $(cat "$oneread_dir/step-failed.json" 2>/dev/null)"
  grep -qx 'step-pgonce' "$fake/runner-stops" ||
    fail "the disk watcher stopped no runner job although its own read of the lock answered: a second read inside the stop failed and the step's load runs on: $(cat "$oneread_out")"
  [ "$(($(lock_reads) - reads))" = 1 ] ||
    fail "the disk watcher read the lock $(($(lock_reads) - reads)) times at the poll it acted on, not the one read a poll gets"
  # Two whole polls where no read of the lock answers, then one that does: the watcher is still
  # the one that records the failure and stops the job, and it records it once.
  unset FAKE_LOCK_GET_OK_TIMES
  export FAKE_LOCK_GET_FAIL_TIMES=6
  rm -f -- "$fake/lock-get-fails" "$fake/lock-get-oks" "$fake/runner-stops" "$oneread_dir/step-failed.json"
  df_seq "$pg_size $pg_used_high $pg_free_high"
  : >"$fake/sleep.log"
  reads=$(lock_reads)
  pg_disk_watch pgonce "$oneread_dir" step-pgonce "$oneread_dir/.pg-disk.jsonl" "$self" "$self_start" 2>"$oneread_out" ||
    fail "the disk watcher returned non-zero after the two polls whose reads of the lock all failed: $(cat "$oneread_out")"
  [ "$(($(lock_reads) - reads))" = 7 ] ||
    fail "the watcher read the lock $(($(lock_reads) - reads)) times over its three polls, not the 3 + 3 tries of two polls that answered nothing and the one read of the poll that did"
  [ "$(grep -cx 30 "$fake/sleep.log")" -ge 3 ] ||
    fail "the watcher took $(grep -cx 30 "$fake/sleep.log") poll(s): it stopped watching at a poll whose reads all failed instead of reading again at the next one"
  jq -e '[.reasons[] | select(.kind == "pg_disk")] | length == 1' "$oneread_dir/step-failed.json" >/dev/null 2>&1 ||
    fail "the watcher recorded the step failed $(jq -r '[.reasons[] | select(.kind == "pg_disk")] | length' "$oneread_dir/step-failed.json" 2>/dev/null) time(s), not the once it fires: $(cat "$oneread_dir/step-failed.json" 2>/dev/null)"
  grep -qx 'step-pgonce' "$fake/runner-stops" ||
    fail "the watcher stopped no runner job at the poll whose read of the lock answered after two polls of failures: $(cat "$oneread_out")"
  # The wait at its deadline: its own read answers, every read after it fails, and the job is
  # stopped by that one answer. The wait then polls the job's .rc on (FAKE_RC_UNTIL_STOP gives
  # it one only once the job is stopped) and prints timeout, so no step goes on to its
  # after-work with the load it timed out on still running.
  unset FAKE_LOCK_GET_FAIL_TIMES
  export FAKE_LOCK_GET_OK_TIMES=1
  rm -f -- "$fake/lock-get-fails" "$fake/lock-get-oks" "$fake/runner-stops" "$fake/rc-polls"
  reads=$(lock_reads) rcs=$(rc_reads step-pgonce)
  wait_rc=0
  wait_out=$(runner_wait step-pgonce 0 "$RUN_DIR/logs" "$self" "$self_start" 2>"$oneread_out") || wait_rc=$?
  ((wait_rc == 0)) ||
    fail "the wait ended with status $wait_rc at a deadline its own read of the lock answered: a second read inside the stop refused it and the step ends with its job running: $(cat "$oneread_out")"
  [ "$wait_out" = timeout ] ||
    fail "that wait printed '$wait_out', not the timeout its caller reads past the deadline: $(cat "$oneread_out")"
  [ "$(($(lock_reads) - reads))" = 1 ] ||
    fail "that wait read the lock $(($(lock_reads) - reads)) times at the poll it stopped the job on, not the one read a poll gets"
  grep -qx 'step-pgonce' "$fake/runner-stops" ||
    fail "that wait stopped no job at the deadline its read of the lock answered: $(cat "$fake/runner-stops" 2>/dev/null)"
  [ "$(($(rc_reads step-pgonce) - rcs))" -ge 2 ] ||
    fail "that wait read the job's exit status $(($(rc_reads step-pgonce) - rcs)) time(s): it ended at the TERM instead of waiting for the exit status the stopped job records"
  # A job that ignores the TERM: nothing records an exit status until the SIGKILL the wait sends
  # once its grace has run out, and the wait keeps polling for it.
  unset FAKE_LOCK_GET_FAIL FAKE_LOCK_GET_OK_TIMES FAKE_RC_UNTIL_STOP
  export FAKE_RC_UNTIL_KILL=1
  RUNNER_STOP_GRACE_SECONDS=1
  rm -f -- "$fake/runner-stops" "$fake/runner-kills" "$fake/rc-kill-polls"
  wait_rc=0
  wait_out=$(runner_wait step-pgterm 0 "$RUN_DIR/logs" "$self" "$self_start" 2>"$oneread_out") || wait_rc=$?
  ((wait_rc == 0)) ||
    fail "the wait on a job that ignored its TERM ended with status $wait_rc: $(cat "$oneread_out")"
  [ "$wait_out" = timeout ] ||
    fail "that wait printed '$wait_out', not timeout, after the SIGKILL its grace ran out on: $(cat "$oneread_out")"
  kills=$(grep -cx step-pgterm "$fake/runner-kills" 2>/dev/null || echo 0)
  [ "$kills" = 1 ] ||
    fail "that wait sent the job $kills SIGKILL(s), not the one its grace allows: $(cat "$oneread_out")"
  grep -qF "no exit status within $RUNNER_STOP_GRACE_SECONDS s of the SIGTERM" "$oneread_out" ||
    fail "that wait did not say that it sent the SIGKILL its grace ran out on: $(cat "$oneread_out")"
  unset FAKE_RC_UNTIL_KILL
  # The TERM that lands while the watcher is inside its read of the lock. Every read fails, and the
  # first holds (FAKE_LOCK_GET_HOLD) until this case has sent the watcher its TERM, so the TERM
  # lands inside that act however slow the box is; the case then lets the read answer. The
  # watcher takes the TERM as a flag and leaves at the end of the act, its three tries, recording
  # nothing: a TERM ignored there would leave pg_disk_watch_stop waiting on a watcher that polls on.
  # pg_disk_watch_stop then sends its own TERM, which finds the watcher leaving or gone, and waits
  # for it to go. Its first 20 naps are real 0.05 s sleeps that leave FAKE_DIR/clock unchanged.
  # Only its fast 1 s naps after that advance the fake clock. If the watcher stays and nothing
  # else advances the clock, poll 321 reaches the 300 s bound, or reading 322 including the TERM.
  # The first poll precedes any nap, and the bound takes 20 fine naps and 300 fast ones.
  export FAKE_RC_UNTIL_STOP=1 FAKE_LOCK_GET_FAIL=1 FAKE_LOCK_GET_HOLD=1 FAKE_FAST_SLEEP="1 2 30"
  rm -f -- "$fake/lock-get-fails" "$fake/lock-get-oks" "$fake/lock-get-started" "$fake/lock-get-go" "$oneread_dir/step-failed.json"
  df_seq "$pg_size $pg_used_high $pg_free_high"
  pg_disk_watch pgterm "$oneread_dir" step-pgterm "$oneread_dir/.pg-disk.jsonl" "$self" "$self_start" 2>"$oneread_out" &
  PG_DISK_WATCHER=$! PG_DISK_WATCH_STEP=pgterm
  watcher=$PG_DISK_WATCHER
  until [ -f "$fake/lock-get-started" ] || ! kill -0 "$watcher" 2>/dev/null; do sleep 0.05; done
  [ -f "$fake/lock-get-started" ] ||
    fail "the watcher ended before its first read of the lock, so no TERM of this case lands inside one: $(cat "$oneread_out")"
  kill -TERM "$watcher"
  : >"$fake/lock-get-go"
  PG_DISK_STOP_SECONDS=300
  stop_watchdog "$watcher"
  pg_disk_watch_stop 2>"$oneread_stop"
  stop_watchdog_end
  [ ! -f "$fake/stop-late" ] ||
    fail "pg_disk_watch_stop had not returned at the CI step's deadline: the TERM that landed inside the watcher's read of the lock was lost, and every path out of a step waits on that watcher"
  ! kill -0 "$watcher" 2>/dev/null ||
    fail "the disk watcher still runs after pg_disk_watch_stop returned: the TERM that landed inside its read of the lock was lost"
  ! grep -qF 'so it was killed' "$oneread_stop" ||
    fail "pg_disk_watch_stop had to kill a watcher that was sent a TERM it could take: $(cat "$oneread_stop")"
  [ ! -f "$oneread_dir/step-failed.json" ] ||
    fail "the watcher recorded a failure although no read of the lock answered: $(cat "$oneread_dir/step-failed.json")"
  # The same TERM with the bound small: a watcher that will not leave is killed at the bound and
  # the step says so, instead of hanging every path out of the step on it. Its first read of the
  # lock holds until the stop is over, so the watcher never leaves. The first 20 naps are real
  # 0.05 s sleeps that leave FAKE_DIR/clock unchanged, so the bound costs about one real second.
  # Only the fast 1 s naps after those advance the fake clock.
  rm -f -- "$fake/lock-get-fails" "$fake/lock-get-oks" "$fake/lock-get-started" "$fake/lock-get-go" "$oneread_dir/step-failed.json"
  df_seq "$pg_size $pg_used_high $pg_free_high"
  # Keep both sets of existing files so only files left by this sub-case count.
  declare -A lock_reads_before=()
  for lock_read_file in "$outer_tmpdir"/lock-read.* "$part_tmpdir"/lock-read.*; do
    [ ! -f "$lock_read_file" ] || lock_reads_before["$lock_read_file"]=1
  done
  pg_disk_watch pgbound "$oneread_dir" step-pgbound "$oneread_dir/.pg-disk.jsonl" "$self" "$self_start" 2>"$oneread_out" &
  PG_DISK_WATCHER=$! PG_DISK_WATCH_STEP=pgbound
  watcher=$PG_DISK_WATCHER
  until [ -f "$fake/lock-get-started" ] || ! kill -0 "$watcher" 2>/dev/null; do sleep 0.05; done
  [ -f "$fake/lock-get-started" ] ||
    fail "the watcher ended before its first read of the lock, so no TERM of this case lands inside one: $(cat "$oneread_out")"
  PG_DISK_STOP_SECONDS=2
  export FAKE_FAST_SLEEP="1 2 30"
  stop_watchdog "$watcher"
  pg_disk_watch_stop 2>"$oneread_stop"
  stop_watchdog_end
  : >"$fake/lock-get-go"
  [ ! -f "$fake/stop-late" ] ||
    fail "pg_disk_watch_stop had not returned at the CI step's deadline, so it has no bound on the watcher it TERMed: $(cat "$oneread_stop")"
  # By the stop's own clock (timer_now): it armed its deadline the bound after its TERM, and
  # killed the watcher at its first reading at or past that deadline, neither before nor later.
  armed=$(armed_after "stop pgbound term" "stop pgbound poll" "$PG_DISK_STOP_SECONDS") ||
    fail "pg_disk_watch_stop did not arm its deadline $PG_DISK_STOP_SECONDS s after its TERM by its own clock: $armed"
  lags=$(ends_at_bound "stop pgbound poll" 0) ||
    fail "pg_disk_watch_stop did not kill the watcher at its first reading at or past its deadline (seconds past it at each reading of its own clock: $lags): a step hangs on a watcher that will not leave"
  grep -qF "step pgbound: the disk watcher did not end within $PG_DISK_STOP_SECONDS s of its SIGTERM, so it was killed" "$oneread_stop" ||
    fail "pg_disk_watch_stop did not name the step whose watcher it killed at its bound: $(cat "$oneread_stop")"
  ! kill -0 "$watcher" 2>/dev/null ||
    fail "the disk watcher still runs after pg_disk_watch_stop reached its bound: $(cat "$oneread_out")"
  new_outer_lock_reads=()
  for lock_read_file in "$outer_tmpdir"/lock-read.*; do
    if [ -f "$lock_read_file" ] && [[ ! ${lock_reads_before["$lock_read_file"]+seen} ]]; then
      new_outer_lock_reads+=("$lock_read_file")
    fi
  done
  ((${#new_outer_lock_reads[@]} == 0)) ||
    fail "pgbound left lock-read files in the outer TMPDIR: ${new_outer_lock_reads[*]}"
  new_part_lock_reads=()
  for lock_read_file in "$part_tmpdir"/lock-read.*; do
    if [ -f "$lock_read_file" ] && [[ ! ${lock_reads_before["$lock_read_file"]+seen} ]]; then
      new_part_lock_reads+=("$lock_read_file")
    fi
  done
  ((${#new_part_lock_reads[@]} == 1)) ||
    fail "pgbound should leave one new lock-read file in $part_tmpdir after it is killed inside copy_is_ours; found ${#new_part_lock_reads[@]}: ${new_part_lock_reads[*]:-none}"
  [ ! -f "$oneread_dir/step-failed.json" ] ||
    fail "the watcher recorded a failure although no read of the lock answered: $(cat "$oneread_dir/step-failed.json")"
)
rm -f -- "$fake/clock"
run_cluster down --namespace "$ns"
((RC == 0)) || fail "down exited $RC: $(cat "$tmp/out")"
rm -f -- "$fake/lock-get-fails" "$fake/lock-get-oks" "$fake/lock-get-started" "$fake/lock-get-go"
pass "each poll of the disk watcher and of the runner-job wait reads the lock once and kills by that one answer, a wait keeps polling until the job it stopped records an exit status and SIGKILLs one that ignored the TERM, and a TERM that lands while the watcher acts is taken, with pg_disk_watch_stop killing a watcher that outlasts its bound and saying so"

# These cases hold the watcher alive until the stop records the nap during which it should leave.
# The watcher leaves during the first nap in the early case and the third 1 s nap in the long case.
# The gate keeps that nap from ending until a second helper sees that Bash has reaped the watcher.
# The stop's next liveness check therefore sees the watcher gone, even on a loaded runner.
start_stop_poll_watcher() {
  local stop_pid=$1 nap_limit=$2
  mkdir -- "$watch_fixture"
  (
    trap ': >"$watch_fixture/got-term"' TERM
    printf '%s\n' "$BASHPID" >"$watch_fixture/ready"
    # The long-wait case's gate holds the third 1 s nap.
    while [ -d "$FAKE_DIR" ] && [ ! -e "$watch_fixture/cancel" ]; do
      if [ -f "$watch_fixture/got-term" ] &&
        awk -v pid="$stop_pid" -v naps="$nap_limit" '
          $1 == pid && NF >= 2 && $2 != "check" { ++total; if ($2 == "1") ++ones }
          END { exit !(total >= naps || ones >= 3) }
        ' "$FAKE_DIR/naps.log" 2>/dev/null; then
        : >"$watch_fixture/left"
        exit 0
      fi
      "$real_sleep" 0.01
    done
  ) &
  watcher=$!
  (
    while [ -d "$FAKE_DIR" ] && [ ! -e "$watch_fixture/cancel" ]; do
      if [ ! -e "/proc/$watcher" ]; then
        : >"$FAKE_SLEEP_GATE"
        exit 0
      fi
      "$real_sleep" 0.01
    done
  ) &
  gate_opener=$!
  stop_guard=""
  # A failed assertion can leave the watcher waiting for a nap the stop never took.
  trap 'stop_watchdog_end; : >"$watch_fixture/cancel"; wait "$watcher" "$gate_opener" 2>/dev/null || true' EXIT
  until [ -s "$watch_fixture/ready" ] || [ ! -e "/proc/$watcher" ]; do "$real_sleep" 0.01; done
  [ -s "$watch_fixture/ready" ] || fail "the stand-in disk watcher exited before it was ready to take TERM"
}

# The trace keeps the stop's clock real and puts each reading before the nap it precedes.
# shellcheck disable=SC2317 # timer_now runs where cluster.sh's waits call it, by name
keep_stop_poll_trace() {
  term_second=""
  : >"$FAKE_DIR/naps.log"
  timer_now() {
    NOW=$EPOCHSECONDS
    term_second=${term_second:-$NOW}
    printf '%s check %s\n' "$BASHPID" "$*" >>"$FAKE_DIR/naps.log"
  }
}

stop_poll_trace() {
  awk -v pid="$1" '$1 == pid' "$FAKE_DIR/naps.log"
}

expected_stop_poll_trace() {
  local fine_naps=$1 coarse_naps=$2 i deadline=$((${term_second:-0} + PG_DISK_STOP_SECONDS))
  printf '%s check stop %s term\n' "$stop_pid" "$stop_name"
  for ((i = 0; i < fine_naps + coarse_naps; ++i)); do
    printf '%s check stop %s poll deadline=%s\n' "$stop_pid" "$stop_name" "$deadline"
    if ((i < fine_naps)); then
      printf '%s 0.05\n' "$stop_pid"
    else
      printf '%s 1\n' "$stop_pid"
    fi
  done
}

assert_stop_poll_watcher_left() {
  [ ! -f "$fake/stop-late" ] ||
    fail "pg_disk_watch_stop had not returned at the CI step's deadline"
  [ -f "$watch_fixture/got-term" ] && [ -f "$watch_fixture/left" ] ||
    fail "the stand-in disk watcher did not take TERM and leave on its own"
  [ -z "$watcher_present" ] ||
    fail "the stand-in disk watcher's /proc/$watcher still existed when pg_disk_watch_stop returned"
  ! grep -qF 'so it was killed' "$tmp/out" ||
    fail "pg_disk_watch_stop said it killed a stand-in disk watcher that should have left on its own"
}

(
  # shellcheck source=packages/envoy/loadtest/cluster/cluster.sh
  source "$cluster"
  keep_stop_poll_trace
  stop_pid=$BASHPID
  PG_DISK_WATCHER=""
  pg_disk_watch_stop >"$tmp/out" 2>&1
  trace=$(stop_poll_trace "$stop_pid")
  [ -z "$trace" ] || fail "pg_disk_watch_stop checked its timer or napped with no watcher:
$trace"

  watch_fixture=$fake/stop-early
  export FAKE_SLEEP_GATE=$watch_fixture/gate FAKE_SLEEP_GATE_SECONDS=0.05
  start_stop_poll_watcher "$stop_pid" 1
  stop_name=pgearly
  PG_DISK_WATCHER=$watcher PG_DISK_WATCH_STEP=$stop_name
  stop_watchdog "$watcher"
  started=$EPOCHREALTIME
  pg_disk_watch_stop >"$tmp/out" 2>&1
  ended=$EPOCHREALTIME
  watcher_present=""
  [ ! -e "/proc/$watcher" ] || watcher_present=1
  stop_watchdog_end
  stop_guard=""

  elapsed=$(awk -v start="$started" -v end="$ended" 'BEGIN { printf "%.6f", end - start }')
  printf 'pg_disk_watch_stop returned in %s s\n' "$elapsed"
  trace=$(stop_poll_trace "$stop_pid")
  { [ "$trace" = "$(expected_stop_poll_trace 1 0)" ] && awk -v s="$elapsed" 'BEGIN { exit !(s < 1) }'; } ||
    fail "pg_disk_watch_stop did not return within 1 s with exactly one check and one 0.05 s nap after TERM. It returned in $elapsed s. Trace:
$trace"
  assert_stop_poll_watcher_left
)
pass "pg_disk_watch_stop returns at its first check after the watcher it signalled leaves, taking one nap of 0.05 s, and at once when no watcher runs"

(
  # shellcheck source=packages/envoy/loadtest/cluster/cluster.sh
  source "$cluster"
  keep_stop_poll_trace
  stop_pid=$BASHPID
  watch_fixture=$fake/stop-long
  export FAKE_FAST_SLEEP=1 FAKE_SLEEP_GATE=$watch_fixture/gate FAKE_SLEEP_GATE_SECONDS=1 FAKE_SLEEP_GATE_FROM=3
  # The watcher also leaves after 41 naps so a stop that never takes a 1 s nap fails by its trace.
  start_stop_poll_watcher "$stop_pid" 41
  stop_name=pglong
  PG_DISK_WATCHER=$watcher PG_DISK_WATCH_STEP=$stop_name
  stop_watchdog "$watcher"
  pg_disk_watch_stop >"$tmp/out" 2>&1
  watcher_present=""
  [ ! -e "/proc/$watcher" ] || watcher_present=1
  stop_watchdog_end
  stop_guard=""

  trace=$(stop_poll_trace "$stop_pid")
  [ "$trace" = "$(expected_stop_poll_trace 20 3)" ] ||
    fail "pg_disk_watch_stop did not take 20 naps of 0.05 s and three of 1 s, with one check before each nap and none after. Trace:
$trace"
  assert_stop_poll_watcher_left
)
pass "pg_disk_watch_stop checks every 0.05 s for its first 20 checks and every second after, and waits for a watcher that takes longer than a second to leave, killing nothing"

# (ee) A runner pod no exec reaches bounds the wait, so the step ends and stops holding the lock.
# Past its deadline the wait stops the job and then polls that job's .rc for the exit status the
# stop makes it record. A runner pod that has gone answers every exec with "cannot exec into a
# container in a completed pod", so neither the stop nor the .rc read ever answers again: with
# nothing to bound it the wait polls for an exit status nothing is left to record, the step's
# command never returns, and its heartbeat renews the lock for ever while no load runs.
# RUNNER_STOP_GRACE_SECONDS bounds each step of the stop instead -- the TERM after the deadline,
# the SIGKILL after the TERM, the exit status after the SIGKILL -- and the wait ends non-zero
# naming the pod it could not reach, which ends the step command and lets the lock age.
reset_fake
export LOADTEST_CLUSTER_ROOT=$tmp/root-unreach
# Gated as in (o), and never opened: up's daemons stay in their first period until the heartbeat
# is killed below and down stops the sampler, however long the checks in between take.
FAKE_SLEEP_GATE=$fake/root-unreach.gate run_cluster up "${up_args[@]}" --dispatch-commit "$commit_ok" --pg-volume 150Gi
((RC == 0)) || fail "up exited $RC: $(cat "$tmp/out")"
unreach_run=$(jq -r .data.run "$fake/lock.json")
unreach_dir=$LOADTEST_CLUSTER_ROOT/$unreach_run/steps/pgterm
unreach_read_dir=$LOADTEST_CLUSTER_ROOT/$unreach_run/steps/pgread
unreach_fail=$fake/runner-exec-fail
unreach_out=$tmp/unreachable.out
unreach_print=$tmp/unreachable.print
unreach_rc=$tmp/unreachable.rc
unreach_stop=$tmp/unreachable-stop.out
unreach_step=$tmp/unreachable-step.out
# stop_tries: how many kills of a runner job the fake kubectl has been asked for, delivered or
# not; kill_tries: how many of those named SIGKILL.
stop_tries() { grep -c -- 'exec runner -c runner -- sh -c pid=' "$fake/kubectl.log" || true; }
kill_tries() { grep -c -- 'kill -KILL' "$fake/kubectl.log" || true; }
(
  # shellcheck source=packages/envoy/loadtest/cluster/cluster.sh
  source "$cluster"
  keep_timer_readings "$tmp/timer-unreach"
  NS=$ns
  set_run "$unreach_run"
  mkdir -p "$RUN_DIR/logs" "$unreach_dir"
  self=$BASHPID
  self_start=$(proc_start "$self")
  # The guard's 2 s between tries and the wait's 15 s poll are fast sleeps, and the wait reads
  # its clock on FAKE_DIR/clock, which only those sleeps move (keep_timer_readings): each stage
  # of its stop takes one poll, no assertion counts a spin, and none waits a real second. Three
  # seconds of grace, so the bound is one poll wide.
  printf '%s\n' "$clock_start" >"$fake/clock"
  export FAKE_FAST_SLEEP="2 15"
  RUNNER_STOP_GRACE_SECONDS=3
  export FAKE_RUNNER_EXEC_FAIL=$unreach_fail
  # The deadline has passed and the runner pod is gone: no TERM leaves this pod, and the job's
  # .rc cannot be read either.
  rm -f -- "$fake/runner-stops" "$fake/runner-kills"
  : >"$unreach_fail"
  (
    rc=0
    runner_wait step-unreach 0 "$RUN_DIR/logs" "$self" "$self_start" >"$unreach_print" 2>"$unreach_out" || rc=$?
    printf '%s\n' "$rc" >"$unreach_rc"
  ) &
  waiter=$!
  stop_watchdog "$waiter"
  wait "$waiter" 2>/dev/null || true
  stop_watchdog_end
  [ ! -f "$fake/stop-late" ] ||
    fail "the wait past its deadline had not ended at the CI step's deadline while every exec of the runner pod failed: it polls for an exit status nothing can record, and its step never returns"
  [ "$(cat "$unreach_rc")" != 0 ] ||
    fail "that wait ended with status 0 although no TERM reached the job and no exit status was read: $(cat "$unreach_out")"
  [ ! -s "$unreach_print" ] ||
    fail "that wait printed '$(cat "$unreach_print")', which its caller reads as the job's exit status"
  # By the wait's own clock (timer_now): its TERM fell due at its deadline, the start (0 s), and
  # it gave up at its first reading a grace or more past that, when no TERM had left this pod.
  armed=$(armed_after "wait step-unreach start" "wait step-unreach poll" 0) ||
    fail "that wait did not take its deadline, 0 s, as when its TERM fell due, by its own clock: $armed"
  lags=$(ends_at_bound "wait step-unreach unsent" "$RUNNER_STOP_GRACE_SECONDS") ||
    fail "that wait did not give up on its TERM at its first reading $RUNNER_STOP_GRACE_SECONDS s or more past when the TERM fell due (seconds past it at each try, by its own clock: $lags): $(cat "$unreach_out")"
  grep -qF 'runner pod' "$unreach_out" ||
    fail "that wait's note does not name the runner pod it could not reach: $(cat "$unreach_out")"
  [ ! -s "$fake/runner-stops" ] ||
    fail "that wait recorded a TERM as delivered although every exec of the runner pod failed: $(cat "$fake/runner-stops")"
  # The TERM lands and the pod goes away with it (FAKE_RUNNER_EXEC_FAIL_AT_STOP): the SIGKILL
  # its grace then calls for reaches nothing, and a second grace past the TERM ends the wait.
  rm -f -- "$unreach_fail" "$fake/runner-stops" "$fake/runner-kills" "$fake/rc-polls"
  export FAKE_RC_UNTIL_STOP=1 FAKE_RUNNER_EXEC_FAIL_AT_STOP=1
  kills=$(kill_tries)
  (
    rc=0
    runner_wait step-termed 0 "$RUN_DIR/logs" "$self" "$self_start" >"$unreach_print" 2>"$unreach_out" || rc=$?
    printf '%s\n' "$rc" >"$unreach_rc"
  ) &
  waiter=$!
  stop_watchdog "$waiter"
  wait "$waiter" 2>/dev/null || true
  stop_watchdog_end
  [ ! -f "$fake/stop-late" ] ||
    fail "the wait whose TERM was the last exec the runner pod answered had not ended at the CI step's deadline: it polls for an exit status the SIGKILL it cannot send would have made"
  grep -qx 'step-termed' "$fake/runner-stops" ||
    fail "that wait sent no TERM at its deadline, so this case never reached the pod going away: $(cat "$unreach_out")"
  [ "$(cat "$unreach_rc")" != 0 ] ||
    fail "that wait ended with status 0 although no SIGKILL reached the job and no exit status was read: $(cat "$unreach_out")"
  [ ! -s "$unreach_print" ] ||
    fail "that wait printed '$(cat "$unreach_print")', which its caller reads as the job's exit status"
  # By the wait's own clock: the SIGKILL fell due a grace after the TERM left, and the wait gave
  # up at its first reading a grace or more past that, when no SIGKILL had left this pod.
  armed=$(armed_after "wait step-termed sent" "wait step-termed poll" "$RUNNER_STOP_GRACE_SECONDS") ||
    fail "that wait did not take the SIGKILL as due $RUNNER_STOP_GRACE_SECONDS s after its TERM left, by its own clock: $armed"
  lags=$(ends_at_bound "wait step-termed unsent" "$RUNNER_STOP_GRACE_SECONDS") ||
    fail "that wait did not give up on its SIGKILL at its first reading $RUNNER_STOP_GRACE_SECONDS s or more past when the SIGKILL fell due (seconds past it at each try, by its own clock: $lags): $(cat "$unreach_out")"
  [ "$(($(kill_tries) - kills))" = 1 ] ||
    fail "that wait asked for $(($(kill_tries) - kills)) SIGKILL(s), not the one attempt its second grace leaves room for: $(cat "$unreach_out")"
  grep -qF 'runner pod' "$unreach_out" ||
    fail "that wait's note does not name the runner pod it could not reach: $(cat "$unreach_out")"
  unset FAKE_RC_UNTIL_STOP FAKE_RUNNER_EXEC_FAIL_AT_STOP
  # The SIGKILL lands and the pod goes away with it (FAKE_RUNNER_EXEC_FAIL_AT_KILL): the job
  # records the exit status that SIGKILL makes it record, and no exec of the runner answers
  # after it, so no read of the wait's can ever bring that exit status back. The last of the
  # three bounds ends the wait one grace past the SIGKILL; with none the wait polls for ever
  # for a .rc nothing can hand it. Here the grace is three of the wait's 15 s polls wide, so
  # what the wait waits out is that grace and not a poll: a wait that kept no bound of its own
  # would end at its first poll after the SIGKILL, 30 s short of the grace by its own clock.
  RUNNER_STOP_GRACE_SECONDS=45
  export FAKE_RC_UNTIL_KILL=1 FAKE_RUNNER_EXEC_FAIL_AT_KILL=1
  rm -f -- "$unreach_fail" "$fake/runner-stops" "$fake/runner-kills" "$fake/rc-kill-polls"
  kills=$(kill_tries)
  (
    rc=0
    runner_wait step-killed 0 "$RUN_DIR/logs" "$self" "$self_start" >"$unreach_print" 2>"$unreach_out" || rc=$?
    printf '%s\n' "$rc" >"$unreach_rc"
  ) &
  waiter=$!
  stop_watchdog "$waiter"
  wait "$waiter" 2>/dev/null || true
  stop_watchdog_end
  [ ! -f "$fake/stop-late" ] ||
    fail "the wait whose SIGKILL was the last exec the runner pod answered had not ended at the CI step's deadline: it polls on for an exit status no read of that pod can bring back"
  grep -qx 'step-killed' "$fake/runner-kills" ||
    fail "that wait sent no SIGKILL, so this case never reached the pod going away with it: $(cat "$unreach_out")"
  # By the wait's own clock: the end fell due a grace after the SIGKILL left, and the wait ended at
  # its first reading at or past that, and at none before it.
  armed=$(armed_after "wait step-killed sent" "wait step-killed poll" "$RUNNER_STOP_GRACE_SECONDS") ||
    fail "that wait did not give the killed job $RUNNER_STOP_GRACE_SECONDS s after its SIGKILL to record an exit status, by its own clock: $armed"
  [ "$(cat "$unreach_rc")" != 0 ] ||
    fail "that wait ended with status 0 although it read no exit status after the SIGKILL it sent: $(cat "$unreach_out")"
  [ ! -s "$unreach_print" ] ||
    fail "that wait printed '$(cat "$unreach_print")', which its caller reads as the job's exit status"
  lags=$(ends_at_bound "wait step-killed poll signal=none" 0) ||
    fail "that wait did not end at its first reading at or past a grace after its SIGKILL (seconds past it at each poll, by its own clock: $lags): it ended inside the grace, bounding nothing, or polled on past it: $(cat "$unreach_out")"
  [ "$(($(kill_tries) - kills))" = 1 ] ||
    fail "that wait asked for $(($(kill_tries) - kills)) SIGKILL(s), not the one a job that ignored the TERM gets: $(cat "$unreach_out")"
  grep -qF 'no exit status was read from the runner pod' "$unreach_out" ||
    fail "that wait's note does not say that no exit status was read from the runner pod it could not reach: $(cat "$unreach_out")"
  unset FAKE_RC_UNTIL_KILL FAKE_RUNNER_EXEC_FAIL_AT_KILL
  # The disk watcher's stops below are judged on the real clock: a watcher that leaves on its TERM
  # ends them at once.
  rm -f -- "$unreach_fail" "$fake/clock"
  # The disk watcher's TERM, between an act that failed and its next nap: the watcher took the
  # act's answer (the lock is this run's, the kill never left this pod), recorded the step
  # failed and went back to polling, and the TERM there leaves it without a second act --
  # instead of a watcher that polls on until pg_disk_watch_stop kills it at its bound.
  export FAKE_PG_DF_SEQ=$fake/df-seq FAKE_RC_UNTIL_STOP=1
  df_seq "$pg_size $pg_used_high $pg_free_high"
  rm -f -- "$fake/runner-stops" "$unreach_dir/step-failed.json"
  : >"$unreach_fail"
  stops=$(stop_tries)
  # The watcher's first 30 s nap is a fast one and the next holds until a signal ends it
  # (FAKE_SLEEP_HOLD), so the act below is its only one, however long the box takes to send the
  # TERM: a watcher that took the TERM leaves from the nap it ends, and one that lost it naps on
  # until pg_disk_watch_stop kills it at its bound and says so.
  : >"$fake/sleep.log"
  export FAKE_FAST_SLEEP="2 30" FAKE_SLEEP_HOLD=30
  pg_disk_watch pgterm "$unreach_dir" step-pgterm "$unreach_dir/.pg-disk.jsonl" "$self" "$self_start" 2>"$unreach_out" &
  PG_DISK_WATCHER=$! PG_DISK_WATCH_STEP=pgterm
  watcher=$PG_DISK_WATCHER
  until [ -f "$unreach_dir/step-failed.json" ] || ! kill -0 "$watcher" 2>/dev/null; do sleep 0.05; done
  [ -f "$unreach_dir/step-failed.json" ] ||
    fail "the watcher ended before it recorded the step failed, so no TERM of this case lands after an act that failed: $(cat "$unreach_out")"
  PG_DISK_STOP_SECONDS=5
  stop_watchdog "$watcher"
  pg_disk_watch_stop 2>"$unreach_stop"
  stop_watchdog_end
  [ ! -f "$fake/stop-late" ] ||
    fail "pg_disk_watch_stop had not returned at the CI step's deadline after the TERM it sent between the watcher's failed act and its next nap: $(cat "$unreach_stop")"
  ! grep -qF 'so it was killed' "$unreach_stop" ||
    fail "pg_disk_watch_stop had to kill the watcher at its bound: the TERM between its failed act and its next nap was lost: $(cat "$unreach_stop")"
  ! kill -0 "$watcher" 2>/dev/null ||
    fail "the disk watcher still runs after pg_disk_watch_stop returned: $(cat "$unreach_out")"
  jq -e '[.reasons[] | select(.kind == "pg_disk")] | length == 1' "$unreach_dir/step-failed.json" >/dev/null 2>&1 ||
    fail "the watcher recorded $(jq -r '[.reasons[] | select(.kind == "pg_disk")] | length' "$unreach_dir/step-failed.json" 2>/dev/null) pg_disk failure(s), not the one it records however many polls the stop takes: $(cat "$unreach_dir/step-failed.json" 2>/dev/null)"
  [ "$(($(stop_tries) - stops))" = 1 ] ||
    fail "the watcher asked for $(($(stop_tries) - stops)) kills of its job, not the one act it made before the TERM: it acted again after it"
  [ ! -s "$fake/runner-stops" ] ||
    fail "the watcher recorded a TERM as delivered although every exec of the runner pod failed: $(cat "$fake/runner-stops")"
  # The disk watcher's TERM, this time while it is inside its read of the volume: the read is a
  # foreground exec, so the trap runs only once that read is over, and the watcher leaves there
  # without acting at all. The step it watched has ended, so however low the volume reads --
  # under the threshold at every reading here -- it records no failure, stops no runner job and
  # stops no browser typing, and pg_disk_watch_stop returns well inside its bound.
  # FAKE_PG_DF_DELAY holds that one exec open until this case lets it answer; the watcher's
  # 30 s poll is a fast sleep, so the read it waits in is all it waits in.
  unset FAKE_SLEEP_HOLD
  export FAKE_PG_DF_DELAY=60 FAKE_FAST_SLEEP="2 30"
  rm -f -- "$unreach_fail" "$fake/pg-df-started" "$fake/pg-df-go" "$fake/runner-stops" "$fake/runner-kills"
  df_seq "$pg_size $pg_used_high $pg_free_high"
  mkdir -p "$unreach_read_dir"
  # A step with browser typing: a watcher that acted would stop that job too, and both stops
  # would be in runner-stops and in the kubectl log.
  TYPING=1
  stops=$(stop_tries)
  pg_disk_watch pgread "$unreach_read_dir" step-pgread "$unreach_read_dir/.pg-disk.jsonl" "$self" "$self_start" 2>"$unreach_out" &
  PG_DISK_WATCHER=$! PG_DISK_WATCH_STEP=pgread
  watcher=$PG_DISK_WATCHER
  until [ -f "$fake/pg-df-started" ] || ! kill -0 "$watcher" 2>/dev/null; do sleep 0.05; done
  [ -f "$fake/pg-df-started" ] ||
    fail "the watcher ended before its read of the volume began, so no TERM of this case lands inside one: $(cat "$unreach_out")"
  # This case sends the watcher's TERM itself, while the watcher is inside that read, and only
  # then lets the read answer, so the TERM lands inside the read however slow the box is.
  # pg_disk_watch_stop then sends its own TERM, which finds the watcher leaving or gone, and waits
  # for it to go.
  kill -TERM "$watcher"
  : >"$fake/pg-df-go"
  PG_DISK_STOP_SECONDS=30
  stop_watchdog "$watcher"
  pg_disk_watch_stop 2>"$unreach_stop"
  stop_watchdog_end
  [ ! -f "$fake/stop-late" ] ||
    fail "pg_disk_watch_stop had not returned at the CI step's deadline after the TERM it sent while the watcher was inside its read of the volume: $(cat "$unreach_stop")"
  # A watcher that lost that TERM polls on, its naps fast, until pg_disk_watch_stop kills it at
  # its bound and says so (below).
  ! grep -qF 'so it was killed' "$unreach_stop" ||
    fail "pg_disk_watch_stop had to kill the watcher at its bound: the TERM that landed inside its read of the volume was lost: $(cat "$unreach_stop")"
  ! kill -0 "$watcher" 2>/dev/null ||
    fail "the disk watcher still runs after pg_disk_watch_stop returned: $(cat "$unreach_out")"
  [ ! -f "$unreach_read_dir/step-failed.json" ] ||
    fail "the watcher recorded the step failed although its TERM landed inside the volume read it would have acted on: $(cat "$unreach_read_dir/step-failed.json")"
  [ "$(($(stop_tries) - stops))" = 0 ] ||
    fail "the watcher asked for $(($(stop_tries) - stops)) kill(s) of a job although its TERM landed inside its volume read: $(cat "$unreach_out")"
  [ ! -s "$fake/runner-stops" ] ||
    fail "the watcher stopped the step's loadgen run or its browser typing after a TERM that landed inside its volume read: $(cat "$fake/runner-stops")"
  [ ! -f "$unreach_read_dir/browsertype.txt" ] ||
    fail "the watcher stopped the step's browser typing after a TERM that landed inside its volume read"
  unset FAKE_PG_DF_DELAY
)
rm -f -- "$unreach_fail"
# A whole step command whose runner pod goes away once its loadgen run has started: it ends
# non-zero within its bound, and nothing of that run renews the lock after it has.
run_cluster seed --namespace "$ns"
((RC == 0)) || fail "seed exited $RC: $(cat "$tmp/out")"
# The heartbeat up started is held in its first period; the step below starts one whose 60 s is a
# fast sleep, so the periods this case waits out cost it no clock.
unreach_hb=$(<"$LOADTEST_CLUSTER_ROOT/$unreach_run/heartbeat.pid")
kill -TERM -- "-$unreach_hb" 2>/dev/null || true
until ! kill -0 "$unreach_hb" 2>/dev/null; do sleep 0.05; done
# Two bounds a test can reach, as (dd) reaches the grace: the slack the wait gives the loadgen
# run over the bound that run was started with, and the grace each step of its stop gets.
# Everything else -- the parse, the lock, the run's daemons, the step's shell and its EXIT trap
# -- is the step command's own.
# The step's waits keep their clock's readings in timer-step, as keep_timer_readings has (dd)'s and
# (ee)'s kept, and read that clock on FAKE_DIR/clock, which only the wait's fast 15 s polls move
# while the step runs. The slack of 9 s makes the wait's deadline 60 s (30 s of warm-up, the 1 s
# window, 20 s of grace and the slack), the reading of its fifth poll (0, 15, 30, 45, 60 s), so its
# TERM falls due at a reading of its own and the grace after it is judged from there.
cat >"$tmp/step-bounded.sh" <<EOF
source "$cluster"
RUNNER_RUN_SLACK_SECONDS=9
RUNNER_STOP_GRACE_SECONDS=3
timer_now() { NOW=\$(<"\$FAKE_DIR/clock"); printf '%s %s\n' "\$*" "\$NOW" >>"$tmp/timer-step"; }
main "\$@"
EOF
rm -f -- "$tmp/timer-step"
rm -f -- "$fake/runner-starts" "$fake/runner-stops" "$fake/rc-polls"
printf '%s\n' "$clock_start" >"$fake/clock"
# The pod goes away once the load runs in it (FAKE_RUNNER_EXEC_FAIL_AT_START), which is when a
# step has nothing but this wait left. The step's heartbeat is gated as in (o) until its pid is
# read below: with fast periods it could otherwise stop, and take its pidfile with it, as soon as
# the step command has ended. The disk watcher's 30 s nap is a real one, which the step's EXIT
# trap ends. The stop in that trap (pg_disk_watch_stop) takes 20 real 0.05 s naps first, which
# leave FAKE_DIR/clock unchanged. Only its fast 1 s naps after that advance the fake clock.
# If the watcher ignores TERM and nothing else advances the clock, poll 321 reaches the 300 s
# bound, or reading 322 including the TERM. The first poll precedes all 320 naps.
# The test then fails below by name. A frozen clock would leave the stop polling until the CI
# step's deadline.
FAKE_RC_UNTIL_STOP=1 FAKE_RUNNER_EXEC_FAIL=$unreach_fail FAKE_RUNNER_EXEC_FAIL_AT_START=1 FAKE_FAST_SLEEP="1 15 60" \
  FAKE_SLEEP_GATE=$fake/root-unreach-step.gate \
  bash "$tmp/step-bounded.sh" step --namespace "$ns" unreach 1 --duration 1s >"$unreach_step" 2>&1 &
unreach_pid=$!
until grep -q '^step-unreach ' "$fake/runner-starts" 2>/dev/null || ! kill -0 "$unreach_pid" 2>/dev/null; do sleep 0.05; done
grep -q '^step-unreach ' "$fake/runner-starts" 2>/dev/null ||
  fail "the step command ended before it started its loadgen run, so no runner pod of it went away: $(cat "$unreach_step")"
stop_watchdog "$unreach_pid"
unreach_step_rc=0
wait "$unreach_pid" 2>/dev/null || unreach_step_rc=$?
stop_watchdog_end
rm -f -- "$fake/clock"
[ ! -f "$fake/stop-late" ] ||
  fail "the step command had not ended at the CI step's deadline, with a runner pod that answers no exec: it waits for an exit status nothing can record, and its heartbeat renews the lock while no load runs: $(cat "$unreach_step")"
((unreach_step_rc != 0)) ||
  fail "the step command exited 0 although its runner job was never stopped and gave no exit status: $(cat "$unreach_step")"
# By the step's own clock: its wait gave up on its TERM at its first reading a grace or more past
# when the TERM fell due, and the stop of its disk watcher, in its EXIT trap, ended with every
# reading of its clock still short of its deadline: the watcher left on its TERM.
timer_readings=$tmp/timer-step
lags=$(ends_at_bound "wait step-unreach unsent" 3) ||
  fail "the step's wait did not give up on its TERM at its first reading 3 s or more past when it fell due (seconds past it at each try, by its own clock: $lags): $(cat "$unreach_step")"
grep -q '^stop unreach term ' "$timer_readings" ||
  fail "the step's EXIT trap read no clock of pg_disk_watch_stop, so it stopped no disk watcher: $(cat "$unreach_step")"
lags=$(timer_lags "stop unreach poll" | tr '\n' ' ')
! timer_lags "stop unreach poll" | awk '$1 >= 0 { found = 1 } END { exit !found }' ||
  fail "the stop of the step's disk watcher reached its deadline (seconds past it at each reading of its own clock: $lags), so the watcher did not leave on its TERM: $(cat "$unreach_step")"
# The heartbeat ends with the command, as (o) has it for a run whose command is gone: the lock
# it renewed every 60 s is renewed no more, so it ages and up calls it stale.
unreach_hb=$(<"$LOADTEST_CLUSTER_ROOT/$unreach_run/heartbeat.pid")
kill -0 "$unreach_hb" 2>/dev/null ||
  fail "the heartbeat the step started (pid $unreach_hb) is not running, though the gate holds it in its first period: $(cat "$LOADTEST_CLUSTER_ROOT/$unreach_run/logs/heartbeat.log")"
unreach_patches=$(grep -c "patch configmap dispatch-loadtest-lock" "$fake/kubectl.log" || true)
: >"$fake/root-unreach-step.gate"
# As in (o): once no process of the heartbeat's session is left, nothing of the run can patch the
# lock again, so the count below is final.
wait_for "the heartbeat the step started (pid $unreach_hb) and every process of its session to end, the step command having ended" \
  session_gone "$unreach_hb"
unreach_patches_after=$(grep -c "patch configmap dispatch-loadtest-lock" "$fake/kubectl.log" || true)
[ "$unreach_patches_after" = "$unreach_patches" ] ||
  fail "the lock was patched $((unreach_patches_after - unreach_patches)) more times after the step command ended: the copy's lock never ages, so no other worker may take it"
rm -f -- "$unreach_fail"
run_cluster down --namespace "$ns"
((RC == 0)) || fail "down exited $RC: $(cat "$tmp/out")"
pass "a runner pod that stops answering exec bounds the wait past its deadline, after its TERM, after the SIGKILL it could not send and after the SIGKILL the pod took before it went, each end naming the runner pod and giving no exit status, so the step command ends and its heartbeat stops renewing the lock, while a TERM between the disk watcher's failed act and its next nap leaves it without a second act, and one inside its read of the volume leaves it without acting at all"

# (ff) A daemon's start that a loaded machine holds. start_daemon gave a daemon 50 naps of 0.1 s to
# write its pidfile and then refused, "the heartbeat daemon did not start", though the daemon was
# still starting: on a loaded machine the heartbeat's start took longer than that, and the case
# whose up it was failed for it. Here the fake jq holds each daemon before its pidfile until the
# shell that started it has napped FAKE_DAEMON_START_NAPS more times, of any length (naps.log), or
# has gone, so a wait that counts its naps refuses the daemon at any count below that, however fast
# or slow the machine is, and one that waits for the pidfile takes it; the naps are fast ones
# (FAKE_FAST_SLEEP=0.1). A daemon that ends without writing its pidfile -- here one whose run has
# no state.json, which use_run refuses -- ends that wait, which then names the daemon's end without
# a shell error for the /proc entry that is gone. And a shell with job control on (as
# SHELLOPTS=monitor or a sourcing interactive shell gives it) still starts a daemon that lives: its
# background job leads a process group of its own, so setsid would fork, and a wait that took the
# exiting launcher for the daemon would call a live daemon ended. Those two starts are judged by
# start_daemon's naps as well (judged_start): once the fact it waits for holds, it may nap
# start_spare more times and no more, so no wall clock decides any part of this case.
ln -s -- ../jq-stand-in "$bin/jq"
hash -r
reset_fake
export LOADTEST_CLUSTER_ROOT=$tmp/root-slowstart
readonly start_naps=100 start_spare=20
# Gated as in (o), and never opened: down below stops both daemons, and until then they stay in
# their first period.
FAKE_FAST_SLEEP=0.1 FAKE_DAEMON_START_NAPS=$start_naps FAKE_SLEEP_GATE=$fake/root-slowstart.gate \
  run_cluster up "${up_args[@]}" --dispatch-commit "$commit_ok"
((RC == 0)) ||
  fail "up gave up on a daemon whose start was held for $start_naps of start_daemon's naps, though it was still starting: $(cat "$tmp/out")"
slow_dir=$LOADTEST_CLUSTER_ROOT/$(jq -r .data.run "$fake/lock.json")
for daemon in heartbeat sampler; do
  grep -qxF -- "$daemon $slow_dir" "$fake/daemon-start-holds" 2>/dev/null ||
    fail "the fake jq held no start of the $daemon daemon of $slow_dir, so this case proved nothing of up's wait for it: $(cat "$fake/daemon-start-holds" 2>/dev/null)"
  released=$(awk -v d="$daemon" -v r="$slow_dir" '$1 == d && $2 == r { print $3 }' "$fake/daemon-start-releases" 2>/dev/null)
  [[ $released =~ ^[0-9]+$ ]] && ((released >= start_naps)) ||
    fail "the fake jq let the $daemon daemon's start go after '${released:-nothing}', not after $start_naps of start_daemon's naps: the hold did not hold"
  kill -0 "$(cat -- "$slow_dir/$daemon.pid" 2>/dev/null)" 2>/dev/null ||
    fail "the $daemon daemon up waited for is not running: $(cat "$slow_dir/logs/$daemon.log" 2>/dev/null)"
done
run_cluster down --namespace "$ns"
((RC == 0)) || fail "down exited $RC: $(cat "$tmp/out")"

# naps_by PID: the naps the shell PID has taken through the fake sleep, of any length (naps.log).
naps_by() { awk -v p="$1" '$1 == p { n++ } END { print n + 0 }' "$fake/naps.log" 2>/dev/null || echo 0; }
# proc_live PID: PID is a process that has not ended (a zombie has).
proc_live() {
  local stat
  read -r stat 2>/dev/null <"/proc/$1/stat" || return 1
  stat=${stat##*) }
  [ "${stat%% *}" != Z ]
}
# live_child PID TEXT: a live child of PID has a command line that holds TEXT.
live_child() {
  local kid
  for kid in $(cat /proc/"$1"/task/*/children 2>/dev/null); do
    proc_live "$kid" && tr '\0' ' ' 2>/dev/null <"/proc/$kid/cmdline" | grep -qF -- "$2" && return 0
  done
  return 1
}
# pidfile_live FILE: FILE names a live process.
pidfile_live() {
  local pid
  pid=$(cat -- "$1" 2>/dev/null) && [[ $pid =~ ^[0-9]+$ ]] && kill -0 "$pid" 2>/dev/null
}
# judged_start PID FACT...: waits on start_daemon, running in the background as PID, until it ends,
# and returns its status. Once FACT holds, start_daemon has nothing left to wait for, so after
# start_spare more naps of its own it is killed and the status is 124: its wait does not end on
# that fact. Each poll here is a real 0.05 s nap; what decides is start_daemon's own count.
judged_start() {
  local pid=$1 from="" rc=0
  shift
  while proc_live "$pid"; do
    if [ -z "$from" ] && "$@"; then from=$(naps_by "$pid"); fi
    if [ -n "$from" ] && (($(naps_by "$pid") - from > start_spare)); then
      kill -KILL "$pid" 2>/dev/null || true
      wait "$pid" 2>/dev/null || true
      return 124
    fi
    sleep 0.05
  done
  wait "$pid" || rc=$?
  return "$rc"
}
# The daemon that ends first.
readonly dead_run=lt-20261122t000000-dead
mkdir -p "$LOADTEST_CLUSTER_ROOT/$dead_run/logs"
(
  # shellcheck source=packages/envoy/loadtest/cluster/cluster.sh
  source "$cluster"
  NS=$ns
  set_run "$dead_run"
  export FAKE_FAST_SLEEP=0.1
  start_daemon heartbeat
) 2>"$tmp/dead-start.err" &
dead_start=$!
# dead_daemon_ended: the daemon logged use_run's refusal, and no live child of the starting shell
# runs it any more.
dead_daemon_ended() {
  grep -qF "no $LOADTEST_CLUSTER_ROOT/$dead_run/state.json" "$LOADTEST_CLUSTER_ROOT/$dead_run/logs/heartbeat.log" 2>/dev/null &&
    ! live_child "$dead_start" "_heartbeat --namespace $ns --run $dead_run"
}
dead_rc=0
judged_start "$dead_start" dead_daemon_ended || dead_rc=$?
((dead_rc != 124)) ||
  fail "start_daemon napped $start_spare more times after its daemon had ended without writing its pidfile: its wait does not end on the daemon's end: $(cat "$tmp/dead-start.err")"
((dead_rc != 0)) || fail "start_daemon returned 0 for a daemon that ended without writing its pidfile"
grep -qF "the heartbeat daemon ended before this command saw its pidfile name it running" "$tmp/dead-start.err" ||
  fail "start_daemon's refusal of a daemon that ended does not name its end: $(cat "$tmp/dead-start.err")"
! grep -q 'No such file' "$tmp/dead-start.err" ||
  fail "start_daemon's check of a daemon that had gone printed the shell's error for its /proc entry: $(cat "$tmp/dead-start.err")"
grep -qF "no $LOADTEST_CLUSTER_ROOT/$dead_run/state.json" "$LOADTEST_CLUSTER_ROOT/$dead_run/logs/heartbeat.log" ||
  fail "the daemon did not end where this case ends it, at use_run's refusal of a run with no state.json: $(cat "$LOADTEST_CLUSTER_ROOT/$dead_run/logs/heartbeat.log")"
# The shell with job control on, starting a daemon whose run has the state.json it needs. Its
# heartbeat is gated as in (o), and never opened: it stays in its first period until it is killed
# below.
readonly monitor_run=lt-20261122t000000-0b0e
monitor_dir=$LOADTEST_CLUSTER_ROOT/$monitor_run
mkdir -p "$monitor_dir/logs"
jq -n --arg ns "$ns" '{namespace: $ns}' >"$monitor_dir/state.json"
(
  # shellcheck source=packages/envoy/loadtest/cluster/cluster.sh
  source "$cluster"
  NS=$ns
  set_run "$monitor_run"
  export FAKE_FAST_SLEEP=0.1 FAKE_SLEEP_GATE=$fake/root-slowstart.gate
  set -m
  start_daemon heartbeat
) 2>"$tmp/monitor-start.err" &
monitor_start=$!
monitor_rc=0
judged_start "$monitor_start" pidfile_live "$monitor_dir/heartbeat.pid" || monitor_rc=$?
((monitor_rc != 124)) ||
  fail "start_daemon with job control on napped $start_spare more times after its daemon had written its pidfile and was running: $(cat "$tmp/monitor-start.err")"
((monitor_rc == 0)) ||
  fail "start_daemon with job control on refused a daemon it had started: $(cat "$tmp/monitor-start.err")"
monitor_hb=$(cat -- "$monitor_dir/heartbeat.pid" 2>/dev/null) && kill -0 "$monitor_hb" 2>/dev/null ||
  fail "the heartbeat start_daemon started with job control on is not running: $(cat "$monitor_dir/logs/heartbeat.log" 2>/dev/null)"
kill -TERM -- "-$monitor_hb" 2>/dev/null || true
pass "up waits for each daemon until it writes its pidfile, however many naps its start is held for, start_daemon ends non-zero, naming the daemon's end, once a daemon has ended without writing it, and a shell with job control on starts a daemon that lives"
rm -- "$bin/jq"
hash -r

# (gg) The suite's guard is the pool's bound for the suite and nothing else, which envoy-go-checks'
# command hands it as LEGION_PROOF_DEADLINE_MS, and proof_guard_from_env makes every wait give up
# at it; with none set, as on a person's machine, a wall-time guard of the suite's own would fail
# a healthy run that a loaded machine only made slow, so there is none. A probe sources
# proof-wait.sh as this suite does and waits for a fact that holds at its third poll, its clock
# reading a year later from the second poll on: with a deadline already past it fails at its first
# poll, naming the fact; with none it holds at the third, which no guard the suite made up for
# itself, however long, lets it reach.
gg_dir=$tmp/gg
mkdir -p "$gg_dir"
cat >"$gg_dir/probe.sh" <<EOF
work=$gg_dir
fail() { printf 'FAIL: %s\n' "\$*"; exit 1; }
note() { :; }
source "$here/../../../../scripts/e2e/lib/proof-wait.sh"
proof_guard_from_env
# Its own counter: wait_held keeps a local named polls, which a function it calls would share.
third_calls=0
# From its second poll on, the probe's clock reads a year later: a wait with no guard still holds
# at its third poll, and a wait under any deadline the suite made up gives up at its second.
third() {
  third_calls=\$((third_calls + 1))
  ((third_calls < 2)) || proof_now_ms() { printf '%s\n' "\$((\${EPOCHREALTIME/[.,]/} / 1000 + 31536000000))"; }
  ((third_calls >= 3))
}
wait_for "the third poll" third
echo "held after \$third_calls polls"
EOF
gg_set_rc=0
gg_set=$(LEGION_PROOF_DEADLINE_MS=$(($(proof_now_ms) - 1000)) bash "$gg_dir/probe.sh" 2>&1) || gg_set_rc=$?
gg_unset_rc=0
gg_unset=$(env -u LEGION_PROOF_DEADLINE_MS bash "$gg_dir/probe.sh" 2>&1) || gg_unset_rc=$?
((gg_set_rc == 1)) && grep -q '^FAIL: gave up waiting for the third poll after 1 polls' <<<"$gg_set" ||
  fail "a wait under a deadline the step exported, already past, did not fail at its first poll naming its fact (exit $gg_set_rc): $gg_set"
((gg_unset_rc == 0)) && [ "$gg_unset" = "held after 3 polls" ] ||
  fail "a wait with no deadline exported did not hold on its fact at its third poll (exit $gg_unset_rc): $gg_unset"
pass "the suite's waits end at the deadline the CI step exports where it is set, naming their fact, and only on their fact where it is not"

# Each probe's exec'd shell reaps its forked subshell. Neither writes a pidfile, and both keep
# running on TERM so the check must wait for the late kubectl call and the subshell's exit.
# It exports FAKE_DIR after exec, as the harness does, so /proc only holds its marker.
local probe_dir probe_mark probe_pid probe_rc probe
local -a probe_args
for probe in without-namespace with-namespace; do
  probe_dir=$tmp/part-end-$probe
  probe_mark=$CLUSTER_TEST_MARK.$probe
  mkdir "$probe_dir"
  mkfifo "$probe_dir/hold"
  probe_args=()
  [ "$probe" = without-namespace ] || probe_args=(-n "$ns")
  env -u FAKE_DIR CLUSTER_TEST_MARK="$probe_mark" bash -ec '
    export FAKE_DIR=$1
    shift
    trap ":" TERM
    (
      exec 3<>"$FAKE_DIR/hold"
      trap ": >\"\$FAKE_DIR/term\"" TERM
      : >"$FAKE_DIR/ready"
      while [ ! -e "$FAKE_DIR/term" ] && [ -d "$FAKE_DIR" ]; do
        read -r -t 0.5 -u 3 || :
      done
      [ -e "$FAKE_DIR/term" ] || exit 1
      kubectl "$@" logs part-end-late-call
      : >"$FAKE_DIR/done"
    )
    :
  ' bash "$probe_dir" "${probe_args[@]}" >"$probe_dir/worker.out" 2>&1 &
  probe_pid=$!
  wait_for "the part-end $probe control to hold at its builtin" test -f "$probe_dir/ready"
  (part_end_check "$probe" "$probe_mark" "$probe_dir") >"$probe_dir/verdict" 2>&1 &
  probe_rc=0
  wait "$!" || probe_rc=$?
  [ -f "$probe_dir/done" ] && all_gone "$probe_pid" ||
    fail "the part-end $probe control returned before the forked shell was done: $(cat "$probe_dir/verdict" "$probe_dir/worker.out")"
  wait "$probe_pid" || fail "the part-end $probe control process failed: $(cat "$probe_dir/worker.out")"
  if [ "$probe" = without-namespace ]; then
    ((probe_rc == 1)) &&
      grep -qxF "FAIL: part $probe: kubectl was called without -n $ns: logs part-end-late-call" "$probe_dir/verdict" ||
      fail "the part-end control did not refuse the late call without -n: $(cat "$probe_dir/verdict")"
  else
    ((probe_rc == 0)) &&
      grep -qxF "PASS: part $probe: every kubectl call of the part (1 of them, the daemons' included) carries -n $ns" "$probe_dir/verdict" ||
      fail "the part-end control did not pass the late call with -n: $(cat "$probe_dir/verdict")"
  fi
done
pass "the part-end check finds a process of the part by its marker, not by a pidfile, waits for a forked shell of the harness, and fails on its late call without -n"

# Hold the child's setup after it makes its fake executables, so even a fast refusals part
# cannot finish before we are ready to send TERM. The gate runs only in the re-exec'd shell. It
# naps with the real sleep binary, never with `read -t`: a TERM that lands while bash waits in
# `read -t` can leave the EXIT trap stopped at its first command substitution, so the child would
# never end (dispatch://INFRA-6321/artifact/term-gate-repro-sh: 18 of 120 runs under gVisor; an
# external sleep, 0 of 60).
local late_dir=$tmp/term-cleanup late_pid late_mark='' late_tmp late_writer late_rc=0 late_writer_rc=0 late_left
mkdir -m 700 "$late_dir" "$late_dir/child"
mkfifo "$late_dir/hold"
printf 'cleanup_gate_sleep=%q\n' "$real_sleep" >"$late_dir/child-env"
cat >>"$late_dir/child-env" <<'EOF'
if [ -v CLUSTER_TEST_MARK ]; then
  unset BASH_ENV
  cleanup_gate=${BASH_SOURCE[0]%/*}/hold
  chmod() {
    command chmod "$@" || return
    while [ -p "$cleanup_gate" ]; do
      "$cleanup_gate_sleep" 0.1 || :
    done
  }
fi
EOF
env -u CLUSTER_TEST_MARK PATH="$real_path" TMPDIR="$late_dir/child" BASH_ENV="$late_dir/child-env" \
  bash "$here/cluster.test.sh" refusals >"$late_dir/out" 2>&1 &
late_pid=$!

late_child_ready() {
  local entry
  if ! kill -0 "$late_pid" 2>/dev/null; then
    wait_impossible="child $late_pid exited: $(<"$late_dir/out")"
    return 1
  fi
  while IFS= read -r -d '' entry; do
    case $entry in
      CLUSTER_TEST_MARK=?*) late_mark=${entry#*=}; break ;;
    esac
  done 2>/dev/null <"/proc/$late_pid/environ" || return 1
  [[ -n $late_mark && $late_mark != "$CLUSTER_TEST_MARK" ]] || return 1
  for late_tmp in "$late_dir"/child/cluster-test.*; do
    [ ! -f "$late_tmp/bin/kubectl" ] || return 0
  done
  return 1
}
wait_for "the child part to re-exec and install its cleanup trap" late_child_ready

# The writer has no pidfile. After its TERM it holds while the child's tmp is there, for at most
# 20 naps of 0.1 s (2 s, below cleanup_term_seconds), and only then writes. A cleanup that waits
# for it keeps that tmp until the writer has written and ended, and then removes both. A cleanup
# that does not wait removes the tmp at once, and the write makes it again, every time.
env CLUSTER_TEST_MARK="$late_mark" bash -ec '
  trap ": >\"\$2/term\"" TERM
  : >"$2/ready"
  while [ ! -e "$2/term" ] && kill -0 "$1" 2>/dev/null; do
    "$4" 0.1 || :
  done
  if [ -e "$2/term" ]; then
    for ((i = 0; i < 20; i++)); do
      [ -d "$3" ] || break
      "$4" 0.1 || :
    done
  fi
  mkdir -p -- "$3/root-late/run"
' bash "$late_pid" "$late_dir" "$late_tmp" "$real_sleep" &
late_writer=$!
wait_for "the late writer to install its TERM trap" test -f "$late_dir/ready"
kill -TERM "$late_pid"
# The suite's own wait, so a child that never ends fails the case at the CI step's deadline,
# naming it, rather than holding the part until the pool's bound; then reap it for its status.
late_gone() { ! proc_live "$1"; }
wait_for "the child part (pid $late_pid) to end after its TERM" late_gone "$late_pid"
wait "$late_pid" || late_rc=$?
wait_for "the late writer (pid $late_writer) to end after the child's cleanup" late_gone "$late_writer"
# The child's output holds cleanup's line for a writer it had to KILL, so the failure shows it.
wait "$late_writer" || late_writer_rc=$?
((late_writer_rc == 0)) ||
  fail "the late writer exited $late_writer_rc; the child's output: $(<"$late_dir/out")"
late_left=$(find "$late_dir/child" -mindepth 1 -printf '%P\n')
[ -z "$late_left" ] || fail "TERM cleanup left files in the child's TMPDIR: ${late_left//$'\n'/, }"
((late_rc == 143)) || fail "the child exited $late_rc after TERM, expected 143: $(<"$late_dir/out")"
[ -f "$late_dir/term" ] || fail "TERM cleanup did not stop the marked late writer"
pass "a part that a TERM stops mid-run stops every process that carries its mark and waits for each before it removes its tmp, so a late write leaves nothing behind"
}

"part_${cluster_test_part//-/_}"
part_end_check "$cluster_test_part" "$CLUSTER_TEST_MARK" "$fake"
