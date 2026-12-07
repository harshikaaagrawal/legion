#!/usr/bin/env bash
# packages/envoy/scripts/excerpt-writes.sh
#
# Measures what a document version writes to refs under two builds of Dispatch on one seeded
# database: the base commit's server first, then the head commit's, which migrates the database at
# its boot. On each server it creates, through POST /api/v1/issues/SEED1-1/artifacts as a person, a
# document of a heading, one paragraph that cites nothing and 50 paragraphs that each cite one other
# issue of the seed as dispatch://<key>, then writes two versions of it the same way: version 2
# edits only the paragraph that cites nothing, so it changes no excerpt, and version 3 edits only
# the text of the first paragraph that cites an issue, so it changes that one mention's excerpt.
# For each of the two it reads the document's mention rows of refs the version wrote (each row
# whose xmin moved) and how far n_tup_upd, n_tup_hot_upd and n_dead_tup of refs moved
# (pg_stat_user_tables). Once the base server has stopped it runs TestExcerptStatementPlans
# (internal/dispatch/refs) from the head commit's tree on the same database, which, while the
# database is still at the base schema, prints the before side: the plans of main's
# MarkStaleExcerpts and of main's StoredExcerpts of the most cited issue. On the head server, once
# its two versions are measured, it settles some of the seed's documents and writes a day of
# versions to them through the same API (below). Once that server has stopped it runs
# `analyze refs, artifact_versions`, and then the test again, which prints the after side: the
# plans of MarkStaleExcerpts' list of the documents its walk owes, of its mark of one document and
# of this build's StoredExcerpts of the most cited issue, and, run once, the plan of main's
# MarkStaleExcerpts as the previous build runs it on that schema at a rollback.
#
#   scripts/excerpt-writes.sh --base <commit> --head <commit> [--scale <f>] [--large]
#
# Both commits are commits of the clone it runs in. --scale (default 1) is the seed's
# (cmd/dispatch-seed): at 1 the seed takes about an hour and twenty minutes and leaves about 14 GB.
# --large measures a version too large to cut its excerpts in its request in place of the
# document above, and writes no day of versions and runs no `analyze` and no test ("The large
# mode" below).
#
# It is what a Job in the cluster's builds namespace runs, from packages/envoy of a clone, on the
# worker image, which carries Go, the PostgreSQL 18 server with pgvector and legion-testpg. Never
# run it in an issue pod: the pod's own test server already holds 127.0.0.1:5433, and the seed is
# more disk than the pod may use, so the script refuses to start where a server already answers
# there.
#
# EXCERPT_WRITES_SCRATCH (default /scratch) is the Job's scratch disk: the server's data directory
# (LEGION_TESTPG_DIR), GOCACHE, GOTMPDIR, GOMODCACHE, the two commits' trees (git archive) and
# binaries, the seed's, Postgres's and the two servers' logs, each run of the test's output
# (plans-before.log, plans-after.log) and the result file (excerpt-writes.tsv) go under it.
#
# Postgres. `legion-testpg ensure` makes the cluster, its role and `vector` in template1; the script
# stops it and starts the same data directory again, with the server binaries legion-testpg runs,
# keeping the port, the socket directory, listen_addresses=127.0.0.1, the max_connections it
# serves, huge_pages=off, dynamic_shared_memory_type=mmap and jit=off, and setting what a
# measurement is taken under (cmd/dispatch/README.md, "A large test database"): fsync,
# full_page_writes and synchronous_commit on, which legion-testpg starts off; max_wal_size=8GB;
# autovacuum=off, so that n_dead_tup of refs moves only by the row versions the measured writes
# leave and no vacuum takes them back between two readings; and
#   EXCERPT_WRITES_SHARED_BUFFERS        shared_buffers, default 4GB
#   EXCERPT_WRITES_MAINTENANCE_WORK_MEM  maintenance_work_mem, default 1GB
#   EXCERPT_WRITES_EFFECTIVE_CACHE_SIZE  effective_cache_size, default 12GB
# It prints `select version()` and those settings as the server reads them.
#
# The builds are `go build` of ./cmd/dispatch (envoy-dispatch) of both commits and of
# ./cmd/dispatch-seed of the base commit, each from packages/envoy of its tree, with
# GOTOOLCHAIN=auto. The seed is the base commit's, so it migrates the new database to the base
# schema itself.
#
# Each server runs with header identity (X-Dispatch-User, trusted), NATS disabled, a fixed agent
# token that is no credential, DISPATCH_TEST_HOOKS=1 and DISPATCH_TEST_HOLD_DECISIONS_STEP=1 (the
# base seed leaves 80,000 asks and 80,000 ask_followers with node_kind null, whose boot backfill
# ran past 90 minutes at --scale 1; holding it changes nothing of documents, refs or excerpts),
# its settings in its environment and none on a command line, a home under the scratch disk, and a
# port on 127.0.0.1 the kernel chose and held until the server serves on it
# (scripts/e2e/lib/held-port.py), read back from its port file (read_port_file,
# scripts/e2e/lib/port-file.sh). Before it measures, the script waits for the server's /healthz,
# then, for the head server outside --large, for its log to carry the line its first marking
# of stale excerpts writes (`dispatch: marked stale reference excerpts owed` or `dispatch: checked
# stale reference excerpts`, naming batches and longest_batch), which it prints, and then until the
# counters of refs hold still. Each server is stopped with SIGTERM and waited for once its
# measurement is done, the head's after the day of versions, before the test runs on the database
# it leaves.
#
# The counters hold still when n_tup_upd, n_tup_hot_upd and n_dead_tup of refs, each read in a
# psql session of its own every 5 s (a session reads the statistics once and keeps that snapshot),
# read the same for EXCERPT_WRITES_SETTLE_SECONDS (default 30): the boot passes and the writes'
# own background work have settled, and a backend's pending counts have reached the shared
# statistics, which an idle backend sends within 10 s. Each wait has a bound in seconds of wall
# time, read from bash's SECONDS, and a wait that passes it fails the run:
#   EXCERPT_WRITES_START_BOUND   seconds for a server's /healthz (default 1800; the head migrates)
#   EXCERPT_WRITES_MARK_BOUND    seconds for the head's marking line (default 3600; --large waits
#                                for none)
#   EXCERPT_WRITES_SETTLE_BOUND  seconds for the counters to hold still (default 3600)
#   EXCERPT_WRITES_DRAIN_BOUND   seconds for a version's drains under --large (default 1800)
# and a server that has not exited 300 s after its SIGTERM fails the run; a server the exit trap
# stops is given the same bound and then killed. A failed run prints the last 80 lines of the log
# of the server it started last, since the scratch disk that holds the logs goes with the Job.
#
# For each version the script reads, before the write, the xmin of each of the document's mention
# rows and the three counters; writes it with the document's current token as its precondition;
# fails unless the answer is 2xx, names a version number above the one before it, and the version
# was rendered in its request (document_block_versions.version of the document is that number once
# the write answers); waits for the counters to hold still; and reads both again. It prints one
# tab-separated line per side and version:
#
#   side  commit  UTC time  version  rows written  n_tup_upd  n_tup_hot_upd  n_dead_tup
#
# the rows written being the document's mention rows whose xmin changed and the last three the
# deltas of refs' counters across the write.
#
# The day of versions runs on the head server once its two versions are measured, so that the after
# side's plans, main's MarkStaleExcerpts at a rollback above all, read the mention rows a day of
# this build's versions leaves stamped below their document's latest version. Its documents are
# the artifacts of kind doc, in id order, that belong to an open issue, hold at least one artifact
# mention row of refs and fewer than 1,900 blocks (document_blocks), so each version cuts its
# excerpts in its own request and none takes the large-version path, hold no decision block and no
# anchored ask or comment, and are not the script's own two documents: the first
# EXCERPT_WRITES_DAY_VERSIONS of them (default 19000: production's artifact_versions take about
# 19,000 inserts a day), the most documents a day of that many versions can leave stamped below
# their latest version. It runs in two phases through the same API as the same person, each writing
# one version to each document in turn, one round over the list at a time, so no document is written
# by two requests at once, and 8 requests at once within a round, for the Job's 8 CPUs. First it
# settles each document: a seeded document has no live document state, so its text route answers no
# token, and its first rendered version gives its blocks new ids and so rewrites each of its mention
# rows, which no version of a production document does. The settling version is the document's
# latest stored markdown (artifact_versions) with a last paragraph that cites nothing appended,
# uploaded under its name with no precondition; a document whose settling version fails is left out
# of the day. Then it writes the day: EXCERPT_WRITES_DAY_VERSIONS versions to the documents it
# settled, starting again at the first only where they are fewer than the setting. Each is the
# document's markdown as GET /api/v1/issues/<key>/artifacts/<slug>/text answers it, with a numbered
# last paragraph that cites nothing appended, so it changes no excerpt, sent under the document's
# name with the token that read answered as its precondition. A version is written when the answer
# is 2xx and names a version number. A request that fails (a non-2xx answer, a missing token or
# number, or a curl failure) is recorded with its HTTP code, the code its answer names and the head
# of its answer, and the phase goes on to the next document. Each phase prints its versions written,
# its failures, the distinct documents it wrote, its seconds of wall time and its versions a second,
# and, where a request failed, the count of failures by code and the first five. The run fails where
# no document settled, or where more of the day's requests failed than one hundredth of the setting;
# the day then waits for refs' counters to hold still. Once the head server has stopped,
# `analyze refs, artifact_versions` gives the after side's plans the statistics production's
# autovacuum keeps.
#
# The large mode (--large) measures a version of more than the 2,000 blocks a write indexes in its
# own request (docs' deferBlockIndexBlocks), written through the same upload route
# (docs.WriteDocumentText), which leaves its blocks to the block-index reconciliation and cuts no
# excerpt in the request. It waits for no marking line: once each server's boot has settled, it
# prints the first marking line the server logged by then, if any, since the seed of a build that
# has reference_excerpt_freshness records the freshness of every document it writes, and a marking
# that finds no document logs no line. On each server the document, named
# excerpt-writes-large-<side>.md, is the one above followed by a list of 2,000 items, 2,053 blocks
# (a list is one block and each item's paragraph another), and versions 2 and 3 edit what they
# edit above. Once the create answers, the script prints the create's line of the kind below where
# the log holds one, and waits for its drains. Before each of versions 2 and 3, where
# server_processes has excerpts_owed_by_document, it fails if a server process whose heartbeat is
# within 15 s (processes.LiveWindow) registers other than true: the head would then also set every
# mention row null, as a roll beside the base does. Once the version's write answers, it fails
# unless the server's log carries the line of that write naming the document and the version
# (`... it holds more blocks than a write indexes in its own request" ... artifact=<id>
# version=<n> blocks=<b>`), which it prints, and waits for its drains. Each wait for the drains
# lasts at most EXCERPT_WRITES_DRAIN_BOUND seconds, printing what is still owed once a minute,
# until the drains have recorded the version: document_block_versions holds the document at that
# version with no store mark (store_owed_at null), no mention row of the document holds a null
# excerpt_version, no refs_forms_owed row names it, and, where the table exists, no
# reference_excerpt_owed row of it is above its freshness (reference_excerpt_freshness, missing
# read as 0); then it waits for the counters to hold still, so each reading spans the write and its
# drains. Its lines name the side base-large and head-large. It writes no day of versions, and runs
# no `analyze` and no TestExcerptStatementPlans.
#
# Every step prints what it does as an `excerpt-writes:` line. At the end the script prints the
# result table again, under a line naming its columns, and exits 0 only when every step ran. A
# failure of any step, a test failure among them, exits non-zero after printing the table as far
# as it got and naming the step that failed; the logs stay under the scratch disk.
set -euo pipefail

cd "$(dirname "$0")/.."
root="$(cd ../.. && pwd)"
readonly root
# shellcheck source-path=SCRIPTDIR source=../../../scripts/e2e/lib/port-file.sh
. "$root/scripts/e2e/lib/port-file.sh"

usage() {
  printf 'usage: %s --base <commit> --head <commit> [--scale <f>] [--large]\n' "$0" >&2
  exit 2
}

base=''
head=''
scale=1
large=0
while (($# > 0)); do
  case "$1" in
    --base) base="${2:?--base takes a commit}"; shift 2 ;;
    --head) head="${2:?--head takes a commit}"; shift 2 ;;
    --scale) scale="${2:?--scale takes a number}"; shift 2 ;;
    --large) large=1; shift ;;
    *) usage ;;
  esac
done
[[ -n "$base" && -n "$head" ]] || usage
[[ "$scale" =~ ^[0-9]+([.][0-9]+)?$ ]] || usage
readonly large
# list_items is how many items the list that ends the document holds: none by default, and under
# --large 2,000, which with the list's own block, the heading and the 51 paragraphs makes 2,053
# blocks, more than the 2,000 a write indexes in its own request (docs' deferBlockIndexBlocks).
list_items=0
if ((large)); then
  list_items=2000
fi
readonly list_items

for tool in go git tar curl jq psql createdb pg_isready python3 legion-testpg comm; do
  command -v "$tool" >/dev/null || { printf 'excerpt-writes: %s is required\n' "$tool" >&2; exit 1; }
done

# The day of versions waits for its requests one at a time with wait -n -p, which bash has from 5.1.
if ((BASH_VERSINFO[0] < 5 || (BASH_VERSINFO[0] == 5 && BASH_VERSINFO[1] < 1))); then
  printf 'excerpt-writes: bash 5.1 or later is required, not %s\n' "$BASH_VERSION" >&2
  exit 1
fi

scratch="${EXCERPT_WRITES_SCRATCH:-/scratch}"
shared_buffers="${EXCERPT_WRITES_SHARED_BUFFERS:-4GB}"
maintenance_work_mem="${EXCERPT_WRITES_MAINTENANCE_WORK_MEM:-1GB}"
effective_cache_size="${EXCERPT_WRITES_EFFECTIVE_CACHE_SIZE:-12GB}"
settle_seconds="${EXCERPT_WRITES_SETTLE_SECONDS:-30}"
settle_bound="${EXCERPT_WRITES_SETTLE_BOUND:-3600}"
start_bound="${EXCERPT_WRITES_START_BOUND:-1800}"
mark_bound="${EXCERPT_WRITES_MARK_BOUND:-3600}"
drain_bound="${EXCERPT_WRITES_DRAIN_BOUND:-1800}"
day_versions="${EXCERPT_WRITES_DAY_VERSIONS:-19000}"
[[ "$day_versions" =~ ^[1-9][0-9]*$ ]] ||
  { printf 'excerpt-writes: EXCERPT_WRITES_DAY_VERSIONS is %s, not a whole number above 0\n' "$day_versions" >&2; exit 1; }
readonly poll_seconds=5 stop_bound=300
# The day of versions runs this many requests at once: the Job requests 8 CPU.
readonly day_jobs=8
readonly server='postgres://legion_test@127.0.0.1:5433'
readonly database=excerpt_writes
readonly database_url="$server/$database?sslmode=disable"
readonly person='excerpt-writes@example.test'
readonly issue='SEED1-1'
readonly results="$scratch/excerpt-writes.tsv"
export LEGION_TESTPG_DIR="$scratch/testpg"
export LEGION_TEST_PG_DSN="$server/legion_test?sslmode=disable"
export GOCACHE="$scratch/go-build"
export GOTMPDIR="$scratch/go-tmp"
export GOMODCACHE="$scratch/go-mod"
export GOTOOLCHAIN=auto
mkdir -p "$LEGION_TESTPG_DIR" "$GOCACHE" "$GOTMPDIR" "$GOMODCACHE" "$scratch/bin" "$scratch/trees"
: >"$results"

current_step='starting'
postgres_started=0
server_pid=''
server_status=0
server_side=''
server_log=''
url=''

# step names the step the run is in and prints it, so a failure names the step it ended in.
step() {
  current_step="$*"
  printf 'excerpt-writes: %s %s\n' "$(date -u +%H:%M:%SZ)" "$*"
}

fail() {
  printf 'excerpt-writes: %s\n' "$*" >&2
  exit 1
}

# shellcheck disable=SC2329 # cleanup runs through the EXIT trap below
cleanup() {
  local status=$?
  trap - EXIT
  set +e
  if [[ -n "$server_pid" ]]; then
    end_server || printf 'excerpt-writes: the %s server had not exited %s s after its SIGTERM and was killed\n' "$server_side" "$stop_bound" >&2
  fi
  printf '\nexcerpt-writes: the result table\n'
  printf 'side\tcommit\tutc\tversion\trows_written\tn_tup_upd\tn_tup_hot_upd\tn_dead_tup\n'
  cat "$results" 2>/dev/null
  if ((postgres_started)); then
    legion-testpg stop >/dev/null 2>&1 || printf 'excerpt-writes: the Postgres server did not stop\n' >&2
  fi
  if ((status == 0)); then
    printf 'excerpt-writes: every step ran\n'
  else
    if [[ -n "$server_log" && -f "$server_log" ]]; then
      printf 'excerpt-writes: the last 80 lines of %s\n' "$server_log" >&2
      tail -n 80 "$server_log" >&2
    fi
    printf 'excerpt-writes: failed (status %s) at: %s; %s holds the logs\n' "$status" "$current_step" "$scratch" >&2
  fi
  exit "$status"
}
trap cleanup EXIT

# sql runs one statement on the measured database, in a psql session of its own, and prints its
# rows unaligned, one value per line.
sql() {
  psql "$database_url" -X -A -t -q -v ON_ERROR_STOP=1 -c "$1"
}

# refs_counters prints n_tup_upd, n_tup_hot_upd and n_dead_tup of refs on one line, read in a
# session of its own, which is what makes each reading fresh.
refs_counters() {
  local counters
  counters="$(sql "select n_tup_upd || ' ' || n_tup_hot_upd || ' ' || n_dead_tup from pg_stat_user_tables
    where schemaname = 'public' and relname = 'refs'")"
  [[ "$counters" =~ ^[0-9]+\ [0-9]+\ [0-9]+$ ]] || fail "pg_stat_user_tables answered '$counters' for refs"
  printf '%s\n' "$counters"
}

# settle waits until refs' counters read the same for settle_seconds, read every poll_seconds,
# and fails once settle_bound seconds of wall time have passed.
settle() {
  local what=$1 last current held=0 deadline=$((SECONDS + settle_bound))
  last="$(refs_counters)"
  while ((held < settle_seconds)); do
    ((SECONDS < deadline)) || fail "refs' counters did not hold still for ${settle_seconds} s within ${settle_bound} s ($what)"
    sleep "$poll_seconds"
    current="$(refs_counters)"
    if [[ "$current" == "$last" ]]; then
      held=$((held + poll_seconds))
    else
      held=0
      last=$current
    fi
  done
  printf 'excerpt-writes: refs counters n_tup_upd n_tup_hot_upd n_dead_tup held at %s for %s s (%s)\n' "$last" "$settle_seconds" "$what"
}

# The two commits, resolved before anything starts, so a name the clone does not hold costs
# nothing.
base_sha="$(git -C "$root" rev-parse --verify --quiet "$base^{commit}")" || fail "--base $base names no commit of $root"
head_sha="$(git -C "$root" rev-parse --verify --quiet "$head^{commit}")" || fail "--head $head names no commit of $root"
readonly base_sha head_sha

# 1. The refusal, then Postgres under the measurement's settings.
step "refuse a Postgres already answering on 127.0.0.1:5433"
pg_status=0
pg_isready -q -h 127.0.0.1 -p 5433 || pg_status=$?
# 0 is a server accepting connections and 1 one starting or recovering: either holds the port.
if ((pg_status == 0 || pg_status == 1)); then
  fail "a Postgres already answers on 127.0.0.1:5433; this script starts its own there, in a Job, never beside another server (an issue pod's own)"
fi

step "make the cluster with legion-testpg ensure"
postgres_started=1
legion-testpg ensure
max_connections="$(psql "$LEGION_TEST_PG_DSN" -X -A -t -c 'show max_connections')"
[[ "$max_connections" =~ ^[0-9]+$ ]] || fail "the cluster answered max_connections '$max_connections'"
legion-testpg stop

# pgbin is the server bin directory legion-testpg runs (its bindir): PGBIN, or the newest
# /usr/lib/postgresql/<major>/bin that holds a postgres.
pgbin="${PGBIN:-}"
if [[ -z "$pgbin" ]]; then
  newest=''
  for candidate in /usr/lib/postgresql/*/bin; do
    [[ -x "$candidate/postgres" ]] || continue
    major="${candidate#/usr/lib/postgresql/}"
    major="${major%/bin}"
    [[ "$major" =~ ^[0-9]+$ ]] || continue
    if [[ -z "$newest" ]] || ((major > newest)); then
      newest=$major
    fi
  done
  [[ -n "$newest" ]] || fail "no PostgreSQL server under /usr/lib/postgresql/*/bin"
  pgbin="/usr/lib/postgresql/$newest/bin"
fi
data="$LEGION_TESTPG_DIR/data"
sockets="$LEGION_TESTPG_DIR/sockets"

step "start $data again with durability on (fsync, full_page_writes, synchronous_commit), shared_buffers=$shared_buffers, maintenance_work_mem=$maintenance_work_mem, effective_cache_size=$effective_cache_size, max_wal_size=8GB, autovacuum=off"
# legion-testpg made and ran the cluster with fsync off; what it wrote is flushed once before the
# server runs with fsync on, as the Postgres documentation asks of a cluster that turns it back on.
"$pgbin/initdb" --pgdata "$data" --sync-only
"$pgbin/pg_ctl" --pgdata "$data" --log "$scratch/postgres.log" --wait --timeout 300 \
  --options "-p 5433 -k $sockets -c listen_addresses=127.0.0.1 -c max_connections=$max_connections -c huge_pages=off -c dynamic_shared_memory_type=mmap -c jit=off -c fsync=on -c full_page_writes=on -c synchronous_commit=on -c shared_buffers=$shared_buffers -c maintenance_work_mem=$maintenance_work_mem -c effective_cache_size=$effective_cache_size -c max_wal_size=8GB -c autovacuum=off" \
  start
psql "$LEGION_TEST_PG_DSN" -X -A -t -c 'select version()'
psql "$LEGION_TEST_PG_DSN" -X -A -t -c "select name || ' = ' || current_setting(name) from pg_settings
  where name in ('fsync', 'full_page_writes', 'synchronous_commit', 'shared_buffers', 'maintenance_work_mem', 'effective_cache_size', 'autovacuum', 'jit')
  order by name"

# 2. The builds.
base_tree="$scratch/trees/base"
head_tree="$scratch/trees/head"

# take_tree unpacks the whole tree of a commit (git archive from the clone's root, which takes the
# whole tree where a subdirectory would take only itself) into a directory of its own.
take_tree() {
  local commit=$1 tree=$2
  rm -rf "$tree"
  mkdir -p "$tree"
  git -C "$root" archive --format=tar "$commit" | tar -x -C "$tree"
}

step "build the base commit $base_sha's envoy-dispatch and dispatch-seed"
take_tree "$base_sha" "$base_tree"
mkdir -p "$scratch/bin/base" "$scratch/bin/head"
(cd "$base_tree/packages/envoy" && go build -o "$scratch/bin/base/envoy-dispatch" ./cmd/dispatch)
(cd "$base_tree/packages/envoy" && go build -o "$scratch/bin/base/dispatch-seed" ./cmd/dispatch-seed)

step "build the head commit $head_sha's envoy-dispatch"
take_tree "$head_sha" "$head_tree"
(cd "$head_tree/packages/envoy" && go build -o "$scratch/bin/head/envoy-dispatch" ./cmd/dispatch)

# 3. The database and its seed.
step "make the database $database and seed it at --scale $scale with the base commit's dispatch-seed"
createdb -h 127.0.0.1 -p 5433 -U legion_test "$database"
seed_started=$SECONDS
seed_status=0
"$scratch/bin/base/dispatch-seed" --database-url "$database_url" --scale "$scale" >"$scratch/seed.log" 2>&1 || seed_status=$?
printf 'excerpt-writes: the seed took %s s and exited %s; its last lines:\n' "$((SECONDS - seed_started))" "$seed_status"
tail -n 25 "$scratch/seed.log"
((seed_status == 0)) || fail "the seed failed; $scratch/seed.log holds its output"

# start_server starts side's envoy-dispatch on the database and waits for its /healthz. Its
# settings reach it through the environment a subshell exports, and held-port.py hands it exactly
# those (--pass), so nothing of the Job's environment reaches it and no setting is on a command
# line.
start_server() {
  local side=$1 binary="$scratch/bin/$1/envoy-dispatch" port='' held=0 started deadline report
  server_side=$side
  server_log="$scratch/server-$side.log"
  mkdir -p "$scratch/home-$side" "$scratch/tmp-$side"
  rm -f "$scratch/port-$side"
  (
    # The agent setting is a fixed value that is no credential: the server refuses to start without
    # one, and the measurement signs in with header identity alone.
    no_credential=excerpt-writes-not-a-credential
    # The base seed leaves asks and ask_followers with node_kind null; holding the decisions step
    # keeps both servers from spending over 90 minutes backfilling them before listening and
    # touches nothing of documents, refs or reference excerpts.
    settings=(
      "HOME=$scratch/home-$side"
      "TMPDIR=$scratch/tmp-$side"
      "DATABASE_URL=$database_url"
      "DISPATCH_AGENT_TOKEN=$no_credential"
      DISPATCH_IDENTITY=header:X-Dispatch-User
      DISPATCH_IDENTITY_HEADER_TRUSTED=1
      DISPATCH_NATS_DISABLED=1
      DISPATCH_LISTEN_HOST=127.0.0.1
      DISPATCH_TEST_HOOKS=1
      DISPATCH_TEST_HOLD_DECISIONS_STEP=1
    )
    export "${settings[@]}"
    exec python3 "$root/scripts/e2e/lib/held-port.py" exec --port-file "$scratch/port-$side" \
      --fd-env DISPATCH_LISTEN_FD \
      --pass PATH --pass HOME --pass TMPDIR --pass DATABASE_URL --pass DISPATCH_AGENT_TOKEN \
      --pass DISPATCH_IDENTITY --pass DISPATCH_IDENTITY_HEADER_TRUSTED --pass DISPATCH_NATS_DISABLED \
      --pass DISPATCH_LISTEN_HOST --pass DISPATCH_TEST_HOOKS --pass DISPATCH_TEST_HOLD_DECISIONS_STEP \
      --env 'DISPATCH_PORT={port}' --env 'DISPATCH_SERVER_URL=http://127.0.0.1:{port}' \
      -- "$binary"
  ) >"$server_log" 2>&1 &
  server_pid=$!
  # held-port.py writes the port file before it executes the server, so it is there at once
  # unless the helper failed; read_port_file waits port_file_seconds for it.
  read_port_file "$scratch/port-$side" "$server_pid" port || held=$?
  case $held in
    0) ;;
    1) fail "the $side server exited before its port was held; $server_log holds its log" ;;
    *) fail "no port was held for the $side server within $port_file_seconds s" ;;
  esac
  [[ "$port" =~ ^[0-9]+$ ]] || fail "the $side server's port file holds '$port'"
  url="http://127.0.0.1:$port"
  # Each attempt can take its whole --max-time against a held socket the boot has not begun to
  # accept on, so the bound is read from SECONDS, not counted in attempts. Once a minute the wait
  # prints the newest line of the server's log, so the Job's own log shows where a long boot is.
  started=$SECONDS
  deadline=$((started + start_bound))
  report=$((started + 60))
  until curl -fsS --max-time 2 "$url/healthz" >/dev/null 2>&1; do
    kill -0 "$server_pid" 2>/dev/null || fail "the $side server exited; $server_log holds its log"
    ((SECONDS < deadline)) || fail "the $side server did not answer /healthz within $start_bound s"
    if ((SECONDS >= report)); then
      printf 'excerpt-writes: %s s without /healthz from the %s server; its newest log line: %s\n' \
        "$((SECONDS - started))" "$side" "$(tail -n 1 "$server_log" | cut -c1-300)"
      report=$((SECONDS + 60))
    fi
    sleep 1
  done
  printf 'excerpt-writes: the %s server serves %s (pid %s, log %s)\n' "$side" "$url" "$server_pid" "$server_log"
}

# end_server sends the running server SIGTERM and waits for it, at most stop_bound seconds, and
# kills it with SIGKILL past that bound. It sets server_status to the server's exit status and
# answers 1 where it had to kill the server, 0 otherwise; it fails nothing itself, so the exit trap
# can call it too.
end_server() {
  local pid=$server_pid waited=0
  server_pid=''
  server_status=0
  kill -TERM "$pid" 2>/dev/null || true
  while kill -0 "$pid" 2>/dev/null; do
    if ((waited >= stop_bound)); then
      kill -KILL "$pid" 2>/dev/null || true
      wait "$pid" 2>/dev/null || true
      return 1
    fi
    sleep 1
    waited=$((waited + 1))
  done
  wait "$pid" || server_status=$?
}

# stop_server stops the running server (end_server) and fails the run where it had not exited
# stop_bound seconds after its SIGTERM.
stop_server() {
  end_server || fail "the $server_side server had not exited $stop_bound s after its SIGTERM; $server_log holds its log"
  printf 'excerpt-writes: the %s server stopped, exit status %s\n' "$server_side" "$server_status"
}

# upload_code sends the upload body in payload to key's artifacts as the person, writes the answer
# to answer, and prints the HTTP code, 000 where curl failed.
upload_code() {
  local key=$1 payload=$2 answer=$3 code
  code="$(curl -sS -o "$answer" -w '%{http_code}' --max-time 600 -X POST \
    -H "X-Dispatch-User: $person" -H 'Content-Type: application/json' \
    --data-binary "@$payload" "$url/api/v1/issues/$key/artifacts")" || code=000
  printf '%s' "$code"
}

# post_document sends one upload's JSON body to the issue's artifacts as the person, writes the
# answer to a file and fails unless it is 2xx.
post_document() {
  local payload=$1 answer=$2 code
  code="$(upload_code "$issue" "$payload" "$answer")"
  [[ "$code" == 2?? ]] || fail "POST /api/v1/issues/$issue/artifacts answered $code: $(cat "$answer" 2>/dev/null)"
}

# document_token is the token of the document's latest version, which the next upload names as
# its precondition.
document_token() {
  local token
  token="$(curl -fsS --max-time 60 -H "X-Dispatch-User: $person" \
    "$url/api/v1/issues/$issue/artifacts/$document_slug/text" | jq -r '.token // empty')"
  [[ -n "$token" ]] || fail "GET /api/v1/issues/$issue/artifacts/$document_slug/text answered no token"
  printf '%s' "$token"
}

# document_text is the document's markdown at version: a heading, the paragraph that cites
# nothing (edited from version 2 on), one paragraph per issue key, each citing it (the first
# edited from version 3 on), and a list of list_items items, none but under --large.
document_text() {
  local version=$1 index=0 key
  printf '# Excerpt writes on the %s server\n\n' "$server_side"
  if ((version >= 2)); then
    printf 'This paragraph cites nothing, and version 2 edited it.\n\n'
  else
    printf 'This paragraph cites nothing.\n\n'
  fi
  for key in "${issue_keys[@]}"; do
    index=$((index + 1))
    if ((index == 1 && version >= 3)); then
      printf 'Paragraph %d, which version 3 edited, cites dispatch://%s.\n\n' "$index" "$key"
    else
      printf 'Paragraph %d cites dispatch://%s.\n\n' "$index" "$key"
    fi
  done
  for ((index = 1; index <= list_items; index++)); do
    printf -- '- item %d\n' "$index"
  done
}

# mention_xmins writes each of the document's mention rows of refs, its target and its xmin, in
# byte order, which comm reads.
mention_xmins() {
  sql "select r.to_kind || '/' || r.to_id || ' ' || r.xmin::text from refs r
    where r.from_kind = 'artifact' and r.from_id = '$document_id'" | LC_ALL=C sort >"$1"
}

# table_present prints 1 where the measured database holds the table public.<name>, 0 where it
# does not.
table_present() {
  local present
  present="$(sql "select to_regclass('public.$1') is not null")"
  case $present in
    t) printf '1\n' ;;
    f) printf '0\n' ;;
    *) fail "to_regclass('public.$1') answered '$present'" ;;
  esac
}

# column_present prints 1 where the measured database's table public.<table> has the column
# <column>, 0 where it does not.
column_present() {
  local present
  present="$(sql "select count(*) from information_schema.columns
    where table_schema = 'public' and table_name = '$1' and column_name = '$2'")"
  case $present in
    1) printf '1\n' ;;
    0) printf '0\n' ;;
    *) fail "information_schema.columns answered '$present' for $1.$2" ;;
  esac
}

# fleet_check fails, where server_processes has excerpts_owed_by_document, if a live server
# process (heartbeat within 15 s, processes.LiveWindow) registers other than true there: a build
# that reads the excerpts a document owes from each refs row alone, beside which a version too
# large to cut also sets every mention row null (processes.ExcerptsOwedByRow), as a roll does.
fleet_check() {
  local live
  if ((by_row_column == 0)); then
    return 0
  fi
  live="$(sql "select count(*) from server_processes
    where excerpts_owed_by_document is not true and heartbeat_at > now() - make_interval(secs => 15)")"
  [[ "$live" =~ ^[0-9]+$ ]] || fail "server_processes answered '$live' live processes that owe excerpts by row"
  ((live == 0)) || fail "$live live server processes register excerpts_owed_by_document other than true, so the $server_side server would also set every mention row null"
}

# deferral_line prints the line of the server's log in which the write of version (its argument)
# of the document left its blocks to the block-index reconciliation, and answers 1 where the log
# holds none.
deferral_line() {
  grep -m 1 -E "it holds more blocks than a write indexes in its own request\".* artifact=$document_id version=$1 blocks=[0-9]+" "$server_log"
}

# drain_state prints on one line what the document still owes its drains: its block index's
# version (document_block_versions.version, null while owed, none with no row), whether its store
# mark (store_owed_at) is set, its mention rows with a null excerpt_version, its refs_forms_owed
# rows, its reference_excerpt_owed rows above its freshness, and its freshness
# (reference_excerpt_freshness); absent for a table the schema does not hold.
drain_state() {
  local forms="'absent'" owed="'absent'" freshness="'absent'"
  if ((forms_table)); then
    forms="(select count(*) from refs_forms_owed where kind = 'artifact' and id = '$document_id'::uuid)::text"
  fi
  if ((owed_table)); then
    owed="(select count(*) from reference_excerpt_owed o where o.artifact_id = '$document_id'::uuid
      and o.version > coalesce((select f.version from reference_excerpt_freshness f where f.artifact_id = o.artifact_id), 0))::text"
  fi
  if ((freshness_table)); then
    freshness="coalesce((select version::text from reference_excerpt_freshness where artifact_id = '$document_id'::uuid), 'none')"
  fi
  sql "select coalesce((select coalesce(version::text, 'null') from document_block_versions where artifact_id = '$document_id'::uuid), 'none')
    || ' ' || coalesce((select (store_owed_at is not null)::text from document_block_versions where artifact_id = '$document_id'::uuid), 'none')
    || ' ' || (select count(*) from refs where from_kind = 'artifact' and from_id = '$document_id' and excerpt_version is null)::text
    || ' ' || $forms || ' ' || $owed || ' ' || $freshness"
}

# drain waits until the drains of the document's version (its argument) have recorded it
# (drain_state): the block index at that version with no store mark, and nothing owed. It fails
# once drain_bound seconds of wall time have passed, and prints what is still owed once a minute.
drain() {
  local version=$1 state block store nulls forms owed freshness started=$SECONDS deadline report
  step "measure $server_side: wait for the drains of version $version of $document_name"
  deadline=$((started + drain_bound))
  report=$((started + 60))
  while :; do
    state="$(drain_state)"
    read -r block store nulls forms owed freshness <<<"$state"
    [[ "$nulls" =~ ^[0-9]+$ && -n "$freshness" ]] || fail "the drain state of $document_id reads '$state'"
    if [[ "$block" == "$version" && "$store" == false && "$nulls" == 0 && "$forms" =~ ^(0|absent)$ &&
      "$owed" =~ ^(0|absent)$ ]]; then
      break
    fi
    kill -0 "$server_pid" 2>/dev/null || fail "the $server_side server exited; $server_log holds its log"
    ((SECONDS < deadline)) ||
      fail "version $version of $document_name was not drained within $drain_bound s: block index at $block, store mark $store, $nulls mention rows owed, forms rows $forms, owed rows above the freshness $owed, freshness $freshness"
    if ((SECONDS >= report)); then
      printf 'excerpt-writes: %s s into the drains of version %s: block index at %s, store mark %s, %s mention rows owed, forms rows %s, owed rows above the freshness %s, freshness %s\n' \
        "$((SECONDS - started))" "$version" "$block" "$store" "$nulls" "$forms" "$owed" "$freshness"
      report=$((SECONDS + 60))
    fi
    sleep "$poll_seconds"
  done
  printf 'excerpt-writes: version %s of %s drained within %s s: block index at %s, forms rows %s, owed rows above the freshness %s, freshness %s\n' \
    "$version" "$document_name" "$((SECONDS - started))" "$block" "$forms" "$owed" "$freshness"
}

# report_marking prints the server's first marking line where its log holds one, and says so where
# it holds none.
report_marking() {
  local marking
  if marking="$(grep -m 1 -E 'dispatch: (marked stale reference excerpts owed|checked stale reference excerpts)' "$server_log")"; then
    printf 'excerpt-writes: the %s server marked: %s\n' "$server_side" "$marking"
  else
    printf 'excerpt-writes: the %s server logged no marking line by the end of its boot\n' "$server_side"
  fi
}

# write_version writes version of the document over the API and prints its result line.
write_version() {
  local version=$1 commit=$2 dir=$3 token at number rendered written counters line
  local upd hot dead upd_after hot_after dead_after
  step "measure $server_side: write version $version of $document_name"
  token="$(document_token)"
  document_text "$version" >"$dir/v$version.md"
  jq -n --arg name "$document_name" --rawfile content "$dir/v$version.md" --arg token "$token" \
    '{name: $name, content: $content, precondition: {document: $token}}' >"$dir/v$version.json"
  if ((large)); then
    fleet_check
  fi
  mention_xmins "$dir/v$version.before"
  # Each reading is taken into a variable first: a failed read inside a here-string would leave
  # read its empty answer and no error to stop on.
  counters="$(refs_counters)"
  read -r upd hot dead <<<"$counters"
  at="$(date -u +%Y-%m-%dT%H:%M:%SZ)"
  post_document "$dir/v$version.json" "$dir/v$version.answer"
  number="$(jq -r '.version.number // empty' "$dir/v$version.answer")"
  if ! [[ "$number" =~ ^[0-9]+$ ]] || ((number <= document_version)); then
    fail "the write of version $version answered version '$number', not one above $document_version: $(cat "$dir/v$version.answer")"
  fi
  if ((large)); then
    line="$(deferral_line "$number")" ||
      fail "the $server_side server's log holds no line saying version $number of $document_id left its blocks to the block-index reconciliation; $server_log holds its log"
    printf 'excerpt-writes: version %s left its blocks to the block-index reconciliation: %s\n' "$number" "$line"
  else
    rendered="$(sql "select coalesce(version, 0) from document_block_versions where artifact_id = '$document_id'")"
    [[ "$rendered" == "$number" ]] ||
      fail "version $number was not rendered in its request: document_block_versions.version of $document_id reads '$rendered' once the write answered"
  fi
  document_version=$number
  if ((large)); then
    drain "$number"
  fi
  settle "after version $number on the $server_side server"
  counters="$(refs_counters)"
  read -r upd_after hot_after dead_after <<<"$counters"
  mention_xmins "$dir/v$version.after"
  written="$(LC_ALL=C comm -13 "$dir/v$version.before" "$dir/v$version.after" | wc -l)"
  printf '%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\n' "$result_side" "$commit" "$at" "$number" "$((written))" \
    "$((upd_after - upd))" "$((hot_after - hot))" "$((dead_after - dead))" >>"$results"
  printf 'excerpt-writes: result\t%s\n' "$(tail -n 1 "$results")"
}

# measure creates the side's document on the running server and measures its versions 2 and 3:
# under --large the document of 2,053 blocks, each version's readings across its drains, and the
# side named <side>-large.
measure() {
  local side=$1 commit=$2 dir="$scratch/measure-$1" keys mentions line
  mkdir -p "$dir"
  step "measure $side: read 50 issue keys"
  keys="$(sql "select key from issues where key <> '$issue' order by key limit 50")"
  mapfile -t issue_keys <<<"$keys"
  ((${#issue_keys[@]} == 50)) || fail "the database holds ${#issue_keys[@]} issues besides $issue, not 50"
  document_name="excerpt-writes-$side.md"
  result_side=$side
  if ((large)); then
    document_name="excerpt-writes-large-$side.md"
    result_side="$side-large"
    forms_table="$(table_present refs_forms_owed)"
    owed_table="$(table_present reference_excerpt_owed)"
    freshness_table="$(table_present reference_excerpt_freshness)"
    by_row_column="$(column_present server_processes excerpts_owed_by_document)"
    printf 'excerpt-writes: the %s schema holds (1) or lacks (0): refs_forms_owed %s, reference_excerpt_owed %s, reference_excerpt_freshness %s, server_processes.excerpts_owed_by_document %s\n' \
      "$side" "$forms_table" "$owed_table" "$freshness_table" "$by_row_column"
  fi
  step "measure $side: create $document_name on $issue through the API as $person"
  document_text 1 >"$dir/v1.md"
  jq -n --arg name "$document_name" --rawfile content "$dir/v1.md" '{name: $name, content: $content}' >"$dir/v1.json"
  post_document "$dir/v1.json" "$dir/v1.answer"
  document_id="$(jq -r '.artifact.id // empty' "$dir/v1.answer")"
  document_slug="$(jq -r '.artifact.slug // empty' "$dir/v1.answer")"
  document_version="$(jq -r '.version.number // empty' "$dir/v1.answer")"
  [[ "$document_id" =~ ^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$ && -n "$document_slug" &&
    "$document_version" =~ ^[0-9]+$ ]] || fail "the create answered no document id, slug and version: $(cat "$dir/v1.answer")"
  printf 'excerpt-writes: %s is document %s (slug %s) at version %s\n' "$document_name" "$document_id" "$document_slug" "$document_version"
  if ((large)); then
    if line="$(deferral_line "$document_version")"; then
      printf 'excerpt-writes: version %s left its blocks to the block-index reconciliation: %s\n' "$document_version" "$line"
    else
      printf 'excerpt-writes: the create of version %s logged no deferral of its blocks\n' "$document_version"
    fi
    drain "$document_version"
  fi
  settle "after $document_name was created on the $side server"
  mentions="$(sql "select count(*) from refs where from_kind = 'artifact' and from_id = '$document_id'")"
  ((mentions == 50)) || fail "$document_name holds $mentions mention rows of refs, not its 50"
  write_version 2 "$commit" "$dir"
  write_version 3 "$commit" "$dir"
}

# answer_head prints the first 300 bytes of a file, tabs and line ends as spaces, so a failure's
# record stays one line, and nothing where the file is missing.
answer_head() {
  head -c 300 "$1" 2>/dev/null | tr '\t\r\n' '   ' || true
}

# The day of versions' state: the documents its running phase writes (day_list), each its id, issue
# key, slug and name, tab-separated, the name JSON-encoded so that no character of it can break the
# split; the directory of its files; the requests running, each pid's version number; the place in
# day_list of each version's document; the number of the last version started; and the running
# phase's places written to, versions written, failures, count of failures by HTTP code and the
# code the answer named, and file of failures.
day_list=()
day_dir="$scratch/day-of-versions"
declare -A day_running=()
day_document_of=()
day_sequence=0
phase_written_to=()
phase_written=0
phase_failures=0
declare -A phase_failure_codes=()
phase_failures_file=''

# day_failed records the failure of the version whose files start with base: its HTTP code, the
# code its answer names (.code, `-` where it names none), and the document, what failed and the
# head of its answer, or of the step's own error output where curl answered no code (000).
day_failed() {
  local base=$1 where=$2 what=$3 code=$4 answer=$5 named
  named="$(jq -r '.code | strings' "$answer" 2>/dev/null)" || named=''
  [[ "$code" != 000 ]] || answer="$base.err"
  printf 'failed\t%s\t%s\t%s: %s: %s\n' "$code" "${named:--}" "$where" "$what" "$(answer_head "$answer")" >"$base.result"
}

# day_post sends the upload body in <base>.json to the issue key's artifacts as the person, and
# leaves one line in <base>.result: `written` and the document where the answer is 2xx and names a
# version number, or `failed` and what failed (day_failed).
day_post() {
  local base=$1 where=$2 key=$3 code number
  code="$(upload_code "$key" "$base.json" "$base.answer" 2>"$base.err")"
  if [[ "$code" != 2?? ]]; then
    day_failed "$base" "$where" "POST /api/v1/issues/$key/artifacts failed" "$code" "$base.answer"
    return 0
  fi
  number="$(jq -r '.version.number // empty' "$base.answer" 2>/dev/null)" || number=''
  if ! [[ "$number" =~ ^[0-9]+$ ]]; then
    day_failed "$base" "$where" "POST /api/v1/issues/$key/artifacts answered no version number" "$code" "$base.answer"
    return 0
  fi
  printf 'written\t%s\n' "$where" >"$base.result"
}

# day_settle writes version sequence, the settling version of the document its second argument, an
# entry of day_list, names, as the person. A seeded document has no live document state, so its
# text route answers no token, and its first rendered version gives its blocks new ids and so
# rewrites each of its mention rows once, which no version of a production document does; this
# version takes that rewrite, so that the day's versions write what a production document's
# versions write. It is the document's latest stored markdown (artifact_versions) with a last
# paragraph that cites nothing appended, since an upload of the same text changes nothing and takes
# another path, sent under the document's name with no precondition. It leaves its line in
# <sequence>.result under day_dir (day_post, day_failed), and runs in the background, so it fails
# nothing itself.
day_settle() {
  local sequence=$1 base="$day_dir/$1" id key slug name where
  IFS=$'\t' read -r id key slug name <<<"$2"
  where="$key/$slug"
  if ! sql "select to_json(markdown)::text from artifact_versions where artifact_id = '$id'
    order by number desc limit 1" >"$base.markdown" 2>"$base.err"; then
    day_failed "$base" "$where" "the read of its latest stored markdown failed" - "$base.err"
    return 0
  fi
  if ! jq -n --argjson name "$name" --slurpfile markdown "$base.markdown" \
    --arg paragraph $'\n\nA paragraph that cites nothing, written to settle the document before the day of versions.\n' \
    'if ($markdown[0] | type) == "string" then {name: $name, content: ($markdown[0] + $paragraph)}
     else error("its latest stored version holds no markdown") end' >"$base.json" 2>"$base.err"; then
    day_failed "$base" "$where" "jq made no version of its latest stored markdown" - "$base.err"
    return 0
  fi
  day_post "$base" "$where" "$key"
}

# day_version writes version sequence of the day to the document its second argument, an entry of
# day_list, names, as the person: it reads the document's markdown and token, appends a numbered
# last paragraph that cites nothing, so the version changes no excerpt, and sends it under the
# document's name with that token as its precondition, as write_version does. It leaves its line in
# <sequence>.result under day_dir (day_post, day_failed), and runs in the background, so it fails
# nothing itself.
day_version() {
  local sequence=$1 base="$day_dir/$1" key slug name where code paragraph
  IFS=$'\t' read -r _ key slug name <<<"$2"
  where="$key/$slug"
  code="$(curl -sS -o "$base.text" -w '%{http_code}' --max-time 60 -H "X-Dispatch-User: $person" \
    "$url/api/v1/issues/$key/artifacts/$slug/text" 2>"$base.err")" || code=000
  if [[ "$code" != 2?? ]]; then
    day_failed "$base" "$where" "GET /api/v1/issues/$key/artifacts/$slug/text failed" "$code" "$base.text"
    return 0
  fi
  if ! jq -e '(.token | type) == "string" and (.token | length) > 0 and (.markdown | type) == "string"' \
    "$base.text" >/dev/null 2>&1; then
    day_failed "$base" "$where" "GET /api/v1/issues/$key/artifacts/$slug/text answered no token" "$code" "$base.text"
    return 0
  fi
  printf -v paragraph '\n\nA paragraph that cites nothing, written by the day of versions as its version %d.\n' "$sequence"
  if ! jq --argjson name "$name" --arg paragraph "$paragraph" \
    '{name: $name, content: (.markdown + $paragraph), precondition: {document: .token}}' \
    "$base.text" >"$base.json" 2>"$base.err"; then
    day_failed "$base" "$where" "jq made no version of the text's answer" - "$base.err"
    return 0
  fi
  day_post "$base" "$where" "$key"
}

# day_harvest waits for one of the running requests to end and counts what it left: a version
# written, and its document's place in day_list, or a failure, counted by its HTTP code and the
# code its answer named and appended to phase_failures_file. A written version's files go; a
# failure's stay for its reader.
day_harvest() {
  local finished='' sequence place outcome='' code='' named='' detail='' key
  wait -n -p finished "${!day_running[@]}" || true
  [[ -n "$finished" && -n "${day_running[$finished]:-}" ]] ||
    fail "the day of versions waited for its running requests and none of them ended"
  sequence=${day_running[$finished]}
  unset "day_running[$finished]"
  place=${day_document_of[sequence]}
  if [[ -f "$day_dir/$sequence.result" ]]; then
    IFS=$'\t' read -r outcome code named detail <"$day_dir/$sequence.result" || true
  fi
  if [[ "$outcome" == written ]]; then
    phase_written=$((phase_written + 1))
    phase_written_to[place]=1
    rm -f "$day_dir/$sequence".{markdown,text,json,answer,err,result}
    return 0
  fi
  if [[ "$outcome" != failed ]]; then
    code='-' named='-' detail='its request left no result'
  fi
  key="HTTP $code, code $named"
  phase_failures=$((phase_failures + 1))
  phase_failure_codes["$key"]=$((${phase_failure_codes["$key"]:-0} + 1))
  printf 'version %s, %s: %s\n' "$sequence" "$key" "$detail" >>"$phase_failures_file"
}

# day_phase runs one phase of the day of versions, named what, its failures listed in
# day_dir/failures-<id>: worker (day_settle or day_version) writes one version to each document of
# day_list in turn, day_jobs at once, one round over the list at a time, until versions are
# written, or after one round where rounds is once, or once more than allowed requests have failed.
# It prints the phase's line and, where a request failed, the count of failures by HTTP code and
# the code the answer named and the first five failures, and fails the run where more than allowed
# requests failed.
day_phase() {
  local id=$1 what=$2 worker=$3 versions=$4 rounds=$5 allowed=$6 count=${#day_list[@]}
  local index started elapsed rate key
  ((count > 0)) || fail "the $what has no document to write"
  phase_written_to=()
  phase_written=0
  phase_failures=0
  phase_failure_codes=()
  phase_failures_file="$day_dir/failures-$id"
  : >"$phase_failures_file"
  step "$what: write $versions versions to $count documents through the $server_side server's API as $person, $day_jobs requests at once"
  started=$SECONDS
  while ((phase_written < versions && phase_failures <= allowed)); do
    for ((index = 0; index < count; index++)); do
      # A request starts only while a slot is free and the versions written and running fall short
      # of versions, so the phase writes no more versions than it is set to.
      while ((${#day_running[@]} >= day_jobs || (${#day_running[@]} > 0 && phase_written + ${#day_running[@]} >= versions))); do
        day_harvest
      done
      ((phase_written < versions && phase_failures <= allowed)) || break
      day_sequence=$((day_sequence + 1))
      day_document_of[day_sequence]=$index
      "$worker" "$day_sequence" "${day_list[index]}" &
      day_running[$!]=$day_sequence
    done
    # A round ends once its last request has, so no request of the next round writes a document a
    # request of this one still writes.
    while ((${#day_running[@]} > 0)); do
      day_harvest
    done
    [[ "$rounds" != once ]] || break
  done
  elapsed=$((SECONDS - started))
  # Hundredths of a version a second, over at least one second so the rate divides by no zero.
  rate=$((phase_written * 100 / (elapsed > 0 ? elapsed : 1)))
  printf 'excerpt-writes: the %s wrote %s versions with %s failures to %s distinct documents in %s s of wall time, %d.%02d versions a second\n' \
    "$what" "$phase_written" "$phase_failures" "${#phase_written_to[@]}" "$elapsed" "$((rate / 100))" "$((rate % 100))"
  if ((phase_failures > 0)); then
    printf 'excerpt-writes: the failures of the %s by HTTP code and the code the answer named:\n' "$what"
    for key in "${!phase_failure_codes[@]}"; do
      printf 'excerpt-writes:   %s: %s\n' "$key" "${phase_failure_codes[$key]}"
    done | LC_ALL=C sort
    printf 'excerpt-writes: the first five failures of the %s:\n' "$what"
    head -n 5 "$phase_failures_file"
  fi
  ((phase_failures <= allowed)) ||
    fail "the $what failed $phase_failures requests, more than the $allowed it allows; $phase_failures_file holds every failure"
}

# day_of_versions settles the day's documents and then writes the day of versions to those it
# settled, through the running server's API (the header says which documents and why), and waits
# for refs' counters to hold still.
day_of_versions() {
  local documents settled=() index
  mkdir -p "$day_dir"
  step "day of versions: read the documents it writes"
  # The first day_versions documents in id order of those a version of this step can write in its
  # own request, each holding a mention row of refs, which the day is about. A project document has
  # no issue to upload to, and a closed issue refuses an upload (409 ISSUE_CLOSED). The settling
  # upload removes an open decision block of the document, which is refused (400 INVALID_ASK_BLOCK),
  # and gives a seeded document's blocks new ids, so an ask or a comment anchored in one names a
  # block that is no longer found (404 NOT_FOUND). Each version this step writes adds one paragraph,
  # one block, so fewer than 1,900 blocks keeps every version of a document well under the 2,000
  # above which a write leaves its blocks and excerpts to the reconciliation.
  documents="$(sql "select a.id::text || E'\t' || a.issue_key || E'\t' || a.slug || E'\t' || to_json(a.name)::text
    from artifacts a
    where a.kind = 'doc' and a.issue_key is not null
      and exists (select 1 from issues i where i.key = a.issue_key and i.closed_at is null)
      and a.name not in ('excerpt-writes-base.md', 'excerpt-writes-head.md')
      and exists (select 1 from refs r where r.from_kind = 'artifact' and r.from_id = a.id::text)
      and (select count(*) from document_blocks b where b.artifact_id = a.id) < 1900
      and not exists (select 1 from asks k where k.block_artifact_id = a.id)
      and not exists (select 1 from asks k where k.anchor->>'artifact_id' = a.id::text)
      and not exists (select 1 from comments c where c.anchor->>'artifact_id' = a.id::text)
    order by a.id limit $day_versions")"
  [[ -n "$documents" ]] || fail "no document passes the day of versions' selection"
  mapfile -t day_list <<<"$documents"
  # A document whose settling version fails is left out of the day rather than failing the run,
  # which has spent the seed's hour by now: every one of them may fail, and the run fails only where
  # none settled.
  day_phase settle "settling of the day's documents" day_settle "${#day_list[@]}" once "${#day_list[@]}"
  for ((index = 0; index < ${#day_list[@]}; index++)); do
    [[ -z "${phase_written_to[index]:-}" ]] || settled+=("${day_list[index]}")
  done
  ((${#settled[@]} > 0)) || fail "the settling of the day's documents settled none of them"
  day_list=("${settled[@]}")
  day_phase day "day of versions" day_version "$day_versions" until_written "$((day_versions / 100))"
  settle "after the day of versions on the $server_side server"
}

# plans runs TestExcerptStatementPlans from the head tree on the database, its output to a file
# and to the log, and fails unless it passed and printed a row of the side the schema holds.
plans() {
  local side=$1 output="$scratch/plans-$1.log" status
  step "run TestExcerptStatementPlans from the head tree on the database, the $side side"
  # The test's own status, read from PIPESTATUS: tee's would say only that the file was written.
  set +e
  (cd "$head_tree/packages/envoy" && DISPATCH_BENCH_DATABASE_URL="$database_url" \
    go test -count=1 -v -timeout 2h -run '^TestExcerptStatementPlans$' ./internal/dispatch/refs/) 2>&1 | tee "$output"
  status=${PIPESTATUS[0]}
  set -e
  ((status == 0)) || fail "TestExcerptStatementPlans failed (status $status); $output holds its output"
  grep -q "reference excerpts: .*: the $side text, " "$output" ||
    fail "TestExcerptStatementPlans printed no row of the $side side; $output holds its output"
}

# 4. The base side.
step "start the base server"
start_server base
settle "after the base server's boot"
if ((large)); then
  report_marking
fi
measure base "$base_sha"
step "stop the base server"
stop_server
if ((large)); then
  printf 'excerpt-writes: --large runs no TestExcerptStatementPlans\n'
else
  plans before
fi

# 5. The head side.
step "start the head server, which migrates the database"
start_server head
if ((large)); then
  printf 'excerpt-writes: --large waits for no marking line: the seed records the freshness of every document it writes, so a first marking may find none to log\n'
else
  step "wait for the head server's first marking of stale excerpts"
  deadline=$((SECONDS + mark_bound))
  until marking="$(grep -m 1 -E 'dispatch: (marked stale reference excerpts owed|checked stale reference excerpts)' "$server_log")"; do
    kill -0 "$server_pid" 2>/dev/null || fail "the head server exited; $server_log holds its log"
    ((SECONDS < deadline)) || fail "the head server's log carried no marking line within $mark_bound s"
    sleep "$poll_seconds"
  done
  printf 'excerpt-writes: the head server marked: %s\n' "$marking"
fi
settle "after the head server's boot"
if ((large)); then
  report_marking
fi
measure head "$head_sha"
if ((large)); then
  printf 'excerpt-writes: --large writes no day of versions: it runs no TestExcerptStatementPlans, whose after side the day is for\n'
else
  day_of_versions
fi
step "stop the head server"
stop_server
if ((large)); then
  printf 'excerpt-writes: --large runs no analyze and no TestExcerptStatementPlans\n'
else
  step "analyze refs and artifact_versions"
  # Production's autovacuum keeps the planner's statistics of refs and artifact_versions, which the
  # day of versions moved; the Job turns autovacuum off only so that the counters of the earlier
  # measurement stay exact, so the after side's plans are read under statistics taken here.
  sql 'analyze refs, artifact_versions'
  plans after
fi

step "done"
