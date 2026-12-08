#!/usr/bin/env bash
# merge-group-cancels is the decision half of the merge queue's two cancel acts, and performs
# neither: given the repository's ci.yaml runs and the facts of one act, it says which runs must be
# cancelled. The step that cancels (.github/scripts/cancel-started-act.sh) acts on its lines; this
# script makes no GitHub call, and reads every fact from its environment, so a test drives it from
# fixtures with no network. It has two modes, one per act.
#
# The started mode, RUN_ID and HEAD_BRANCH set, for ci.yaml's cancel-started job. What there is
# to cancel: the queue builds a newer group for a pull request when it rebuilds after a change
# below it, and the older group then tests a tree that will not land while its ci.yaml
# merge-group run, which nothing cancels, runs to the end. That runner time is what the act takes
# back. A group that can no longer merge because the group below it failed is the queue's own to
# rebuild, and
# .github/ci-notes/ci.md#the-merge-queues-cancel-act-mains-queue-builds-each-group-on-top says so.
#
# The removal mode, REMOVED_REF set, for .github/workflows/merge-group-removed.yaml, which runs
# when a gh-readonly-queue branch is deleted. The queue keeps a group's branch at the group's head
# while the group is in the queue and deletes it when the group leaves, merged or removed (a
# failing check, a conflict, a person's dequeue). What there is to cancel: a removed group's
# ci.yaml run tests a tree that will not land, and nothing else ends it.
#
# A replacement run is a workflow_dispatch run of ci.yaml that runs one job of a merge-group run
# again, on that run's own branch and head. It tests the tree the run it
# names tests, so both modes judge it as they judge a merge-group run: what cancels that run
# cancels it too. A workflow_dispatch run of RUNS is a replacement only when all four hold:
#   * its actor is github-actions[bot], the account of a dispatch that a verdict job's
#     GITHUB_TOKEN makes;
#   * its whole displayTitle matches
#       ^CI replacement: run ([0-9]+), work ([a-z0-9_-]+), attempt ([12]), head ([0-9a-f]{40})$
#     where `$` is the title's end, so a title that ends in a newline does not match;
#   * the title's head is the run's own headSha;
#   * the run the title names is a merge-group run of RUNS on the replacement's own headBranch, at
#     the replacement's own headSha.
# Every other workflow_dispatch run, and a run of any other event, is kept, with a line on stderr
# that says why. A run with no event is a merge-group run: both acts of cancel-started-act.sh list
# merge-group runs alone and give no event, so this rule changes nothing either act decides.
#
# Its inputs, from the step's env. The started mode:
#   RUN_ID       the asking run's databaseId.
#   HEAD_BRANCH  the asking run's head branch, a gh-readonly-queue name:
#                `gh-readonly-queue/<base>/pr-<pull request number>-<parent sha>`, which is where
#                the pull request this group tests is read from.
#   RUNS         a JSON array of this repository's ci.yaml runs, each
#                {"databaseId": <n>, "headBranch": "…", "status":
#                "queued|in_progress|completed", "createdAt": "<RFC3339>"}, in any order. Only
#                `completed` counts as completed: every other status GitHub gives a run (queued,
#                in_progress, waiting, requested, pending) is a run still holding or waiting for
#                runners. A run may carry "event": with none, or with "merge_group", it is a
#                merge-group run; a "workflow_dispatch" run also carries "headSha", "displayTitle"
#                and "actor" (the REST answer's actor.login, which `gh run list --json` does not
#                give), and one without them is no replacement, so it is kept. A run whose "event"
#                is no string is refused. The started act lists merge-group runs alone:
#                  gh run list --repo "$GITHUB_REPOSITORY" --workflow ci.yaml --event merge_group \
#                    --json databaseId,headBranch,status,createdAt
# The removal mode:
#   REMOVED_REF  the deleted branch as the delete event names it, with no refs/heads/: a
#                gh-readonly-queue/<base>/pr-<n>-<parent sha> name. Set beside RUN_ID or
#                HEAD_BRANCH it is refused, naming both: the two modes are one or the other.
#   RUNS         as above, each run also carrying "headSha": "<sha>". From:
#                  gh run list --repo "$GITHUB_REPOSITORY" --workflow ci.yaml --event merge_group \
#                    --branch "$REMOVED_REF" --json databaseId,headBranch,headSha,status,createdAt
#   READ_FIRST, READ_SECOND
#                two outputs of `git ls-remote <remote> refs/heads/<REMOVED_REF> refs/heads/<base>`,
#                taken seconds apart: `<sha>\t<ref>` lines. Each must be set; an empty one is a read
#                that listed nothing.
#   MERGED       optional: the head SHAs of RUNS that <base> contains, space-separated.
#   REMOVED_HEAD optional: the removed group's head, a commit sha of 40 hex digits, refused as
#                anything else. The destroyed event of GitHub's merge_group webhook names it; the
#                delete event does not, so the removal act sets none.
#   REASON       optional: the destroyed event's reason, which GitHub gives as `dequeued`,
#                `invalidated` or `merged`. The delete event gives none, so the removal act sets
#                none.
#
# The started mode's act: it cancels every run of RUNS of the same pull request that has not
# completed and was created before this run (createdAt strictly earlier, the asking run excluded),
# each replacement of such a run among them. A replacement is judged as a merge-group run, so one
# created at or after the asking run is kept, and the removal of its group cancels it instead.
# The order is createdAt's, then databaseId's, never the order the runs started in — a run
# created earlier can start later, and the newer group is still the one that will land. It
# cancels nothing at all when RUNS does not hold the asking run: GitHub's run list lags seconds
# behind a run that has just started, and this act runs in that run's first job, so the list it
# was given can hold a group of the same pull request created after this one while this one is
# still missing. Without this run's own createdAt no listed group can be shown to be the older
# one, and dating this run `now` would make a newer group — the group that will land — look older
# and cancel it. The cost is that one lagging start reclaims no runner, and only a later group of
# that pull request reclaims those older groups: its own start cancels every group of it created
# before itself.
#
# The removal mode's act: it judges only the runs of RUNS whose headBranch is REMOVED_REF, each
# replacement as a merge-group run, and cancels one only on a confirmed ref change: the run has not
# completed, its headSha is REMOVED_HEAD where that is set, its headSha is not in MERGED, and in
# both reads the branch is absent or names a commit other than that headSha. A run at another head
# than REMOVED_HEAD is another head of the branch: a group the queue built under the same name,
# which that group's own removal judges. A merged group's run tested the tree that landed, and its
# ci-ok is what let the merge happen. A branch at the run's head in either read is a group the
# queue still holds, or holds again. A branch at another head in both reads is the group the queue
# built again under the same name: the old group's run is cancelled and the new head's run is
# kept. A read that lists no refs/heads/<base> read nothing a missing branch can be judged by, so
# the mode cancels nothing, prints `UNKNOWN: <READ_FIRST or READ_SECOND> listed no
# refs/heads/<base>` on stderr and exits 3. REASON `merged` is a group that landed: its runs
# tested the tree that landed, so the mode cancels nothing, says so on stderr and exits 0 before
# it judges any read, so it is never UNKNOWN. REASON `dequeued` or `invalidated`, an unset or
# empty REASON and any other word are judged by the rules above alone; another word is named on
# stderr.
#
# It prints one line per run to force-cancel on stdout, in the order the caller must act on
# them: `cancel <run id>`. The reasoning — which run, and why — goes to stderr, so the job log
# holds the decision beside the act. It exits 0 whenever it could decide, 3 for the removal mode's
# UNKNOWN read, and 1 on a bad input, which it names.
#
# Run from anywhere:
#   RUN_ID=... HEAD_BRANCH=... RUNS=... .github/scripts/merge-group-cancels.sh
#   REMOVED_REF=... RUNS=... READ_FIRST=... READ_SECOND=... [MERGED=...] [REMOVED_HEAD=...] \
#     [REASON=...] .github/scripts/merge-group-cancels.sh
#   REMOVED_REF=... .github/scripts/merge-group-cancels.sh base
#   REMOVED_REF=... READ_SECOND=... .github/scripts/merge-group-cancels.sh tip
# `base` prints REMOVED_REF's base branch and refuses a name that is no queue branch; `tip` prints
# the commit READ_SECOND names for that base branch, or nothing. The removal act needs both before
# its decision, and takes them from here, so the act and the decision read a branch name and a ref
# line one way.
# Its tests are in merge-group-cancels.test.sh, which ci.yaml's test job runs: every case of
# .github/merge-group-cancels.cases.json, the table of cases this decision is held to, and the
# cases of its environment.
set -euo pipefail
shopt -s inherit_errexit

fail() {
  echo "::error::$1" >&2
  exit 1
}

queue_branch='^gh-readonly-queue/(.+)/pr-[0-9]+-[0-9a-f]{7,40}$'

ref_tip() {
  local sha ref
  while IFS=$'\t' read -r sha ref; do
    if [ "$ref" = "$2" ]; then
      echo "$sha"
      return
    fi
  done <<<"$1"
}

removed_base() {
  [[ ${REMOVED_REF:-} =~ $queue_branch ]] ||
    fail "REMOVED_REF is not a gh-readonly-queue/<base>/pr-<n>-<parent sha> branch: ${REMOVED_REF:-}"
  echo "${BASH_REMATCH[1]}"
}

check_runs() {
  local rfc3339='^[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}([.][0-9]+)?Z$' bad_times bad_events
  jq -e --argjson head "$2" 'type == "array" and all(.[];
    type == "object"
    and (.databaseId | type) == "number"
    and (.headBranch | type) == "string"
    and (($head | not) or (.headSha | type) == "string")
    and (.status | type) == "string"
    and (.createdAt | type) == "string")' <<<"$RUNS" >/dev/null 2>&1 ||
    fail "RUNS is not a JSON array of runs with $1: $RUNS"
  bad_times=$(jq -r --arg re "$rfc3339" \
    '[.[] | select((.createdAt | test($re)) | not) | "\(.databaseId) \(.createdAt)"] | join(", ")' <<<"$RUNS")
  [ -z "$bad_times" ] || fail "RUNS holds a createdAt that is no RFC3339 UTC time: $bad_times"
  bad_events=$(jq -r '[.[] | select(.event != null and (.event | type) != "string") | "\(.databaseId)"] | join(", ")' <<<"$RUNS")
  [ -z "$bad_events" ] || fail "RUNS holds a run whose event is no string: $bad_events"
}

emit() {
  local kind text
  while IFS=$'\t' read -r kind text; do
    case $kind in
      out) echo "$text" ;;
      log) echo "$text" >&2 ;;
    esac
  done <<<"$1"
}

# The definitions both programs share: which runs are merge-group runs, and which workflow_dispatch
# runs are replacements of them, by the header's four rules.
read -r -d '' runs_program <<'JQ' || true
def merge_group: (.event // "merge_group") == "merge_group";
# `\z` and not `$`, which jq also matches before a newline that ends the title.
def replacement_title:
  [(.displayTitle // "") | capture("^CI replacement: run (?<run>[0-9]+), work (?<work>[a-z0-9_-]+), attempt (?<attempt>[12]), head (?<head>[0-9a-f]{40})\\z")][0];
# kept_why($runs): null for a run the act judges, a merge-group run or a replacement of one, and
# for any other run of $runs why it is kept.
def kept_why($runs):
  . as $run
  | replacement_title as $title
  | if merge_group then null
    elif .event != "workflow_dispatch" then
      "is a \(.event) run, neither a merge-group run nor a replacement of one"
    elif .actor != "github-actions[bot]" then
      "is a workflow_dispatch run by \(.actor // "no account"), not by github-actions[bot], so it is no replacement"
    elif $title == null then
      "is a workflow_dispatch run whose title is no replacement title: \(.displayTitle)"
    elif $title.head != .headSha then
      "is a workflow_dispatch run whose title names head \($title.head), not its own head \(.headSha)"
    elif (any($runs[]; merge_group and .databaseId == ($title.run | tonumber)
                       and .headBranch == $run.headBranch and .headSha == $run.headSha) | not) then
      "is a workflow_dispatch run whose title names run \($title.run), which is no merge-group run of the list on \(.headBranch) at \(.headSha)"
    else null end;
# who: a judged run as a line names it, a replacement with the run it replaces.
def who:
  "run \(.databaseId) (\(.headBranch))"
  + (if merge_group then "" else ", a replacement of run \(replacement_title.run)," end);
JQ

read -r -d '' started_program <<'JQ' || true
def parsed:
  [((. // "") | capture("^gh-readonly-queue/(?<base>.+)/pr-(?<pr>[0-9]+)-(?<parent>[0-9a-f]+)$"))][0];
def ts: sub("[.][0-9]+Z$"; "Z") | fromdateiso8601;

. as $runs
| ([$runs[] | select(.databaseId == $run_id)] | first) as $self
| ($head_branch | parsed) as $me
# Which groups of this pull request are older than this run is a question only this run's own
# createdAt answers, so a list that does not hold the asking run yet cancels nothing: the same
# lag can leave a group created after this run in the list, and standing this run at the time
# of the read would make that newer group — the one that will land — look older.
| (if $self == null then []
   else [$runs[]
         | select(kept_why($runs) == null)
         | select(.databaseId != $run_id and .status != "completed")
         | select((.headBranch | parsed) as $parsed | $parsed != null and $parsed.pr == $me.pr)
         | select((.createdAt | ts) < ($self.createdAt | ts))]
   end)
  | sort_by(.createdAt, .databaseId) as $older
| ($runs[] | kept_why($runs) as $why | select($why != null)
   | ["log", "run \(.databaseId) (\(.headBranch)) \($why): it is kept"]),
  (if $self == null then
     ["log", "the run list does not hold the asking run \($run_id) yet, so no group of pull request \($me.pr) can be shown to be older than this one and none is cancelled: the next merge-group run of this pull request cancels them when it starts"]
   elif ($older | length) == 0 then
     ["log", "no group of pull request \($me.pr) created before this run (\($self.createdAt)) is still going"]
   else empty end),
  ($older[]
   | ["log", "\(who) is a group of pull request \($me.pr) created at \(.createdAt), before this run's \($self.createdAt), and is \(.status), so it tests a tree that will not land: cancel it"],
     ["out", "cancel \(.databaseId)"])
| @tsv
JQ

read -r -d '' removal_program <<'JQ' || true
def at($tip): if $tip == "" then "gone" else "at \($tip)" end;

. as $all
| [$all[] | select(.headBranch == $removed_ref)] | sort_by(.createdAt, .databaseId) as $runs
| if ($runs | length) == 0 then
    ["log", "the run list holds no ci.yaml merge-group run of \($removed_ref), so nothing is cancelled"]
  else
    $runs[]
    | .headSha as $head
    | kept_why($all) as $why
    | if $why != null then
        ["log", "run \(.databaseId) (\(.headBranch)) \($why): it is kept"]
      elif .status == "completed" then
        ["log", "\(who) has completed: nothing to cancel"]
      elif $removed_head != "" and $head != $removed_head then
        ["log", "\(who) tested \($head), another head of the branch than the removed group's \($removed_head): it is another group's run, so it is not cancelled"]
      elif any($merged[]; . == $head) then
        ["log", "\(who) tested \($head), which \($base) contains: the group merged, so its run tested the tree that landed and is not cancelled"]
      elif $head == $first or $head == $second then
        ["log", "\(who) tested \($head), and a read names the branch at that head (first read: \(at($first)), second: \(at($second))): the queue holds that group, so its run is not cancelled"]
      else
        ["log", "\(who) tested \($head) and is \(.status), and neither read names the branch at that head (first read: \(at($first)), second: \(at($second))): the queue removed that group, so its run tests a tree that will not land: cancel it"],
        ["out", "cancel \(.databaseId)"]
      end
  end
| @tsv
JQ

started() {
  local input rows
  for input in RUN_ID HEAD_BRANCH RUNS; do
    [ -n "${!input:-}" ] || fail "merge-group-cancels.sh needs $input in its environment"
  done
  [[ $RUN_ID =~ ^[0-9]+$ ]] || fail "RUN_ID is not a run id: $RUN_ID"
  [[ $HEAD_BRANCH =~ $queue_branch ]] ||
    fail "HEAD_BRANCH is not a gh-readonly-queue/<base>/pr-<n>-<parent sha> branch: $HEAD_BRANCH"
  check_runs 'databaseId, headBranch, status and createdAt' false
  rows=$(jq -r --argjson run_id "$RUN_ID" --arg head_branch "$HEAD_BRANCH" \
    "$runs_program"$'\n'"$started_program" <<<"$RUNS")
  emit "$rows"
}

removal() {
  local input base sha read_name rows
  local -a merged=()
  for input in RUN_ID HEAD_BRANCH; do
    [ -z "${!input:-}" ] ||
      fail "REMOVED_REF and $input are both set: REMOVED_REF selects the removal mode, which takes no $input"
  done
  [ -n "${RUNS:-}" ] || fail "merge-group-cancels.sh needs RUNS in its environment"
  for input in READ_FIRST READ_SECOND; do
    [ -n "${!input+set}" ] || fail "merge-group-cancels.sh needs $input in its environment"
  done
  base=$(removed_base)
  read -ra merged <<<"${MERGED:-}"
  for sha in "${merged[@]}"; do
    [[ $sha =~ ^[0-9a-f]{40}$ ]] || fail "MERGED holds something that is no commit sha: $sha"
  done
  [[ -z ${REMOVED_HEAD:-} || $REMOVED_HEAD =~ ^[0-9a-f]{40}$ ]] ||
    fail "REMOVED_HEAD is not a commit sha: $REMOVED_HEAD"
  check_runs 'databaseId, headBranch, headSha, status and createdAt' true
  # A merged group's runs tested the tree that landed: the reason decides before any read is judged.
  case ${REASON:-} in
    merged)
      echo "REASON is merged: the group of $REMOVED_REF landed, so its runs tested the tree that landed, no read is judged and nothing is cancelled" >&2
      return
      ;;
    '' | dequeued | invalidated) ;;
    *) echo "REASON is $REASON, none of merged, dequeued and invalidated: the runs of $REMOVED_REF are judged by the keep rules alone" >&2 ;;
  esac
  # A read that lists no base branch read nothing: a branch missing from it is not shown gone.
  for read_name in READ_FIRST READ_SECOND; do
    if [ -z "$(ref_tip "${!read_name}" "refs/heads/$base")" ]; then
      echo "UNKNOWN: $read_name listed no refs/heads/$base, so it read nothing a missing branch can be judged by, and nothing is cancelled" >&2
      exit 3
    fi
  done
  rows=$(jq -r --arg removed_ref "$REMOVED_REF" --arg base "$base" \
    --arg first "$(ref_tip "$READ_FIRST" "refs/heads/$REMOVED_REF")" \
    --arg second "$(ref_tip "$READ_SECOND" "refs/heads/$REMOVED_REF")" \
    --arg removed_head "${REMOVED_HEAD:-}" \
    --argjson merged "$(jq -nc '$ARGS.positional' --args "${merged[@]}")" \
    "$runs_program"$'\n'"$removal_program" <<<"$RUNS")
  emit "$rows"
}

case ${1:-} in
  base) removed_base ;;
  tip)
    base=$(removed_base)
    ref_tip "${READ_SECOND:-}" "refs/heads/$base"
    ;;
  '')
    if [ -n "${REMOVED_REF:-}" ]; then
      removal
    else
      started
    fi
    ;;
  *) fail "merge-group-cancels.sh takes no argument but base or tip: $1" ;;
esac
