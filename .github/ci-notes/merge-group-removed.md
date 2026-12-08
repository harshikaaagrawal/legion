# Notes for the removed merge group's canceller

The derivations of `.github/workflows/merge-group-removed.yaml`, which points into this file.
Each `# why:` line of that workflow names the section below that holds the derivation its trigger
or its job rests on.
In the text moved here, "this workflow" and "here" refer to that workflow.

## What this workflow ends, and why on the delete event

Main's merge queue builds each group on top of the group below it, and keeps the group's branch,
`gh-readonly-queue/<base>/pr-<n>-<parent sha>`, at the group's head while the group is in the
queue; it deletes that branch when the group leaves, merged or removed (a failing check, a
conflict, a person's dequeue). A removed group's ci.yaml merge-group run tests a tree that will
not land, and nothing else ends it: it keeps its runners to the end and decides nothing. That
runner time is what this workflow takes back, for the case ci.yaml's own cancel act cannot see.
That act, `cancel-started`, cancels the older groups of a pull request when a new group of it
starts (.github/ci-notes/ci.md#the-merge-queues-cancel-act-mains-queue-builds-each-group-on-top),
and a pull request that left the queue builds no new group.

The workflow this one replaces ran on `pull_request_target` with the activity
type `dequeued`. GitHub stops starting `pull_request_target` runs under its default Actions
policy from 2026-12-02
([changelog](https://github.blog/changelog/2026-11-02-pull_request_target-blocked-by-default-december-2/)),
and during GitHub's brownout of 2026-11-16, from 16:00 to 18:00Z, 7 of its runs ended
`startup_failure` (run 43918160049 among them).

The `delete` event of the queue's branch is the same signal with no polling. A deletion by
`github-merge-queue[bot]` is a real ref event, and GitHub runs the default branch's copy of a
`delete` workflow with the base repository's token, as it ran `pull_request_target`, under no
policy that blocks it. The job checks out the default branch's last commit, so no pull
request's code runs here. A branch of any other name starts a run whose only job is skipped.

The alternatives, and why each was not taken:

| Alternative | Why not |
| --- | --- |
| An Actions policy that allows `pull_request_target` for the workflow this one replaced alone | Sound, since that workflow ran no pull-request code, but only an administrator can set it; it is the fallback if the `delete` trigger turns out silent. |
| `pull_request` with `types: [dequeued]` | GitHub runs no `pull_request` workflow for a pull request that has a merge conflict, which is the case to cover, and it runs the pull request's own copy of the workflow. |
| `merge_group` with `types: [destroyed]` | Actions supports only `checks_requested` for `merge_group`. |
| `workflow_run` of `CI` | No run starts at a removal, so it becomes a sweep on every CI run, with a delay bounded only by the next run. |
| A webhook a service of the deployment receives, in place of this workflow | The repository's own CI would then depend on one deployment of Legion. A deployment can enable a service that receives GitHub's `merge_group` webhook to cancel a removed group's run first, on the `destroyed` event, whose `reason` the listener publishes; this workflow stays as the independent fallback either way, so the repository's CI depends on no deployment. |
| A watcher job inside every merge-group run | It holds a runner for the whole of every group run (a median of 31 minutes) and polls to learn that its sibling jobs ended. |

What the act holds to, the rules dispatch://INFRA-6468's spec sets for any canceller of a merge
group:

- It cancels a run only on a confirmed ref change: two `git ls-remote` reads, 10 seconds apart,
  both succeed and both show the group's branch gone or at a commit other than the run's head.
  A branch the queue made again under the same name keeps its new run.
- It never posts a conclusion that decides a group: a `delete` run's checks attach to the default
  branch's commit, never to the group's head, and a force-cancel leaves the cancelled run's
  `if: always()` steps skipped, so that run posts no ci-ok.
- A merged group's run is never cancelled: it tested the tree that landed, and its ci-ok is what
  let the merge happen. The act counts a run merged when the base's tip contains its head.
- It does not poll: it is one short job per deleted branch.
- A read GitHub still refuses after gh-read.sh's ladder cancels nothing and ends the job red, with
  an `::error::` line that starts with `UNKNOWN: read refused:` and names the read.
- `cancel-started` and its force-cancel stay: they end a pull request's older groups the moment
  its next group starts, which is sooner than the old group's branch is deleted.

## What the job does and what it holds

The job runs .github/scripts/cancel-started-act.sh with REMOVED_REF set to the deleted branch.
That script's header says what the removal act reads, in which order, and what it cancels;
.github/scripts/merge-group-cancels.sh's removal mode holds the decision, and its header says
which run of the branch is cancelled and why.

It holds `actions: write`, for the run list and the force-cancel, and `contents: read`, for the
compare of a run's head with the base's tip. The repository is public, so `contents: read` gives
the job nothing anyone lacks; it keeps the compare from depending on GitHub serving a token with
no read scope at all.

It has no concurrency group: each deletion names another group, and a removal that waited behind
another would cancel nothing while its run went on holding runners.

How fast it acts. Over the 20 newest completed runs of the workflow this one replaced, which had
the job shape this one has (one `ubuntu-24.04-arm` job, a sparse checkout, gh-read.sh), read at
2026-11-29T08:15Z: from the run's creation to the job's start, minimum 5 s, median 10.5 s,
maximum 650 s, and 6 of the 20 above 60 s; the job itself, minimum 5 s, median 7 s, maximum 9 s.
Runner acquisition has a long tail, so the report below gives it apart from the job's own work.

## Groups whose branch outlives them

A group whose branch is never deleted fires no `delete` event, so this workflow never cancels its
run. On 2026-11-29 at 08:12Z, `git ls-remote` listed 9 queue branches and the queue held 7
entries, each entry's head equal to one branch's tip. The other 2 branches had outlived their
groups: `pr-2865-52913999…` (run 42266264122, completed `success`, outside the 14 days measured)
and `pr-4557-9f1e1d5e…` (run 45463087418, which `cancel-started` cancelled 17 s after the same
pull request's next group started). So 1 outlived branch in 14 days, against 3,787 merge-group
runs, and it cost no runner time, because the pull request's next group ended its run.

This is an accepted limit: such a run is cancelled by `cancel-started` when the same pull
request's next group starts, or runs to its end, and no second path is built. A branch that
outlives its group and is deleted later fires a late `delete` event, and its run is cancelled
then.

## How to prove it

GitHub runs a `delete` workflow only from the default branch, so the trigger and the job's token
are proven on main, by two commands.

The report counts the queue branches deleted since a time, the canceller runs that acted on them,
and each cancel's latency:

```bash
GITHUB_REPOSITORY=cybermonklabs/legion .github/scripts/cancel-started-act.sh report <since>
```

Its header says what each line means and what each exit means: 0 is a pass, though an exit 0 with
`cancels 0` proves only that the trigger fires, not that the job can cancel; 3 is UNKNOWN, a
refused read or a window with no deletion it can judge yet, so run it again later with the same
`<since>`. A deletion counts in `deleted` at once, and the report judges it once its group's run
was last updated 600 s or more before the report and its canceller runs have all concluded or are
1,800 s old (a deletion with no canceller run is judged at once, as `missing`), or one of them
concluded `success`. A canceller run with no conclusion 1,800 s after it was created counts as not
acting. A deletion whose group's run is old enough, none of whose canceller runs concluded
`success`, and one of whose canceller runs has not concluded and is younger than 1,800 s, gets a
`pending` line with each canceller run's conclusion, or its status and age: a canceller run can
wait many minutes for a runner. A pending branch is not judged, so after an exit 0 with `pending`
lines, run the report again later with the same `<since>`. 1 says the `delete` trigger starts no
run: deletions were judged, none has a canceller run, and none is pending. 2 names each judged
branch whose canceller did not act, each judged branch with no canceller run, each non-queue
deletion whose run did not conclude `skipped` (a skipped job concludes within seconds, so one
still not concluded 600 s after it was created is named too), and each slow cancel with no named
cause. Before it calls a branch missing, the report reads the canceller's runs again at least 60 s
after it read the refs, because a canceller run is created seconds after the deletion.

For each `not acted` branch whose canceller concluded `failure`, the report reads that job's log
and says which of two it was. `stopped on a read` is a stop the act is built for: its log holds an
`##[error]UNKNOWN:` line (a read GitHub refused, the API budget spent past the job's limit, whose
gh-read.sh line comes first, or a read of the refs that listed no base branch), and the report
prints that line. `a defect` is any other failure, a refused force-cancel above all, and the
report prints the log's first `##[error]` line. A `not acted` branch whose canceller concluded
otherwise (`skipped`, `startup_failure`, `cancelled`), a `defect`, or a non-queue deletion that was
not skipped, is a defect of this workflow. A `not acted` branch whose canceller run had not
concluded 1,800 s after it was created is a delay on GitHub's side, not a defect of this workflow:
the job's limit is 5 minutes, so such a run spent most of those 1,800 s waiting for one of
GitHub's runners, or GitHub did not end it at that limit. The report exits 2 for it all the same,
so that an outage of GitHub's runners cannot read as a pass.

A planted removal proves one cancel end to end, on the production queue:

1. Open a ready-for-review pull request whose diff is one line of this file, and have it approved
   as the repository's rules require.
2. Queue it: `gh pr merge <n> --repo cybermonklabs/legion --auto`.
3. Wait for its group run:
   `gh run list --repo cybermonklabs/legion --workflow ci.yaml --event merge_group --json databaseId,headBranch,status --jq '.[] | select(.headBranch | test("/pr-<n>-")) | select(.status == "in_progress")'`.
4. Read `date -u`, then take it out of the queue while that run is still going:
   `gh api graphql -f query='mutation($id: ID!) { dequeuePullRequest(input: {id: $id}) { clientMutationId } }' -f id="$(gh pr view <n> --repo cybermonklabs/legion --json id --jq .id)"`.
5. Run the report with `<since>` a minute before step 2, since the report finds a group by its run's
   creation and that run can wait many minutes before it starts, and at least 600 s after the
   cancelled run's last update, since the report judges only a deletion that old. It passes when the
   group's run concluded `cancelled`, the report prints its row, and the row's processing is at
   most 45 s or names its cause. The act never reads why a group was removed, so a person's dequeue
   proves the conflict case too.
