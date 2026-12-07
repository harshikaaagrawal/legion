# Notes for the private-name workflow

The derivations of `.github/workflows/private-names.yaml`, which points into this file. Each
`# why:` line of that workflow names the section below that holds the derivation its trigger,
its concurrency, its job or its steps rest on. In the text below, "this workflow" and "here"
refer to that file.

## What this workflow checks, and why only it holds the list

A pull request's head and its text (title, body, branch name, commits, issue comments, reviews
and review comments) name no private deployment repository, company, internal host, tailnet
host, term of the deployment's own list or issue key of its projects
(.github/scripts/check-private-names.sh's six rules, and check-pr-text.sh over the text).

The term list, PRIVATE_NAME_TERMS, is a secret, and a pull request could print any secret a job
it can change reads. On `pull_request`, `pull_request_review` and `merge_group` GitHub runs the
pull request's own workflow files, and a push or a dispatched run of any branch runs that
branch's, so no job a pull request can change holds a secret, and every other job reads one only
from a GitHub Environment that admits main alone. The jobs a pull request's own
workflow files run that check private names (ci-job-lint.yaml's private-names job,
docs-site.yaml's build job, ci-job-claude-envoy.yaml's claude-envoy job, and both pr-title jobs)
run the check public-only (PRIVATE_NAME_PUBLIC_ONLY=yes): the rules the script spells, on every
event, with no list.

This workflow is where the list meets a pull request. GitHub takes its file, and every file it
runs, from main: the trigger is `pull_request_target`, and both scripts come from main's commit.
The pull request's head is checked out beside them and read as data alone.

## Why pull_request_target, and these types

`pull_request_target` runs the workflow file of the default branch whatever the pull request
changes, with `GITHUB_REF` the default branch (GitHub's changelog of 2025-11-07, "Actions
pull_request_target and environment branch protections changes"). So a pull request that edits
this file runs main's copy of it, and the private-names Environment, which admits main alone,
admits the run.

The types are the ones on which the head or the text can change: `opened`, `synchronize`,
`reopened`, `ready_for_review` (ci.yaml's four) and `edited` (pr-title.yaml's one). A draft is
checked too: the run is seconds long. `branches: [main]` keeps it to pull requests into main.

From 2026-12-02 GitHub blocks `pull_request_target` in a public repository unless an Actions
event policy allows it (GitHub's changelog of 2026-11-02, "pull_request_target blocked by default
December 2"). A repository policy that targets this file alone and allows that one event lets it
run. Without one, each run fails at its start with an annotation, no job runs, and the head gets
no `private-names` check run. That stops a merge only once main's ruleset requires
`private-names` (the next section but one); until then a run that does not start, for that or any
other reason (a disabled workflow, a changed policy), lets the pull request merge unchecked.

## What a newer event cancels

No run of this workflow cancels a run of it that is in progress: the job reports
`private-names`, which main's ruleset is to require, and a cancelled check run of a required name
is no pass (pr-title.yaml's concurrency comment holds the measurement). A run here is seconds
long, so letting two finish costs a runner for those seconds. A run that has not started is
GitHub's to drop: of the runs waiting on the group's running one it keeps the newest pending and
cancels the one before it, which costs nothing here, since the newer run checks the head its own
event names and the text as it now is. The one event family carries the pull request, so its
number is the whole key.

## Why the job has a check name of its own, and skips a fork's pull request

The job's check run is named `private-names`, and rule 9 of
.github/scripts/check-workflow-files.sh refuses every other job that can carry that name, plainly
or as a literal of its name expression, but ci.yaml's merge-group job (a job of a workflow that
runs only when another calls it posts its check under the caller job's name, so it carries none),
and that check fails a pull request's ci-ok. The rule holds in a pull request that leaves rule 9
as main has it: a pull request runs its own copy of the rule, and a name built another way (a
`format()` call, a matrix value) is not read, so the review of a pull request's workflow files
holds back a hostile one.
ci.yaml's job of that name runs on a merge group's first attempt, and on the daily run as
`private-names (schedule)`, and on every other run GitHub skips it and its check run carries its
name expression's text
(.github/ci-notes/ci.md#the-private-names-job-on-a-merge-group). So once main's ruleset requires
`private-names`, a term this job finds holds the pull request out of the merge queue, and so does
a run that never starts, since the required check is then missing rather than passed by another
workflow's row. Under the name `pr-title`, which ci.yaml's and pr-title.yaml's public-only jobs
also report, a run that never started would leave only their passing rows
(docs/solutions/github/a-head-is-green-by-the-newest-run-of-each-check-name-workflow-and-event-INFRA-256.md).
Until the ruleset requires the name, a failed run here is a red check that blocks nothing. On a
merge group ci.yaml reports `private-names`, public-only, over a tree whose pull request this
job has checked.

The same rule holds back every open pull request whose head saw none of this workflow's events
since it merged: such a head has no `private-names` row, and a required check with no row never
passes. .github/scripts/private-names-sweep.sh, run with --dry-run before the ruleset requires the
name and without it right after, lists the open pull requests into main whose ready,
same-repository head carries no `private-names` check run and edits each body once (an HTML
comment appended, or removed where the body ends with it). That `edited` event runs this
workflow, pr-title.yaml and large-pr-label.yaml (whose job skips), not ci.yaml, so no suite runs
again and no pull request leaves the queue. It passes over a pull request on a `legion/<KEY>`
branch, the one a Legion daemon tracks, until it is approved: a new check run there wakes or
messages that issue's Legion roles, and such a pull request takes the check at the push or edit
that answers its review. An approved one is edited all the same: main keeps an approval across
pushes (`dismiss_stale_reviews_on_push` is false), and nothing else would start the check on its
head before the merge. A tracked pull request approved after the sweep with no push since this
workflow merged takes the check from a second run of the sweep, so the sweep is run again until
its `--dry-run` would edit none. Its header says what it reads and when it stops.

A fork's pull request is skipped, by the same-event id pair
(docs/solutions/github/a-same-event-id-pair-answers-is-this-a-fork-and-needs-a-partner-clause-pr2734.md):
actions/checkout refuses a fork's head under `pull_request_target`, and the job's verdict would let
a fork's author probe the list one guess at a time. The name is an expression whose condition is
the job's `if:`, so a skipped run posts the expression's text, not `private-names`, and a fork's
head carries no `private-names` check from this workflow. Once the ruleset requires the name, a
fork's pull request therefore waits out of the queue until its branch is taken into this
repository, unless a job of its own workflow files carries the name: rule 9 refuses that in its
ci-ok while the pull request leaves the rule as main has it, and the review of its workflow files
holds back one that does not. Until the ruleset requires the name, a fork's change gets the public
rules alone before it merges (its own pull-request jobs and the merge group's), and no term of the
list is checked against it.

## What is checked when

The head's files and the pull request's title, body, branch name, commits, issue comments,
reviews and review comments are checked at each of the types above. An issue comment, review or
review comment posted after the last of those events is not checked against the list before the
merge: `pull_request_target` does not run on a comment or a review, and ci.yaml's merge-group
pr-title is public-only. Such text is public from the moment it is posted, and the squash merge
takes the title alone, so the merge publishes nothing it adds.

## Where the list comes from

The private-names Environment holds PRIVATE_NAME_TERMS, and its branch policy admits main alone,
so no workflow file but main's can read it. `deployment: false` reads the Environment's secrets
and creates no deployment, so a pull request's timeline shows none. An Environment a job names
that does not exist yet GitHub creates on first use, with no branch policy and no secret, and the
job then reads the repository secret of the same name while one exists. So the Environments,
their policies and their secrets come first, and the repository secrets are deleted last, once
main's runs read the Environment copies.

## The four steps, and why the head's files are only read

1. main's commit at trusted/ (the event's `GITHUB_SHA`), whose two scripts run;
2. the head at candidate/, with no credential left in its git config;
3. trusted/'s check-private-names.sh over candidate/ (PRIVATE_NAME_SCAN_ROOT), which lists the
   head's files with git and reads them with grep;
4. trusted/'s check-pr-text.sh over the pull request's text, which it reads through GitHub's API
   and a bare clone of its own, and runs trusted/'s check-private-names.sh over.

No step runs a file of candidate/, installs a dependency or uses an action but actions/checkout.
