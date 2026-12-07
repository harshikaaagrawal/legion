# Notes for the cache sweep's workflow

The derivations of `.github/workflows/cache-sweep.yaml`, which points into this file. Each `# why:`
line of that workflow names the section below that holds what its trigger, its concurrency, its job
or its step rests on. In the text here, "the sweep" is that workflow's one job, "the program" is
`bazel-sweep` (`tools/bazelci/cmd/bazel-sweep/sweep.go`), and "the upload" is
`.github/workflows/cache-upload.yaml`, whose notes are `.github/ci-notes/cache-upload.md`.

## When the sweep runs

The sweep brings to the bucket each upload of a ci.yaml run that did not succeed, while that run's
results artifacts last, so a failure record an outage of the bucket held back reaches it with no act
of a person. It runs on a schedule every 10 minutes, and by hand with `workflow_dispatch`, from
main. GitHub runs a schedule at most every 5 minutes and can start one late or drop one; the program
prints the time it started, so the delay is measured, and a dropped run moves the recovery to the
next. The concurrency group `cache-sweep` keeps one sweep running and cancels none that runs, so two
sweeps never dispatch the same upload. Its `timeout-minutes` of 30 is the upload's 20 and a runner's
wait for it, so an upload that did not reach the bucket is brought within a sweep's start and those
30 minutes; the program's own `--limit` of 27 minutes, from its start, holds its listings and its
waits, and leaves the job its checkout and its build. No ruleset requires it, so no merge waits on
it.

## What the sweep holds and reads

The job's token is its `GITHUB_TOKEN` with `actions: write`, which starts the upload with
`workflow_dispatch` and reads the runs and their artifacts, and `contents: read` for the checkout.
It holds no identity of the bucket and reads no secret: each upload it starts signs in as the
upload's one writer, so the bucket's trust condition admits no second workflow. The job's `if:`
runs it only where `github.ref` is `refs/heads/main`. A schedule always runs main's copy of this
file. A `workflow_dispatch` runs the copy of the file on the ref it names, so the guard holds only
where that copy keeps it: a dispatch on a ref whose copy keeps the guard skips the job, so the
sweep's own steps run only from main, and a dispatch on a ref whose copy dropped it runs that
copy's steps. On main, the checkout is main's head, sparse to `tools/` and the root's files, and
the job builds `bazel-sweep` from it: a program of GitHub's REST API alone, which imports no client
of the bucket, so the job builds none every ten minutes.

## What the sweep brings, and what it leaves

The program lists the upload's runs on main of the last 90 days that ended `failure`, `cancelled`,
`timed_out` or `startup_failure`, and reads each one's ci.yaml run and attempt from its title, the
upload's `run-name`. A failed run whose title names no run and attempt fails the sweep, named, so a
change of `run-name` that the program does not read keeps the sweep red rather than leaving every
failed upload behind; `TestTheUploadsRunNameIsTheTitleTheSweepReads` holds the program to the file,
and a person clears a stray such run by deleting it.

The sweep cannot see an upload that never started. GitHub records the startup failure of a run that
`workflow_run` started (an invalid workflow file, say) under a workflow of its own, named by the
file's path, and the listing of `cache-upload.yaml`'s runs never holds it: the sweep sees only the
upload runs that started, and brings each of those that ended without success.

It leaves a run and attempt an upload of which succeeded after its latest failure, or is queued or
running. Before it dispatches one, it reads the source run and its attempt and never dispatches an
input the upload refuses whole, by the one rule both programs call (`github.Client.Source`): a run
GitHub does not have, another workflow's run, a fork's run and an attempt the run does not have are
each named once in its log and left, and an attempt that has not ended is left for a later sweep.
A refusal inside an upload (an orphan cache artifact, a pair of two invocations, an artifact
outside its attempt's window, a run named for main whose head commit is no commit of main) ends
that upload in success with a warning, so the sweep never sees it as one to bring again. A red
upload then means a read of GitHub, a read or a write of the bucket, the sign-in or the runner's
disk that failed, which a new try can change, or a person's dispatch of an input the upload refuses
whole, which no new try changes and which the sweep never makes (above). A red sweep means an
upload it could not bring within its limit, a read of GitHub of its own that failed (a list of the
upload's runs, or a source run, its attempt or its artifacts), or a failed upload run whose title
names no run and attempt, which stays red until a person deletes that run (above).

It brings a source while that attempt keeps an unexpired `bazel-results-*` artifact, since the
upload writes the failure records from the results alone; it prints the state of the attempt's
`bazel-cache-*` artifacts beside it, and that state decides nothing, so a missing or expired cache
payload never keeps a failure record from the bucket. The `bazel-results-*` artifacts are kept 90
days and the `bazel-cache-*` artifacts 30, so the results alone bound how long a source can be
brought; the sweep abandons no source while its results last, and a source whose results have
expired is printed and left.

GitHub lists at most 1,000 runs for one query that filters by status, event, branch or creation
time, and says nothing of the rest. The program reads every list in windows of creation time, and
halves a window that holds 1,000 runs or more, so no failure and no success falls past the cap. The
lookback is 90 days, counted from each failed upload's creation, and every sweep reads each failed
source in it until an upload of it succeeds, which for some never comes. A failed upload can start
long after its source ran, when the sweep or a person dispatched it, so a source's results can
expire while a failed upload of it is still in the lookback. Until its latest failed upload leaves
the lookback, such a source costs three reads a sweep, its run, its attempt and its artifact list,
and the program prints that its results expired; a source the upload
refuses whole costs one read of its run, or two with its attempt, every sweep for the whole 90
days. It looks for a later success among the upload's `workflow_dispatch` runs alone: the run
`workflow_run` starts is each attempt's first upload, so a success after a failure of the same
attempt is always a dispatched one, by the sweep or by a person. Listing every success of 90 days
would take about 300 requests a sweep, at roughly a ci.yaml attempt an upload, against the job
token's 1,000 an hour; the dispatched successes are a few.

For each source it starts a new run of the upload on `refs/heads/main`, the branch's full ref, with
only the run's id and the attempt as inputs (no re-run of the failed upload run, which GitHub stops
at 30 days and 50 attempts). A ref of `main` alone names a tag as well as the branch where a tag
named `main` exists; the full ref names the branch alone, the ref the writer role's trust admits.
It finds that run by its title, and reads the upload's dispatched runs once a poll until each ends
or the limit comes, so a poll costs one list however many uploads it waits for. It prints each
dispatch and each dispatched run's start and end, and fails, naming each upload that did not
succeed within the limit, so a persistent upload error keeps the sweep red and names the run.
