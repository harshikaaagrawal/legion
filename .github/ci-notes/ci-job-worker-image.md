# Notes for the worker-image job

The derivations and the history of the `.github/workflows/ci.yaml#worker-image` job, of
`.github/workflows/worker-image.yaml`, and of the `.github/workflows/e2e.yaml#head-worker-image`
job, which dispatches that workflow, each of which points into this file. Each `# why:` line of
those names the section below that holds the derivation or the record its job or step rests on.
A value's own arithmetic stays beside the value.

## Why the job runs on merge groups only

The job calls worker-image.yaml, which builds packages/daemon/docker/worker.Dockerfile; the
Dockerfile's last step runs `legion probe-image` on the image it built, so a build that ends is a
probed image. Its `if:` is
`github.event_name == 'merge_group' && github.run_attempt == '1' && needs.changes.outputs.worker_image == 'true'`:
it runs on the first attempt of a merge group whose change reaches the build, and on no other run.
It needs `changes` alone, and no job but `ci-ok` needs it, so the build runs beside the suites and
adds nothing to a group's wait but its own time. The `worker_image` output stays the filter's
verdict, behind the every-job term every output carries.

The final probe runs the image's own `legion`, both Oh My Pi plugins and the Claude lane.
A change that breaks any of them fails its merge group instead of merging.
`.github/scripts/check-image-trigger-paths.sh` fails when the filter misses a file the build reads or matches one it does not read.

Why the merge group. The merge group tests the tree that lands: its commit is the one main gets
when the group merges. A pull request's head is not that tree, and a later push replaces it, so a
build on each push of a pull request was waste.

Why an event term in the job's `if:`, and not an output that is false on a pull request. Such a
narrowed output is refused by check-image-trigger-paths.sh for a job whose called workflow
publishes an image, and worker-image.yaml publishes: `release.yaml` calls it to push main's image,
and a dispatch of it pushes a branch's. It would also build on the daily run and on a dispatch of
main or with every-job, whose every-job term sets the output true whatever changed, and on the
large pull request's approval run
(.github/ci-notes/ci.md#a-large-pull-request-runs-its-slow-suites-once-at-the-approved-head), whose
event is pull_request_review and whose output is the filter's verdict: three builds no merge waits
for. check-image-trigger-paths.sh reads an event term
(`.github/scripts/check-image-trigger-paths.sh#gate_outputs`): an `if:` that admits merge_group
alone drops the router's pull_request trigger from what it checks, and holds its merge_group
trigger to the build's inputs.

The re-run term. `github.run_attempt == '1'` is the form rule 12 of check-ci-filters.sh gives a
merge-group-only job (`.github/scripts/ci_workflow_rules.py#check_rerun_guard`): beside the event
term, the disjunction every other job carries,
`(github.event_name != 'merge_group' || github.run_attempt == '1')`, reads the same and costs the
router's file more bytes. A re-run attempt of a merge-group run skips the job, as it skips every
job but `ci-ok` and `pr-title`: a group is tested once
(.github/ci-notes/ci.md#what-the-changes-job-selects-and-the-two-terms-every-job-carries).

ci-ok's class. `.github/scripts/ci-ok-classes.jq` reads the job into `selected_by`, by its
`worker_image` output, and into `merge_group_only`, the class of a job whose `if:` also holds
`github.event_name == 'merge_group'`. That is the test rule 12 reads a merge-group-only job by
(`.github/scripts/ci_workflow_rules.py#MERGE_GROUP_ONLY`); the disjunction above holds
`github.event_name != 'merge_group'`, which does not pass it, so a job that carries only the
disjunction is not in the class. The verdict step hands the class to ci-ok.sh as MERGE_GROUP_ONLY,
and `.github/scripts/ci-ok.jq#selection` reads the job as selected only on a merge group whose
`worker_image` output is true: there a skip, a cancellation or a failure of it fails ci-ok, as any
selected job's does. On every other run it is not selected, whatever its output, and its line
says `it runs only on merge_group, and this run is <event>`. Its skip there passes with no "not
run at this head" line: that line names a job a pull request held back, and no pull request runs
this one. ci-router-outputs.test.sh holds the job across the events and changes, its `if:` and
ci-ok's verdict on each; ci-ok.test.sh and ci-ok-report.test.sh hold the class.

The runs that skip it. A pull request, the approval run and a dispatch of a branch skip it,
whatever their change. The daily run, every job a merge group can run
(.github/ci-notes/ci.md#the-daily-run-every-job-a-merge-group-can-run-at-mains-tip), skips it too,
as it did while the job ran on pull requests: its every-job term sets the output true, and the
event term holds the job back. Main's image is `release.yaml`'s: its call of worker-image.yaml
builds and probes the image on each push to main whose paths reach the build.

## Why the filter leaves out daemon test files and testdata

The `worker_image` filter (`.github/ci-gates/worker-image.py`) carries `'!packages/daemon/**/*_test.go'` and `'!**/testdata/**'`.
The `changes` job's paths-filter step reads them as exclusions under its `some-with-excludes`.
So a change to only daemon Go test files, or only files under a directory named `testdata`, selects no build, and its merge group runs no worker-image job.
The root `.dockerignore` drops the same two kinds of file from the build's context.
Its line `packages/daemon/**/*_test.go` stands beside Envoy's `packages/envoy/**/*_test.go`, and its line `**/testdata/**` drops every testdata directory.
The filter then leaves out exactly what the context lacks.

The reads below found no image build from the root context that reads either kind of file.
The worker Dockerfile's go stage builds `./cmd/legion` and Envoy's `./cmd/cipher`, its go-notices stage runs go-licenses over the same two, and no stage runs `go test` or `go vet`.
`go build` compiles no `_test.go` file into a binary.
On 2026-12-05 `go list -deps` read the closure of each Go binary an image of the root context builds, and listed no package that embeds a testdata path and no `packages/envoy/internal/testnats`, the test-helper package whose `packages/envoy/internal/testnats/grant.go` embeds two testdata files.
The closures were 1,462 packages for the worker image's `./cmd/legion`, 646 for `./cmd/cipher`, which the worker and Envoy images both build, 1,079 for the Envoy image's `./cmd/listener`, `./cmd/dispatch` and `./cmd/cipherd` together, and 207 for the merge-window image's `./cmd/merge-window`.
That read covers the embed patterns and the imports of those closures; it is no survey of every file of the repository.
`.github/scripts/check-image-build-inputs.sh`, which the lint job runs on every change, fails a Bun build of an image stage that imports a file the root `.dockerignore` drops, the worker image's plugin stage and the Envoy image's web stage among them; it does not read a file a build opens by path at run time.
The Envoy and merge-window builds share the root `.dockerignore`, so the `**/testdata/**` line narrows their context too.
The merge group runs `envoy-smoke` and `merge-window-image` whenever a change selects them, and so builds both on the tree that lands.

`.github/scripts/check-image-trigger-paths.sh` holds the filter to the context both ways.
Its forward check refuses a `!` pattern for files the context keeps: with the daemon test line gone from the `.dockerignore`, the filter would leave out test files the build copies.
Its rule 6 refuses a pattern that matches a file no build reads, for a merge group trigger that paths-filter filters select as for a pull request.
The job runs on merge groups only, so that rule held this filter to nothing until it read merge groups.
Without the two `!` patterns, the filter's package patterns, `'packages/daemon/**'` among them, match such files, and rule 6 refuses the filter naming one.
`.github/scripts/check-image-trigger-paths.test.sh` holds each of these refusals on a miniature of the router's merge-group call, and `.github/scripts/ci-router-outputs.test.sh` holds the filter's verdict, false, for a daemon test file and for a testdata file.

## Why the workflow has build-only and attest-only calls

`release.yaml` calls this workflow twice in one run.
Its build-only call sets `skip_attest`, builds the image and pushes its `sha-` tag.
Its attest-only call sets `attest_digest` to that digest and skips the build.
It attests after the caller's own publish job.
The attest-only call also sets `skip_attest` to its plugin-pair gate, so it attests nothing when the pair did not publish.

`ci.yaml`'s merge-group call and a `workflow_dispatch` run leave both inputs unset and build in one run.
A dispatch pushes and attests too, while a merge group pushes and attests nothing.
The build job runs when `attest_digest` is empty, including `release.yaml`'s build-only call.
`.github/scripts/check-image-trigger-paths.sh` admits this call-mode term.

## Why the workflow declares these permissions

This workflow has no `pull_request` or `merge_group` trigger of its own.
No pull request calls it, and a merge group's run is `ci.yaml`'s call on `merge_group`, which gets this same token.
The legion version tag and the release note run in `release.yaml`'s own `worker_image_release` job.
The release note needs `contents: write`.
The attestation's `id-token` and `attestations: write` belong to the `.github/workflows/worker-image.yaml#attest` job alone, which a merge group's run skips.

A merge group whose change drops that `if:` gets those scopes too.
Its attestation is still refused because its certificate names the queue's branch (`refs/heads/gh-readonly-queue/main/…`), never `refs/heads/main`.
`docs/kubernetes.md`, "Pin by digest, never by tag", gives the verification command.

`actions: read` and `checks: write` are the scopes of the build's ci-ok report, which runs only on `ci.yaml`'s merge-group call.
`release.yaml`'s calls grant them too, since GitHub refuses a caller that grants less than this block declares.

## Why a merge group pushes and attests nothing

On ci.yaml's merge_group call, worker-image.yaml builds the group's commit and stops there; the
Dockerfile's last step has run `legion probe-image` on the image by then. The build step's `push:`
is `github.event_name != 'merge_group'`; the Record digest step skips on a merge group, so the
call's `ref`, `image` and `digest` outputs are empty there, and ci.yaml reads none of them; and the
`attest` job's `if:` holds `github.event_name != 'merge_group'`. The group's commit is the one main
gets when the group merges: the queue lands a group by pushing its tested head onto main
(.github/workflows/main-bypass-check.yaml says so), and main takes a group's commits as the group
built them (scripts/daemon-contract-order.sh). A push from the group would publish a `sha-<12>`
tag of main's next commit that no run of main attested, and release.yaml's run on that push would
then build the commit and push the same tag again.

Only ci.yaml runs on merge_group: rule 14 of check-ci-filters.sh refuses any other workflow that
does. So the event alone names the router's call, and every other run pushes and attests as it
did: release.yaml's two calls, on a push to main or a dispatch of release.yaml, and a dispatch of
worker-image.yaml itself, of main or of a branch. The workflow's `permissions:` block keeps
`packages: write` for those runs: GitHub holds every caller to the whole block, and the merge
group's caller grants it too.

## Why the build is grouped by commit and never cancelled

Concurrency is job-level rather than workflow-level because this file is a called workflow.
Job-level concurrency behaves identically for its two triggers, `workflow_call` and `workflow_dispatch`.
`BUILT_SHA` is `github.sha`, the commit the build uses and the `sha-` tag names.
That is the merge group's commit for `ci.yaml`'s call and the triggering commit for `release.yaml`'s call and `workflow_dispatch`.

The build job's `concurrency` is `group: worker-image-${{ github.sha }}` with
`cancel-in-progress: false`: one group per built commit. A run of one commit shares no group with
another commit's, so a pending run of one commit never drops another's, and no run cancels a build
that has started. While each pull request called the file, its builds shared one group per pull
request number, with cancel-in-progress on pull_request, so a newer head's build cancelled an
older head's; no pull request calls the file now.

Two runs of one commit do share a group. A merge group's commit is the one main gets when the
group merges, so its build and the build of release.yaml's run on that push to main share one, and
they never meet: ci-ok needs the merge-group build, so that build ends before ci-ok passes, the
group merges and the push to main starts release.yaml. A re-run attempt of the group starts no
build, since the job's `if:` holds `github.run_attempt == '1'`. A dispatch of worker-image.yaml at a
commit another run is building waits for that build. GitHub keeps one running and one pending run a
group, and a newer run replaces the pending one whatever cancel-in-progress says: a manual
`gh workflow run worker-image.yaml` at main's commit can replace release.yaml's pending build.
release.yaml's worker_image then fails, so worker_image_attest and worker_image_release skip and
nothing names an unattested image: that fails closed. Of a release run's two calls only the
build-only one's build enters the group: the attest-only call's build skips on its `if:`, and a
job its `if:` skips enters no job-level group.

## Why the contract-order step keeps its pre-cutover branch

The stamp records the built commit's contract entries in main's merge order.
The Dockerfile's Go stage links it into `legion` (`scripts/daemon-contract-order.sh`).
The Docker build cannot read it because `.dockerignore` leaves out `.git`, so the workflow reads it before the build.
The checkout is one commit deep.
The order needs the built commit's history back to main's first-parent line and main's own history.
The step fetches both without blobs because the script reads commits and trees alone.

On main, the stamp is the order every later build of main extends.
A merge group's commit is stamped in the order main takes it.
A branch's commit is stamped as the branch holds it, and no production project runs such an image.
A commit after the cutover declares no `const DaemonAPIVersion = <n>` line.
Its build refuses an empty stamp rather than link an unstamped `legion`.

The build job's contract_order step writes an empty stamp, and stops, for a commit whose version.go
still declares `const DaemonAPIVersion = <n>`: a commit from before the cutover to entry files
(dispatch://INFRA-1569), which holds no scripts/daemon-contract-order.sh and whose Dockerfile takes
no stamp. Without the branch, the step would fail there on the missing script. The step runs from
the copy of worker-image.yaml its caller selected, and checks out `BUILT_SHA`, which is
`github.sha`, the commit of the run that calls or dispatches it; the two need not be one revision.
A pull request's build paired them that way: it ran the merge ref's copy of worker-image.yaml and
checked out the pull request's head, so a head from before the cutover met a copy of the step from
after it.

This repository's current callers select the copy at the commit they build. ci.yaml's merge-group
call and release.yaml's two calls name `./.github/workflows/worker-image.yaml`, which GitHub reads
at the caller's commit, and a dispatch of worker-image.yaml runs the file at the ref whose head it
checks out. Each of those builds a commit from after the cutover, so none of them takes the branch.
worker-image.yaml is a public reusable workflow, though: a workflow of another branch or of a fork
can call `cybermonklabs/legion/.github/workflows/worker-image.yaml@<ref>`, and that build checks out
the calling commit, which can be older than the revision it called. For such a build of a commit
from before the cutover, the branch writes the empty stamp that commit's Dockerfile expects. The
step's lines stay as they are: check-image-trigger-paths.sh pins them in BUILD_PLUMBING_STEPS, and
worker-image-contract-order.test.sh runs them, its first case being that branch, so a change that
removes the branch changes both.
The pinning check reads the script as an input computed into the image build.

## Why the build derives the image repository

`.github/scripts/repo-paths.sh` derives the image repository from `$GITHUB_REPOSITORY` rather than a name written in this workflow.
Moving the repository to another owner or name therefore moves the image with it.
The build tags that image and pushes it on every run but a merge group's.
The `attest` job attests its digest.

The build job derives the name because the `attest` job holds `id-token` and `attestations: write`.
That job runs no script at all (`.github/scripts/check-release-credentials.sh`).
It reads the repository from the build's `image` output, or from the caller's `image` input when the build job skipped.
`$GITHUB_ENV` gives later build steps the same `${IMAGE}` they always read.

## Why the builder skips its teardown

The buildx step sets `cleanup: false`, as `.github/scripts/check-action-pins.sh` requires of every buildx step ([the rule's note](ci-job-lint.md#why-every-buildx-step-skips-the-builders-teardown)).
With the default, `cleanup: true`, the action's Post step removes the builder it made (`docker buildx rm`) on a runner GitHub discards when the job ends.
This build measured that teardown.
[Job 145770431233 of run 47550988866](https://github.com/cybermonklabs/legion/actions/runs/47550988866/job/145770431233), a dispatched build on `ubuntu-24.04` with the default, spent 57 s in it: its Post step's `docker buildx rm` ran from 18:10:20.68Z to 18:11:18.05Z.
With `cleanup: false` the builder goes with the runner.

## Why build metadata omits the event payload

`provenance: false` only stops the attestation attaching to the pushed image.
The build action unconditionally logs buildx's `--metadata-file` content (`##[group]Metadata`).
At its `"min"` default, the `buildx.build.provenance` key still carries this job's full GitHub Actions event context.
That includes the whole event payload, a merge group's head commit message among it.
Run 37187574912 confirmed the metadata logging even with `provenance: false` and `DOCKER_BUILD_SUMMARY` unset.

`BUILDX_METADATA_PROVENANCE=disabled` drops that key from the metadata file entirely.
`DOCKER_BUILD_SUMMARY=false` also drops the separate build-summary artifact and page.

## Why only main writes the layer cache

The layer cache is the GitHub Actions cache under the image's own `worker-image` scope.
The Envoy listener's build (`release-envoy-listener.yaml`, the default scope) therefore never replaces its index.
Every build reads it, but only a build on main writes it.
`release.yaml` calls this workflow on main pushes.
Off main, `cache-to` is empty, which passes no `--cache-to`.

A merge group's or a branch's build reads the entries main wrote and writes none.
GitHub never lets a main run restore another branch's entries, so neither can put a layer into the attested release build.
This keeps trusted and untrusted builds from sharing cache writes (BuildKit advisory GHSA-f2v9-hprr-32q3).
Entries off main take room too.
On 2026-10-27 the Actions cache held 10.80 GB of pull-request-scope buildkit entries.

`mode=min` exports only the final image's layers, not every intermediate stage's.
On 2026-10-28 main alone held 10.44 GB, 5.97 GB of it buildkit blobs, mostly this build's `mode=max` export.
That exceeded the repository's limit, so main evicted its own entries.
The Envoy listener measured 136.8 MB a run with `mode=min` against 1.6 GB with `mode=max`.
`ignore-error=true` keeps a failed cache export from failing the build that pushed the image a release pins, since the cache only saves time.

## Why the build ends with a ci-ok report

Only `ci.yaml`'s call passes `ci-ok-changes`, and it calls this workflow on a merge group alone.
The report step therefore runs there and on no other run.
Where this job's result decides the group, it posts the failing ci-ok at once rather than at the end of the run.
`.github/actions/ci-ok-report` describes how.
The router requires every called workflow's job to end with this step, and `check-ci-filters.sh` holds it there.
The build checked out the run's own commit, whose `.github` holds the action, so no second checkout is needed.

## Why the image has a GitHub attestation

The `attest` job stores a GitHub artifact attestation of the digest the build pushed.
A branch dispatch publishes its commit's `sha-` tag too, and a branch can edit this workflow.
A tag alone therefore cannot say which run published an image.
The attestation's Sigstore certificate carries this workflow file's identity, ref and commit and the calling run's repository, ref and commit.
Those come from the run's OIDC token, which no workflow edit can change.
The `gh attestation verify` command in `docs/kubernetes.md`, "Pin by digest, never by tag", accepts only a digest this repository's main attested.

A branch's attestation names the branch, so that command refuses it.
Consumers name this workflow file in that command, so moving the attestation to another workflow breaks every one of them.
A merge group's run pushes nothing and skips this job.
The [permissions section](#why-the-workflow-declares-these-permissions) covers a change that removes that `if:`.
This statement is GitHub's, separate from the BuildKit provenance the build job keeps off with `provenance: false`.

The job attests this run's own build or, in an attest-only call, the digest `attest_digest` names, which this call did not build.
A build-only call (`skip_attest`) skips it.
Any repository can call this public reusable workflow with any `attest_digest`.
Such an attestation names the caller's repository as its source and is stored there.
The verification command refuses it through `--repo cybermonklabs/legion`, `--cert-identity …/worker-image.yaml@refs/heads/main` and `--source-ref refs/heads/main`.
`release.yaml`'s own attest-only call attests only the digest its build-only call pushed in the same run.
`!cancelled()` lets it run past the build job an attest-only call skips.

The subject's repository is the build job's `image` output, derived with `.github/scripts/repo-paths.sh`.
The `attest` job holds `id-token` and `attestations: write`, so it runs no script of its own to derive the repository.
In an attest-only call the build job skipped and has no output.
The caller passes the `image` its earlier build call reported, and that value wins here.
The job `.github/workflows/release.yaml#worker_image_attest` passes `needs.worker_image.outputs.image`.

## Why a kind proof dispatches the build of its own head first

Four hosted proofs run the worker image of their checkout's own commit, ghcr.io/cybermonklabs/legion-worker:sha-<12 hex of HEAD>, which `scripts/e2e/lib/kind-sandbox.sh#kind_sandbox_worker_image` reads by digest.
They are shared-clone-kind.sh, cache-remake-kind.sh, issue-pod-start-kind.sh, and issue-pod-start-small-kind.sh, which runs issue-pod-start-kind.sh with --small.
Their rows in .github/e2e-scripts.json carry `"head_worker_image": true`.
The last case of .github/scripts/select-e2e-proofs.test.sh holds that list to what scripts/e2e calls: it fails for a script that calls kind_sandbox_worker_image, or execs one that does, and is not on it.

No pull request builds that image now.
The router's job runs on merge groups alone ([its section](#why-the-job-runs-on-merge-groups-only)), and a merge group's build pushes nothing ([its section](#why-a-merge-group-pushes-and-attests-nothing)).
A branch commit may have no published `sha-` tag.
The e2e run of a kind proof makes sure a build of its own commit runs, whether or not the tag exists: it waits on a dispatched build of that commit that is queued, in progress or has succeeded, and dispatches one when there is none.
When the select job writes head_worker_image=true, the `.github/workflows/e2e.yaml#head-worker-image` job runs `.github/scripts/dispatch-worker-image.sh`, which reads worker-image.yaml's dispatched runs of the run's commit (`github.sha`), dispatches worker-image.yaml on the run's branch (`github.ref_name`) when none of them can be reused, and waits for the success of the `build` job of the run it took.
That job builds the image, runs `legion probe-image` on it and pushes its tag.
The script does not wait for the run's `attest` job, which gives the proof nothing it reads: the proof reads the `sha-` tag by digest and verifies no attestation.
The proof job's `if:` is `!cancelled() && needs.select.result == 'success' && (needs.head-worker-image.result == 'success' || needs.head-worker-image.result == 'skipped')`.
Every other proof skips that job and runs as it did, and a failure or a cancellation of that job holds the kind proof back, so it never starts on an image that no successful `build` job of its commit built.

Only a row that is `dispatch_only` may carry the key, and the selector refuses it on any other row.
A label run checks out a pull request's merge commit and the nightly main's head, and neither is a branch to dispatch the build on.

Before it dispatches, the script reads worker-image.yaml's runs with `event=workflow_dispatch` and `head_sha=$SHA`, every page (`--paginate`, `per_page=100`), through `.github/scripts/gh-read.sh#gh_read`.
It waits on the first of them that is queued, in progress or completed with success, and dispatches nothing.
A run of `$SHA` that ended any other way is not reused, since the run whose `build` job the proof waits for must also end in success, and the script dispatches a new build once, as below.
It prints which case it took, the reused run's id and URL or the dispatched run's, so the e2e log names the build the proof waited on.
When GitHub refuses every read of that list, the script cannot tell whether a build of `$SHA` already runs, and exits 1 without dispatching.

Only a run of `$SHA` itself can stand in for the build.
A build pushes the `sha-` tag of the commit it checked out, and the proof reads the tag of its own commit, so a run of any other commit, an older head of the branch or main's, builds an image the proof never reads.
The list names `$SHA` as its `head_sha`, and the run's `head_sha` check below holds a reused run to `$SHA` as it holds a dispatched one.

Two proofs at one head dispatched within the same few seconds can both find no run and both dispatch a build.
[`scripts/e2e/docs/issue-pod-start-kind.md`](../../scripts/e2e/docs/issue-pod-start-kind.md) therefore dispatches the second proof at a head only once the first e2e run's `head-worker-image` job has printed its build run, which the second then finds and waits on.

The dispatch is one POST to the workflow's dispatches route with `return_run_details=true`.
GitHub answers it with the id of the run it started (GitHub's changelog, "Workflow dispatch API now returns run IDs", 2026-02-19), so after a dispatch the script reads the run it started rather than look for it in a list.
The POST goes through `.github/scripts/gh-read.sh#gh_wait_reset` once, as the dispatch of ci.yaml in `.github/workflows/main-bypass-check.yaml#bypass-check` does.
That helper waits out a spent API budget and never repeats a call GitHub answered.
A retry ladder would send the POST again after a refusal, and a dispatch GitHub took but whose answer was lost would then start a second build.
So when the POST fails, the script cannot confirm the dispatch: GitHub may have taken it and lost its answer.
The script passes gh's error on, says that it cannot confirm the dispatch, and exits 1.
Each read of the run, like each read of the list, goes through `.github/scripts/gh-read.sh#gh_read`, whose ladder reads it again after a refusal such as a 502.

The run's `head_sha` is checked at its first read, the reused run's as the dispatched run's.
The dispatch builds the branch's head at the moment GitHub takes it, and a push to the branch after the e2e run started makes that another commit than the proof checks out (`github.sha`).
The script then fails, naming both commits, and the remedy is a new dispatch of e2e.yaml at the new head.
The dispatched run is left to build the new head.

A dispatch made with a job's GITHUB_TOKEN starts a run, unlike most events that token causes (docs.github.com, "Triggering a workflow from a workflow").
`actions: write` is the scope the dispatch needs, and only this job holds it.
It runs one script of the branch's `.github/scripts` and builds and runs nothing else.
That script reads nothing of the tree outside `.github/scripts`, so a sparse checkout of `.github` is the whole checkout the job needs.
The proof job runs the branch's scripts, the binaries it builds and a kind cluster, so it keeps the workflow's `contents: read`, names no token in any step, and its checkout persists none.

The step's limit is 42 minutes, set while the script waited for the whole run: worker-image.yaml's build job allows 30 and its attest job 10, which left 2 for runners when both jobs ran to their limits.
The script now waits for the build job alone, so the limit leaves 12 for runners.
A reused run was dispatched before the step started, so waiting on it takes no longer than waiting on a run the step dispatches.
The dispatch that captured .github/scripts/testdata/dispatch-worker-image, run 47550988866, had completed when it was read 19 minutes after it was dispatched (17:59Z and 18:18Z on 2026-12-05).
The job's 45 minutes add the checkout's 3.
The job runs on ubuntu-24.04-arm, as the select job does, since it builds nothing and waits on GitHub's API.

The build job's concurrency group is the built commit ([above](#why-the-build-is-grouped-by-commit-and-never-cancelled)), so a dispatch at a commit another run is building waits for that build.
A kind proof dispatched on main is such a dispatch beside `release.yaml`'s build of main's head, and that section says how the two end.

