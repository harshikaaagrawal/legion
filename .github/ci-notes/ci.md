# Notes for the CI router and its filters

The derivations and the history of the CI router, `.github/workflows/ci.yaml`, and of the
path filters its `changes` job selects jobs by. The filters were a file of the repository,
`.github/ci-filters.yaml`, until the changes job began to compute them when it runs (the next two
sections say how); the sections after them stood beside that file's filters, in the order its
comment blocks stood, and each says why a job reads what its gate in `.github/ci-gates` declares.
The router's sections follow them. Each `# why:` line of ci.yaml names the section that holds the
derivation or the record its step, its job or its key rests on. In ci.yaml a comment block of at
most two lines stays where it is, beside the pattern or the step it is about, until ci.yaml stands
at the byte limit `.github/scripts/check-workflow-files.sh#LIMIT`: then a derivation of two lines
moves here too, as that check's refusal says, and its place keeps a `# why:` line. A value's own
arithmetic stays, and so does a comment inside a `run:` body, which is shell and stays with its
command.
In the text moved here, "this file" and "this workflow" refer to `.github/workflows/ci.yaml`,
where every one of these comments first stood, the filters' comments among them, and a section
that names a pattern of `.github/ci-filters.yaml` names what the filter selected then.

## The changes job computes its filters when it runs

No file of the repository holds a filter. The changes job checks out the tree the run tests (a
pull request's merge with its base, a merge group's head), installs Go and the Bun workspace, and
runs `.github/scripts/ci-filters-generate.sh`, which runs `.github/scripts/check-ci-filters.sh
generate` and writes every filter into the runner's temporary directory; its one
dorny/paths-filter step reads that path (an expression with no colon, which the action reads as
the path of a file, `isPathInput` in its src/main.ts, and opens with `fs.readFileSync` from the
workspace). The job uploads the filters as computed (`ci-filters.computed.yaml`) as the run's
`ci-filters` artifact: the lint job holds them to the tsc programs and the image builds
(check-ts-filters.sh, check-image-trigger-paths.sh), and the test job's filter-check and
router-outputs harnesses read them. A script run by hand computes them with
`.github/scripts/check-ci-filters.sh generate <file>`. Each output of the job but ref_is_main
reads its one paths-filter step, and rule 19 of .github/scripts/check-ci-filters.sh refuses an
output naming a filter no gate declares. On pull_request
dorny/paths-filter reads the file list from the API, a rename read as the delete of the old name
and the add of the new one; on a merge group it diffs, with git, main's commit under the group to
the group's head_sha (#the-commit-a-change-is-measured-against). A dispatched run
computes the file too: a dispatch of a branch diffs its commit with its merge base with main
(.github/ci-notes/ci.md#what-the-filter-step-diffs-on-a-dispatched-run), and a run that selects
every job filters nothing.

A change to the computation itself - the engine or the shared read table under .github/scripts,
the two scripts that run them, or a file they read such as package.json (the generate mode lists
them) - can make many filters select less while no filter selects the change: a read dropped from
a helper every Bun gate shares narrows two dozen filters, and the committed file used to show that
drop because every filter named the file. So when the run's base commit is known (the commit the
change lands onto: a merge group's merge base with main, the first parent of a pull request's merge commit, a
dispatched branch's merge base with main, #the-commit-a-change-is-measured-against, which the
generation step hands the script as `CI_FILTERS_BASE`) and the change touches one of those files,
the script computes the base tree's filters too, with the base tree's own engine, and each filter whose
patterns differ is `'**'` in what the paths-filter step reads: every job whose selection the change
could have moved runs. Each such filter is printed in the step's log and summary with the patterns
only one side has. A base tree whose filters cannot be computed makes every filter `'**'`, as a
failed computation does (below). A
change that touches none of those files is not compared, and costs no second computation. When
the base is a commit a push to main left, the job restores the filters that push's own generation
computed (`CI_FILTERS_BASE_COMPUTED`), and the script reads them in place of generating the base
tree again (.github/ci-notes/ci-caches.md#the-two-entries-the-changes-job-restores).

When the computation fails for any reason - a step before it that failed (the Go install, Bun's setup
and the install each run with `continue-on-error`), a go command that cannot run, a gate file or a `//ci:` line that cannot be
read, a run past five minutes - the script writes instead a file in which every filter the changes
job hands on is `'**'`, its first line `# FAIL-OPEN:` with the reason, and exits 0: every job
runs, as on a dispatch of main, and the paths filter's verdicts and the outputs stay one shape. The file's
names are the filters the changes job's outputs hand on, so it holds no filter a step reads out of
the list of matched filters (#one-list-for-the-test-jobs-step-gates); the script also writes
`every_filter=true` to its step's outputs, which makes that list `all`, so every such step runs
too. The run is
red all the same: the lint job's two readers of the filters refuse a fail-open file, whatever the
cause. The ci-filters job, which every filter then selects, fails as well when the cause is the
engine's own (a go command, a gate file, a `//ci:` line), but not when it is the Bun install or the
TypeScript listing, which only the changes job runs. The lane term still holds the slow
suites back on a pull request that carries no `lane:<output>` label, as it does when their
filters match; the merge group runs them.

The job keeps no Go cache: its key was exact, so each pull request's first run and every merge
group missed it, and each miss saved 895 MB. It installs Go from go.dev's archive with
.github/scripts/go-install-archive.sh rather than actions/setup-go, which spent 4.1 s of its 7 s
copying the unpacked toolchain into the runner's tool cache, which no later job on that runner
reads (the script's header). Its checkout starts from main's objects, which a push to main leaves
in the cache (.github/ci-notes/ci-caches.md#the-two-entries-the-changes-job-restores), and fetches
only what the run's commit adds to them. The generation starts its TypeScript listings
(`.github/scripts/ci_ts_listing.py#start`) before it loads the read table, and each run's
`go list -deps` as the table declares the run (`.github/scripts/ci_filter_coverage.py#start_early`),
both on threads at nice 10 (`.github/scripts/ci_filter_coverage.py#background_priority`), so they
run beside the load, which is one interpreter thread, rather than after it; the `go env GOROOT` of
`.github/scripts/ci_filter_coverage.py#toolchain`, once per module directory, runs on the table's
thread during the load, and the generation's other go commands run when the walk asks them. It
lists the programs with tsgo, TypeScript's native compiler, pinned in the root package.json
(`.github/scripts/ci_ts_listing.py#COMPILER`); the lint job's check-ts-filters.sh lists them again
with tsc, the typecheck's own compiler, and holds every listed block to what tsc lists, so a file
tsgo resolves differently fails that pull request's lint job by name. A bump of the pinned tsgo
that changes a listing fails the same way, on the pull request that bumps it. The listing runs
`bunx --no-install` (`.github/scripts/ci_ts_listing.py#BUNX`), so a checkout whose node_modules
lacks the pin lists with a tsgo on PATH where there is one, and otherwise fails the listing,
naming the cause; either way it fetches no package.

On a 4-processor runner the generation spends about 7 s in the table's thread, 14 s of
processor time in go list and, with tsc, 11 s listing the dashboard's and the proof editor's
programs. Each piece alone gained nothing (3 runs each, run 45885103288 and earlier, every
output the same): the go list commands begun during the load slowed the load from 4.3 to 7.3 s
until their threads were lowered to nice 10, which left the step at 13.8 s against 14.3 s; tsgo
without the early listings left it at 13.8 to 14.7 s, the listings then waiting for the load as
before. Together the listing's processor time falls from 11 s to under 4 s, and the go list
commands take what the load leaves. On main's a36aa52d, whose table loads in about 7.5 s, the
step took 17.5 to 18.0 s with tsc and no early listings, and 14.3 to 15.5 s with both, five runs
of each in one window, every output the same (run 46108073231).

Why computed. The filters were one file every job's filter was in, and every pull request that
added a read, a test file or a package a job compiles edited it, most of them at the same lines:
of 433 open pull requests counted when this changed, 215 edited that file or the read table, and
most forward merges of main into one conflicted. Yet the lists it held were the read sets this
repository's check already computed: rules 1, 9 and 17 of the check held the file equal to them.
The hand-kept facts the sets are computed from are each in a file of their owner now: one file of
`.github/ci-gates` per gate, and a `//ci:` line beside each read a test makes outside its
package (.github/scripts/ci_filter_sources.py). Two pull requests that each add a read of a
different test, or a gate of a different job, edit different files.

## How a filter is computed

Each filter is every file its job reads: the package and what its tests, typecheck and build read
outside it; the composite actions the job installs its tools through; for Go, the closure of the
packages the job compiles (`go list -deps -test`), the targets of the go commands its tests start,
and the module files of the workspace the build runs in, whose go.mod files move the versions it
compiles; ci.yaml, since a job reads its own definition; and the job's own file of
`.github/ci-gates`, which its filter is computed from. A gate on a job's own `if:` reads what each
gate on one of that job's steps reads too, since the step runs only in a run the job's filter
selected: the test job's filter holds every harness its steps test.

The files become patterns in three forms (ci_filter_coverage.compressed): `<dir>/**` for a
directory whose every file but its Go test files is read, `<dir>/*` for such a directory's own
files, and the path itself otherwise. The directory forms select a file a change deletes there,
which a filter must: the change that deletes a source of a package a job compiles starts that
job. Then `!` patterns keep the filter off every Go test file those forms select and the job does
not compile - another module's, another package's, a tagged live one, a `//go:build race` one -
in two forms, `!<tree>/**/*_test.go` where no test file the job reads is under <tree> and
`!<path>` where one is. dorny/paths-filter v4.0.3's `some-with-excludes` quantifier matches a
change to a filter when one of its patterns without `!` matches and none of its `!` patterns does.
Each generated filter is checked against its own read set before it is written: what its patterns
select among the repository's files must be exactly those files.

Three kinds of file join a filter beside its job's reads. A PUSH_WORKFLOWS workflow joins the
filter rule 8 pairs it with, since a workflow that does not name itself never runs on a change to
itself (docs-pages.yaml in docs). Every file a TAG_RUNS tag step reads joins the filter of the job
that runs that package's untagged tests (rule 15). And a filter that ci_ts_programs.py's LISTED
names holds, in a block between a `# BEGIN listed` and a `# END listed` line, the files of its
tree that its sources' tsc programs compile or bundles load, which the changes job lists with Bun
(.github/scripts/ci_ts_listing.py).

`worker_image`, `browser_image`, `pgvector_textsearch_image` and `merge_window_image` are the
image filters kept by hand. Each has its own file in `.github/ci-gates` (`EXCLUDED = excluded(...)`).
The image check, .github/scripts/check-image-trigger-paths.sh, proves each filter covers every file
its image build reads. The .dockerignore drops packages/daemon's test files as it drops
packages/envoy's, and every testdata directory
(.github/ci-notes/ci-job-worker-image.md#why-the-filter-leaves-out-daemon-test-files-and-testdata).
The filters' `!` patterns drop what the .dockerignore keeps out of the build context.

A sentence below that says a filter "names" a path, or holds an anchor, describes the committed
file this computation replaced; what a job reads is its gate's, and the filter follows from it.

## Why the filters were one file, and the steps they stood in

History: what the filters file was before the changes job computed its filters. The path the
step hands the action is still a plain scalar for the reason below, and the environment-variable
cap it records is why no filter goes back into a workflow's own text.

Every path filter `.github/workflows/ci.yaml#changes` job selects jobs by, in one file.

That job's one dorny/paths-filter step hands .github/ci-filters.yaml's path over as its `filters` input, and
the action reads the file off the disk against GITHUB_WORKSPACE. It takes the input as a path
only when the text holds no newline and no colon (the action's `isPathInput`), so the value
there stays a plain scalar: a block scalar or a quoted path with a colon in it would be read as
inline YAML and the step would fail. On a pull request that job checks out .github/ci-filters.yaml and no
other, paths-filter reading the changed-file list from the API and the filters from the
tree; on a merge group it has the whole clone, which the git diff of base_sha..head_sha needs.

Why the data is a file and not the workflow's own text. Actions hands a step's input to the
action as one environment variable, INPUT_FILTERS, and Linux caps one such string at 131,072
bytes (MAX_ARG_STRLEN). The whole block in one step came to 137,498 bytes once rule 17's
generated `!` patterns were written into it, and the job then failed to start at all ("An
error occurred trying to start process ... Argument list too long", dispatch://INFRA-1413).
The filters were declared in three steps for that, each string its own YAML document, and a
rule of .github/scripts/check-ci-filters.sh refused a string that came near the cap again.
That rule is retired now that the steps are one: the path handed over is about thirty bytes,
and no such cap reaches a path. One document also means one set of anchors, so a group the steps' filters
shared is written once here, where each was written out again in every step that named it - a
YAML anchor reaches no further than the string it is in.

The text below is what the changes job's steps carried until the filters became one file, kept
as it stood, so its present tense describes that layout. The exceptions are the lines that
pointed at a comment this change removed, or at a line number that moved, which now name what
they meant. A line that names the second or the third step's comment keeps its words: that
comment is the paragraph of this block that begins "The second of the three filter strings" or
"The third of the filter strings".

The second of the three filter strings. Actions hands a step's input to the action as one
environment variable, and Linux caps one of those at MAX_ARG_STRLEN, 131,072 bytes: the
whole block in one step came to 137,498 bytes once the generated `!` patterns were
written into it, and the job could not start at all ("An error occurred trying to start
process ... Argument list too long", dispatch://INFRA-1413). So the filters are declared
in more than one step, each string its own YAML document; the third step's comment says
why there are three. Which filter is in which step is
grouping, not meaning: the split keeps every filter that shares a group with another in
the step that holds the group, so only the seven cheapest groups are written twice, and
rule 18 of .github/scripts/check-ci-filters.sh refuses a string that comes near the cap
again. dispatch_browser and envoy_infra_go moved here from the first step when main's
own test files grew that string past the margin: they share the Dispatch server with
three filters that stayed, which is the seventh group, and the first step's remaining
filters are the ones whose generated blocks grow with every test file packages/daemon
gains. contracts went the other way in the same pass, to leave the two strings the same
distance from the margin: it carries no generated block, so the bytes it moves are bytes
that stay put. Each output above names the step its filter is in, which rule 19 of that
check holds it to.

The third of the filter strings, for the reason the second's comment gives: the second
came within rule 18's margin again once envoy_go_race carried a generated block of its
own, when search_text_test.go's read narrowed from packages/envoy/** to the Markdown it
opens, and the first had no room for a filter either (dispatch://INFRA-1413). The three
race lane filters are here, and so is envoy_client, which the first step had no room for
once main's new test files grew its generated blocks, and so is private_names_port, whose
generated block names every migration test of the daemon's store and grows with each one
main adds, and so are envoy_go and its fast half (envoy_go_checks then, envoy_go_build now), which the second step had
no room for once envoy_go's filter took the two contract paths the API's window tests read,
which its step runs plain, beside main's own growth of that string. They share no group with
a filter of the other steps but ci_router, go_workspace, bun_install and legion_command,
which this string writes again. Seven more filters moved here when main's growth and the
spec-check filters took the second string to 98,525 bytes, past the margin:
broker_multiprocess, formal_models, envoy_smoke, worker_image, ci_filters, tool_fallback and
ci_images, which need no group but ci_router and go_workspace. With them and envoy_go's two
filters here, each of the three strings has 25,000 bytes or more of room to rule 18's margin
again.

filter_verdicts above is one object over the three steps, the shape .github/scripts/ci-ok.jq
reads. A GitHub expression can build no object from three, so jq merges them here. A
name more than one step holds is a group written out again, which
.github/scripts/check-ci-filters.sh holds to the same patterns in each, so its verdict
is the same in each; rule 19 of that check refuses a filter an output of this job names
in two steps.

Each output names the step its filter is declared in. There are three of them because
Actions hands a step's input to the action as one environment variable and Linux caps
one of those at 131,072 bytes (the comments above the second and third steps say what
that cost here); rule 19 of .github/scripts/check-ci-filters.sh refuses an output naming
a step that does not declare its filter, so an output and its step cannot drift.

The groups the filters below share. Each is the first step's list pattern for
pattern, written again because a YAML anchor reaches no further than the string it
is in and each step's is a string of its own; each one's own list in .github/ci-filters.yaml says
what the group is. Rule 18 of .github/scripts/check-ci-filters.sh refuses a pair
that drifts apart. The group dispatch-memory, dispatch-multiprocess and
dispatch-two-builds share moved here whole instead, since no filter of the first
step names it.

The Dispatch server, this step's copy of the first step's group: dispatch_browser
builds it for the browser suite and envoy_infra_go for the permissions live test,
and both filters are in this step, while daemon_go_tests, plugin_pack and docs name
the group in the first one.

The groups the filters below share: the first step's list pattern for pattern,
written again because a YAML anchor reaches no further than the string it is in.

## ci_router: ci.yaml, which every gate filter but ci_filters names through

ci.yaml, which every gate filter but ci_filters names (ci_filters names it through `'.github/workflows/**'`): every job's `if:`
is in this file, so every job reads it - which is why ci_job_reads.py declares
CI_SELF on every gate. Each gate filter also names the `ci-job-<job id>.yaml` file
holding its own job's steps, and the gate's own file of `.github/ci-gates`, so a change to one of those files selects that job
alone. This entry stays beside them because a change to ci.yaml does reach every
job: dropping it would make each job's `if:` test a second output of changes, which
.github/scripts/ci_filter_coverage.py refuses (a job's `if:` tests exactly one), and
an output written as a disjunction instead would select exactly what this pattern
selects. The anchor is on the glob rather than on the list, since envoy_smoke and
worker_image name it too and the image check, .github/scripts/check-image-trigger-paths.sh, reads those two as flat lists.

## daemon_envoy_deps: The airlock's rules, its decision and its header swap

The airlock's rules, its decision and its header swap. Not the whole tree: lean/
holds the model, which formal-models reads, and testdata/ the fuzz seeds and
the mutant patches, which the proxyrules package's own tests read - the daemon
compiles that package without running them.

## daemon_envoy_deps: The daemon reads the Envoy session timings (heartbeat

The daemon reads the Envoy session timings (heartbeat, live window, claim
staleness and the listener call's attempts) through this one public package: it
is a module of its own, so Go's internal rule bars it from internal/contracts,
where the generated values are.

## legion_command: The broker's OAuth wire types: packages/envoy/internal/cipherclient

The broker's OAuth wire types: packages/envoy/internal/cipherclient (legion_command's `'packages/envoy/internal/cipherclient/*'`)
imports them, so `go list -deps ./cmd/legion` lists this package and the anchor
was one package short of its own definition until this line. Every other filter
naming this anchor already named the package through a second pattern of its
own (docs' own broker list, listener_command's, which go_notices takes), so the
line adds the package to no other filter's meaning.

## legion_command: packages/envoy/migrationid is the identifier rule the daemon's embedded

packages/envoy/migrationid is the identifier rule the daemon's embedded
migrations are held to, in the envoy module so both sets keep one rule.

## legion_command: The one public door onto the generated Envoy session

The one public door onto the generated Envoy session timings the daemon's
liveness and notice rules read: it sits in the envoy module because the
daemon, a module of its own, cannot reach internal/contracts, where they are.

The doors onto the readers of a message name's two forms and onto the
nats-server versions the daemon refuses, for the same reason.

## daemon_go_tests: The daemon-go job: what its two Go steps read together

The daemon-go job: what its two Go steps read together — the plain step, which
tests every package of packages/daemon but the five concurrent ones, and the race
step, which tests those five — so the filter covers the whole module's closure,
and what the Stage 1 proof, ci-job-daemon-go.yaml's "Stage 1 live proof" step, builds and sources. The
packages they compile, the Dispatch server `packages/daemon/internal/testbuild/testbuild.go#buildEnvoy` builds
for `packages/daemon/internal/daemon/outbox_scratch_dispatch_test.go#startScratchDispatchOn`, and what their
tests read outside the daemon: the contracts fixtures `packages/daemon/internal/apifixture/apifixture.go#Path`,
`packages/daemon/internal/api/state_golden_test.go#golden`,
`packages/daemon/internal/intake/intake_test.go#TestEnvoyGoldenSubjectsReachTheirRepositorysConsumer` and `packages/daemon/internal/intake/intake_test.go#TestAWorkflowRunEnvelopeIsNoFact`
read, the agents `packages/daemon/internal/prompts/roles_test.go#TestEveryTaskAgentARolePromptDispatchesIsShipped`
stats, and the examples and docs its tests hold to the code
(`packages/daemon/cmd/legion/config_example_test.go#stageShippedExample`,
`packages/daemon/internal/config/controller_test.go#TestLoadControllerReadsTheShippedExample`,
`packages/daemon/internal/config/kubernetes_test.go#operatorRoutePod`).
It also names the forced-order steps' script, packages/envoy/scripts/forced-order.sh,
and the hooks under packages/envoy/internal/testnats/testdata/hooked that the script
patches nats-server with.
No bun_install and no skills/** - this job reads no page of skills/: the tests of this
suite that packed the two plugins - and so
resolved the root manifest, the lockfile and the patches - or staged each plugin's
partition of skills/ with the prepack script are the plugin-pack job's now, and
this job installs nothing (dispatch://INFRA-1413, A4).

The list is the one the test job's filter used to name through this anchor while
it gated nothing of its own; it is now the daemon-go job's own filter, so a change
a Go test cannot see no longer runs 1,083 s of them (dispatch://INFRA-1413).

## daemon_go_tests: pi-legion's agents: internal/prompts/roles_test.go stats `agents/<name>.md`.

pi-legion's agents: `packages/daemon/internal/prompts/roles_test.go#TestEveryTaskAgentARolePromptDispatchesIsShipped`
stats `agents/<name>.md`.
With its manifest, which the Stage 1 proof (ci-job-daemon-go.yaml's "Stage 1 live proof" step) reads, they are the files of
pi-legion this suite reads. The pack and prompt probes, which read the rest of
it, are the plugin-pack job's.

## plugin_pack: The plugin-pack job: internal/daemon's three tests of

The plugin-pack job: internal/daemon's three tests of PLUGIN_PACK_TESTS
(.github/scripts/ci_job_reads.py) — the one that packs packages/pi-envoy and
packages/pi-legion with `bun pm pack` and loads the two tarballs, and the two prompt
probes of agentmodels_omp_test.go, one of which lays out the prompts this checkout
ships as the release lays them out. The step runs those tests by name and compiles
the package they are in to do it, so this list is that package's test closure -
packages/daemon, the Dispatch server internal/testbuild builds for
outbox_scratch_dispatch_test.go, and the envoy packages internal/daemon imports -
and what the three read: the two plugin packages, everything their prepack builds
each bundle from, the skills it stages, and the frozen install that prepack builds
against, the lockfile included. Those reads are why the job exists: while these
tests were daemon-go's, bun.lock and skills/ were on that filter and a change to
either ran the daemon's whole Go suite (dispatch://INFRA-1413).
No Stage 1 script, no uv and no NATS images: those are daemon-go's steps, not this
one's.

## claude_envoy_build: What packages/claude-envoy/scripts/build.ts and scripts/verify-build.sh

What packages/claude-envoy/scripts/build.ts and scripts/verify-build.sh read, which
is every file the published plugin is built from: the claude-envoy job runs them,
and so do two steps of the tooling-checks job - its verify-build step, which runs the same
command (packages/claude-envoy/scripts/verify-build.sh), as release.yaml's
claude_envoy_build does, and its build-input-list step, which runs
packages/claude-envoy/tests/build-inputs.test.ts. What only the whole claude-envoy
job reads is in the claude_envoy filter rather than here: the tooling-checks job runs
that job's lint and typecheck in no step, and no other test of the package.

## claude_envoy_build: release.yaml's version arguments are held to the build inputs

packages/claude-envoy/tests/build-inputs.test.ts's test ".github/workflows/release.yaml's
$CLAUDE_ENVOY_VERSION_ARGS carries the build inputs" holds release.yaml's
$CLAUDE_ENVOY_VERSION_ARGS equal to scripts/build-inputs.txt, so a change to either
must run both jobs.

## claude_envoy_build: Its src/broker-credential.ts imports @legion/cipher-client

Its src/broker-credential.ts imports @legion/cipher-client (brokerTokenClient from its
/environment module, chooseSignIn from /signins and isFinalRefusal from /token-client), whose exports
map every entry to `./src/<module>.ts`, so a build compiles that package's seven
sources with envoy-client's. check-ci-filters.test.sh holds a hand-written list of
such pairs to this pattern, and ci_job_reads.py's envoy_client_dep is the one
place that declares the pair, which check-ci-filters.sh then holds to the filter.

## claude_envoy: tests/envoy-channel-server.test.ts holds the marketplace

tests/envoy-channel-server.test.ts holds the marketplace entry to this package's
own name, to no `version` of its own, and to a source range that leaves out the
0.0.0 placeholder and admits the first release. No step of the tooling-checks job runs that
test, so the entry is this job's alone.
The same test holds the Codex marketplace entry to the Codex package's name and
range.

## The Claude Envoy frozen Bun install budget

In the seven days ending 2026-12-03 at 04:30:20 UTC, the [slowest successful Bun install](https://github.com/cybermonklabs/legion/actions/runs/46971203955/job/143792159756) took 86.83 s.
The [longest measured remainder](https://github.com/cybermonklabs/legion/actions/runs/46735161915/job/142958587361) was 445 s outside the old Zsh and Bun steps.
In the throttled registry control, Bun kept complete archives but started an incomplete archive again from byte zero.
In the [controls for pull request #6900](https://github.com/cybermonklabs/legion/pull/6900), a slow install failed twice with a 40 s limit and passed with a 90 s limit.
A separate control showed that the 90 s limit still cuts a stalled install and lets it retry.
The 12-minute job limit fits the measured remainder, the 60 s Zsh limit, and both 90 s Bun attempts with their 5 s kill grace.
The remaining 25 s is not a limit on an individual Docker pull.

## contracts: The Go copies its tests hold the TypeScript to

The Go copies its tests hold the TypeScript to: src/dispatch-href.test.ts's "the Go
reader's table is the same table" and src/dispatch-text-references.test.ts's "the Go
reader's text table is the same table" read the Go reader's JSON tables,
src/dispatch-block-ref.test.ts reads pmdoc's block pointer and typed block id
tables, scripts/gen-go.test.ts checks every file scripts/gen-go.ts writes - the
Go contract, the Go copy of the tool specs, pmdoc's generated block schema, the server's copy
of the dashboard's pages file and contracts' own generated TypeScript - is current, and
src/dispatch-tools.test.ts reads that Go copy of the tool specs for the rule and the bounds
each tool states. Not pmdoc/schema, the
block schema those generated types are the shape of: this job generates that Go from
packages/contracts/schemas, and reads no file of pmdoc/schema itself.

## dispatch_api_types: The files the Dispatch API types are rendered from

packages/contracts/src/dispatch-api.generated.ts and dispatch-api-v2.generated.ts, the
Dispatch API's TypeScript types for /api/v1 and /api/v2, are in no commit: every
`bun install` renders each from its document, schemas/dispatch-openapi.json and
schemas/dispatch-openapi-v2.json, with scripts/gen-api.ts (the root package.json's
postinstall, which removes both when that render fails), and so does the
`typecheck` script of each package that compiles one, so two pull requests
that each add a route never edit one generated file; every CI typecheck runs after
the job's install. Only a type check reads them:
dispatch-api.ts and dispatch-api-v2.ts re-export them with `export type *` and every other
import of one is an `import type`, so Bun, `bun build`, Vite and Astro erase each of them.
A change to what a typecheck compiles there is a change to one of those files, so the gate
of every job whose tsc program holds the /api/v1 module declares them
(`.github/scripts/ci_job_reads.py#dispatch_api_types`), and the listing of a program gives
a module's document and the generator in the module's place
(`.github/scripts/ci_ts_listing.py#RENDERED`), so check-ts-filters.sh holds each
gate to them. The contracts package's own program holds the /api/v2 module, and the
contracts gate takes the whole package. The Go the documents are
emitted from is not named here: a change to it is judged by envoy-go-build's
`openapi --check`, whose gate declares that Go and both documents.

## guide_layout_files: The repository guides, every Markdown file under scripts/e2e/docs, every docs/testing/*.md rule and every docs/rollbacks/*.md file,

The repository guides, every Markdown file under `scripts/e2e/docs`, every docs/testing/*.md rule
and every docs/rollbacks/*.md file, the README among them, and every docs/rollbacks/sections/*.md
page, that scripts/semantic-line-breaks.guides.test.ts reads, the checker it spawns and the test
itself: the guide-layout step's filter, guide_layout, is them, and the tooling-checks job's filter
names them too, since a job's `if:` tests one changes output and that step runs in no job the
tooling_checks filter did not select. No other step of the job reads a guide, a script document,
a testing page or a rollback file, so the step's own gate is what keeps it off every other change.

## release_push_test: One filter per `*.test.sh` step of the test job: that

One filter per `*.test.sh` step of the test job: that harness and the script it
tests, so the step runs when either changes and skips when neither does. Each is
anchored and named again by the `test` filter, which is what selects the job
the steps run in: a job's `if:` may test one changes output only, so the job's own
filter has to match whatever any of its steps' gates match, and the step's gate
then decides which of them run. Every one of them names this file and
ci-job-test.yaml, as every gate does, and the harnesses under .github/scripts name
test-lib.sh, which each of them sources for `check`, `is` and `summary`.
Before these the job's filter carried one pattern, '.github/scripts/*', for all of
them: a change to any one script ran every harness, and 28 of the 66 commits that
touched that directory since 2026-10-01 changed no Go file (dispatch://INFRA-1413).

## release_push_test: The rule file release-push.sh reads beside itself

`.github/scripts/release-push.sh#leak_guard` finds .github/private-names.toml
beside itself and runs gitleaks with it, and
`.github/scripts/release-push.test.sh#leak_rules_into` copies it into each
fixture checkout it runs a copy of the script from.

## test: The test job: the script harnesses and the Bun suites of scripts/

The test job: the script harnesses of the `release_push_test` to `go_test_step_expansion_test`
filters and the Bun suites of scripts/. Its plugin build, changelog check, guide-layout step,
lints and typechecks are the tooling-checks job's, with the tooling_checks filter, so they come
back on every push while these tests run in the merge queue
(.github/ci-notes/ci.md#what-the-tooling-checks-job-runs). The daemon's Go tests are the
daemon-go job's now, and daemon_go_tests, which this filter used to name through its anchor, is
that job's own filter.

It names every harness group (`*release_push_test` to `*go_test_step_expansion_test`), because a
job's `if:` tests one changes output and nothing runs in a job that is not
selected: the groups decide which steps run, this filter decides whether the job
they are in runs at all.

## test: The workspace of the one go command left here - the listener

The workspace of the one go command left here - the listener build
scripts/e2e/lib/held-port.test.ts starts - and of the setup-go that installs the
Go for it (packages/daemon/go.mod). The `legion` build of the private-name port
harness, which put that binary's whole closure on this filter, is the
private-names-port job's now, with the private_names_port filter.

## test: Both keyed-write harnesses read the route answers

Both keyed-write harnesses read the route answers from the generated API
document: packages/envoy-client/test/keyed-layer.ts and route-answers.ts, whose
`document` reads packages/contracts/schemas/dispatch-openapi.json, which the
Bun suites of scripts/dispatch and scripts/e2e/lib this job runs import by path.

## test: Each harness step's own gate, named here so the job runs

Each harness step's own gate, named here so the job runs for the change that
makes one of those gates true. The engine adds each step gate's reads to its job's filter
(ci_filter_coverage.gate_read_sets), so the test job's filter holds every harness its steps test.

## tooling_checks: The tooling-checks job: the Claude Code plugin build, the changelog

The tooling-checks job: the Claude Code plugin build, check and pack, the plugin's build-input
list check, the changelog fragments' render check, the guides' layout step, the typecheck of the
guide checker and its tests (scripts/tsconfig.guide-layout.json), and the lints and typechecks of
scripts/dispatch, scripts/github-apps, scripts/sessions, scripts/approval-eval and
scripts/e2e/lib, with the TypeScript drivers in scripts/e2e beside it. This filter names what
these steps read and none of the test job's harness groups, which stay on the `test` filter.

## tooling_checks: The guides' layout step's own gate, named here so the job runs

The guide-layout step's own files: its gate is the guide_layout filter, and a guide-only
change has to select this job for it, since a job's `if:` tests one changes output and a
step gate decides nothing in a job that was not selected.

## guide_layout: The guides' layout step of the tooling-checks job (ci-job-test.yaml's

The guides' layout step of the tooling-checks job (ci-job-test.yaml's
"Check the guides' semantic line breaks"), gated on exactly the files that step
reads, which the guide_layout_files group holds and the job's own filter names too.
The job's other steps read none of the guides, so a run that changed none of them skips
that step.

## docs: docs/site's typecheck, screenshots and build, with the sources its reference

docs/site's typecheck, screenshots and build, with the sources its reference
generators and its screenshot harness read. docs-site.yaml holds those steps, and
both the docs job here and docs-pages.yaml's build job call it. docs-pages.yaml
builds and publishes main's site on the pushes this same list selects: its
on.push.paths, which check-ci-filters.sh holds equal to this filter, so the list
names all three workflow files. The docs job is selected like any other job: no run of ci.yaml
is a push to main.

## go_notices: lint's notices step: the Go packages it loads for every

lint's notices step: the Go packages it loads for every release target (`legion`,
the listener, the agent-secrets binaries and client, every envoy-infra command), the
workspaces they build in, the target lists, the script holding the loops and the
notices script it runs per target. Every Go and module file of the repository is in
it because scripts/go-third-party-notices.sh reads each target's `go list -deps`: a
new import changes the notices with no module file changed.
The same filter gates lint's release path check, which runs after that step's module-cache
restore: it asks `go list -deps` of each legion target as the notices step does, and reads
release.yaml, release-push.sh and release-build-legion.sh besides, which the filter names for it
(.github/ci-notes/release.md, "The Go legion's version arguments and the command that prints its
envoy packages").
It also gates lint's step "Dispatch reaches Envoy through public packages", so it names that
step's configuration, module notes, package list, `cmd/dispatch-modules`, `GolangciVersion` pin
and mode script (.github/ci-notes/ci.md#dispatch-reaches-envoy-through-public-packages).

## go_notices: The step loads each release target's packages and writes

The step loads each release target's packages and writes their notices; it runs no
test, and no package directory it loads under packages/envoy/internal holds a
Markdown file. The 230 that ride in today are the pmdoc parser's corpus
(internal/dispatch/pmdoc/testdata), which only the jobs that run pmdoc's tests
read, so a guide or a corpus case written under packages/envoy/internal starts no
notices build (dispatch://INFRA-1413's A2).

## sessions_script: The session message-wait suite's own job: the suite

The session message-wait suite's own job: the suite, the script it spawns, and the
Bun that runs both. No install: the two import node: builtins and bun alone, so no
lockfile and no workspace manifest is an input of this job. The lint and the
typecheck of the same directory are the tooling-checks job's, which the tooling_checks
filter names scripts/sessions for.

## pi_legion_build: the skills' guard and what it reads

pi-legion-build runs src/skills-guard.test.ts too, so its gate (.github/ci-gates/pi-legion-build.py)
declares what pi_legion's declares for it beside the skills: the daemon's prompts, whose skill://
links the guard resolves, and the Legion guides under docs/site's docs, which it reads. A change to
any of them selects the job, so a skill or prompt change that breaks the guard fails on the pull
request, not first in the merge queue.

## pi_legion: The Dispatch e2e client that scripts/skill-scenarios/seed.ts imports

The Dispatch e2e client that scripts/skill-scenarios/seed.ts imports from
@legion/dispatch-e2e/api: the suite reaches it (rig-isolation.test.ts names
e2e/run-server.sh, and the seed.ts it names imports e2e/api.ts), and pi-legion-build's
typecheck compiles it, a program that holds six modules of this directory (api.ts,
harness-ports.ts, harness-broker.ts, harness-processes.ts, harness-real-broker.ts
and harness-signin.ts), so both filters name the directory rather than the two it
reached when this entry was written.

## dispatch_ui: The dashboard's and the proof editor's fast checks (dispatch-ui)

The dashboard's and the proof editor's fast checks (dispatch-ui): what their lint,
typecheck, unit tests and the dashboard's build and asset checks read. No Go and no
Dispatch server: the job runs neither.

## dispatch_ui: The script whose `references)` arm lists the references lane's spec files

The script whose `references)` arm lists the references lane's spec files,
.github/scripts/dispatch-browser-shard-suite.sh: packages/dispatch/e2e/__tests__/reading-walk.test.ts
reads that list out of it and fails on a reading spec the lane does not name, so a change to
that list runs the job that runs the test. packages/dispatch/e2e/__tests__/pull-request-lane.test.ts
reads its `full)` and `pull-request)` arms too, and fails when the full lane, which replaces the
pull-request lane on a run that selects it, would not run every row of the pull-request lane, so a
change to either arm runs that test as well.

## dispatch_ui: The one markdown fixture table, read through `web/src/__tests__/pmdoc-fixtures.ts`

The one markdown fixture table, read through `web/src/__tests__/pmdoc-fixtures.ts`'s
pmdocFixtures, whose path is that file's TABLE_PATH, by the three suites this job runs over it:
features/refs/fixture-table-readings.test.ts,
markdown-engine.test.ts and markdown-surfaces.test.tsx. The dispatch-browser job
declares it too, for the browser rows that import the same module, but that job
runs no unit test.

## dispatch_ui: The dashboard's tsc program compiles @legion/envoy-client's

The dashboard's tsc program compiles @legion/envoy-client's sources, and its e2e
helpers' test/fake-dispatch with them, through the workspace's "bun" export
condition, so check-ts-filters.sh holds this filter to both. The two suites of
`e2e/__tests__` that import it, `packages/dispatch/e2e/__tests__/delivery-live-probe.test.ts#startFakeDispatch` and
`packages/dispatch/e2e/__tests__/local-instance-support.test.ts#startFakeDispatch`, run in the
step "Test dispatch harness" of .github/workflows/ci-job-dispatch-ui.yaml's dispatch-ui-harness
job and in no other, so that read is this gate's (ci_job_reads.py's dispatch_ui).

## dispatch_browser: The browser suite (dispatch-browser), which .github/workflows/dispatch-browser.yaml

The browser suite (dispatch-browser), which .github/workflows/dispatch-browser.yaml
holds: the shards, the three `-alone` projects, the two-process job, the
fake-embedder job, the ask-card job, the visual review and the merge job.
Every entry is something a
browser row reads: the dashboard and its contracts, the Dispatch server its harness
builds, and the two workflow files that hold the steps. The retired `dispatch` job's
filter also held three fixture sets whose only readers are the dashboard's and the
proof editor's unit tests, and they are not here: dispatch-ui's filter names all
three, and with the dispatch_browser_pr output ungated on a pull request they would
start the lane's shard machines and the merge job for a fixture-only change. The
dispatch_browser gate (browser_gate in .github/scripts/ci_job_reads.py) declares this
suite's reads, and the changes job computes this filter from them. Both gates start
with browser_gate. The full gate also keeps packages/envoy/internal/cipher/store/**.

## dispatch_browser: dispatch_ui's set, which the SPA and the e2e helpers load,

dispatch_ui's set, which the SPA and the e2e helpers load, with the bundle of the
dispatch command its rows spawn through `packages/dispatch/e2e/dispatch-cli.ts#dispatchEntry` and `packages/dispatch/e2e/dispatch-cli.ts#runDispatch`, dispatch_two_builds_go's
set (ci_ts_programs.py, LISTED, says why). Its jobs' contracts build
(`build:dispatch`) compiles nothing outside the first.

## dispatch_browser: The workflow that holds every browser step, which this job

The workflow that holds every browser step, which these jobs read as their own
definition - the place every other job of this file gives to its own
`ci-job-<id>.yaml`, so a change to it selects these two jobs and no other gate's: the
reference rows' preview, dispatch-references, which gates nothing, names it in a filter of its
own, whose patterns .github/ci-gates/dispatch-references.py keeps by hand. ci.yaml's
dispatch-browser-pr job runs its pull-request lane on an ordinary pull request
(.github/ci-notes/ci.md#what-the-lane-input-reads). Its dispatch-browser job runs the full lane, every
project and the two-process job, in the merge group, on a dispatched run and on a
pull request carrying `lane:dispatch_browser`, which is the lane the
nightly (.github/workflows/dispatch-browser-nightly.yaml) calls. So a worker who needs the
whole suite's result before the merge can put it on a pull request with
`lane:dispatch_browser`, and the group is where a change to that file meets it before main
anyway. The nightly itself is not in this list:
no step of this suite reads it, which rule 9's second direction refuses, since
the lane's shard machines and the merge job would start over a change no row sees. It
is a read of the ci_filters gate instead, so a change to it re-runs this check,
which holds this filter and that gate together.

## dispatch_browser: The memory and CPU sampler the shard and alone jobs'

The memory and CPU sampler the shard and alone jobs' browser steps start and read
back, the reading of the lanes' PostgreSQL those two jobs run before the suite,
the script the merge job runs to take each leg's newest attempt, and the script
that makes the merge job's two reads of its own run, which reads this run's own
attempt's jobs and says a refused blob download was a refused read. Beside them,
the twelve scripts that hold the bodies of the shard, the alone, the visual and the
merge jobs' steps: the shard job's wait for the file store it starts, its
browser step and the record of what that run left behind, the alone job's
browser step and its own record step, whose text differs from the shard job's
because no file store runs on that machine, the visual job's run against the
baselines, and the merge job's merge of the legs' blob reports, its four
readings - the rows, the flake rate, the leg exits and the row durations - and
the verdict that fails the job on a red leg or a failed row. The Playwright
install both jobs ran stood here too, with the pinned apt list it installed, the
key their apt archive cache was read under and the check that the list had not
fallen behind Playwright: those two jobs run in the image this repository builds
now, which carries the browsers and their host packages, so all four files are
gone (dispatch://INFRA-1443).

## dispatch_browser: The file store's one-collection rule, which the shard job's wait script and its check step run

The file store's one-collection rule: .github/scripts/dispatch-browser-wait-for-store.sh,
which the shard job's step "Wait for the S3-compatible server" runs, runs its prepare and its
check, and the step "Check that no write grew the file store" after the browser step runs its
check again. internal/tests3 embeds the same file for the Go tests' server, which envoy_go's
'packages/envoy/**' already selects.

## dispatch_browser: The container image the shard and alone jobs run in and

The container image the shard and alone jobs run in and everything that decides
which bytes it is: the row that pins its digest, the Dockerfile it is built from
and the workflow that builds it. A change to any of them changes what those jobs
run inside, so they run (dispatch://INFRA-1443). The row is named as the whole
file because a paths filter matches files and not rows, so any row change
re-runs the browser jobs; that is correct and cheap. The two-process and merge
jobs are on this same filter and run in no container, so an image change runs
them too, which costs a five-minute Chromium job and keeps one list rather than
two.

## dispatch_browser: The one markdown fixture table: the browser row each

The one markdown fixture table: the browser row each of the seven parity families
whose shapes the corpus holds keeps reads it through `packages/dispatch/web/src/__tests__/pmdoc-fixtures.ts#pmdocFixtures` and `packages/dispatch/web/src/__tests__/pmdoc-fixtures.ts#TABLE_PATH`
in `web/src/__tests__`: pmdocFixtures parses the file whose path is the new URL of TABLE_PATH. This
entry declares that read explicitly and selects nothing on its own: the
`*dispatch_server` anchor this filter takes already matches it through its
own 'packages/envoy/internal/dispatch/pmdoc/**', as it does the block schema
`packages/dispatch/e2e/engine-reading.ts#blockSchema` reads. Measured with ci_filter_coverage.changes_filters
and workflow_paths.PathsFilter under both quantifiers: this filter covers the
table with the entry and without it, where dispatch-ui's own entry for this same
path covers it only with, that filter naming no anchor that reaches the table.
Those three are named rather than cited by line: a citation into this file moves
with every comment added above it, and one entry's line number took four values in
two rounds that way.

## dispatch_browser: The list of the texts an upload refuses for the text alone,

The list of the texts an upload refuses for the text alone, which
`packages/dispatch/e2e/artifact-dry-run.e2e.ts#rows` reads, from the new URL
`packages/dispatch/e2e/artifact-dry-run.e2e.ts#textRefusalsFile` holds: that
spec runs each row of the list in each combination it runs, so a change to the
list changes the spec's rows. This entry alone selects the list for this job:
the `*dispatch_server` anchor this filter takes holds
'packages/envoy/internal/dispatch/api/*', which matches the files of that
directory and none of its testdata/ directory, and no other pattern of this
filter matches the list. Measured with ci_filter_coverage.changes_filters and
workflow_paths.PathsFilter under some-with-excludes, the quantifier the changes
job reads this file under: this filter covers the list with the entry and not
without it.

## dispatch_browser: What stood here was the file store's own image declaration

What stood here was the file store's own image declaration and the
pull-test-images action: no job of this suite pulls an image or runs a docker
command now, since a job inside a container can do neither. The shard job starts
the `weed` binary its own image carries instead, so neither file reaches it.
The real secrets broker e2e/broker-approval.e2e.ts approves a request on, the dev
OIDC issuer it trusts, and the seeding step that logs its service in and enrols its
pods: the packages `go list -deps ./cmd/cipherd ./cmd/dev-oidc-issuer
./internal/cipher/ciphertest/requestseed` lists in packages/envoy beyond the
Dispatch server's, which e2e/run-broker.sh builds in one `go build`.

## dispatch_browser_pr: The browser suite's pull-request lane shares the browser reads

The dispatch-browser-pr job calls the same workflow as dispatch-browser with the `pull-request`
lane: the same jobs over fewer projects and rows. Both gates start with browser_gate in
.github/scripts/ci_job_reads.py; the full gate also names packages/envoy/internal/cipher/store/**.
Each has its own generated `!` patterns and listed block. The ordinary pull-request lane has no
hold term and does not run beside a selected full lane
(.github/ci-notes/ci.md#the-browser-suites-two-outputs-one-per-lane).

## envoy_go: Its natslive step runs cmd/listener's natslive tests

Its natslive step runs cmd/listener's natslive tests, so its test build reads the
fixtures cmd/listener's untagged tests read (api_test.go), which this job must then
run as well (check-ci-filters.sh's rule 15).

## envoy_go: internal/dispatch/text/whitespace_fixture_test.go holds unicode.IsSpace to this

internal/dispatch/text/whitespace_fixture_test.go holds unicode.IsSpace to this
list, which packages/contracts holds goBlankPattern to: an edit of the list
alone must start both jobs, or the side it disagrees with stays green.

## envoy_go: The three jobs whose tag steps lean on this job's untagged

The three jobs whose tag steps lean on this job's untagged run of ./cmd/dispatch
and ./cmd/cipherd: each runs only what its tag adds, so a change that starts one
must start this job too (check-ci-filters.sh's rule 15).

## envoy_go: No job of envoy-go installs Bun

No job of envoy-go installs Bun. pmdoc's Go tests read the browser editor's answers from
testdata/engine-answers.json, which envoy-go-build checks.

## envoy_go_build: envoy's Go build, vet, format, generated-code and migration checks (envoy-go-build)

envoy's Go build, vet, format, generated-code and migration checks (envoy-go-build): the
format, generated-contract and pmdoc checks, the vet of the module as darwin compiles it,
the edited-migrations check, and the build and pack of the envoy commands,
with the tests of internal/dispatch/architecture/notes, internal/runnerlog,
internal/dispatch/specgraph, cmd/architecture-check, cmd/spec-check and cmd/ci-report,
whose one run this is (envoy-go's unit step leaves them out), the architecture-note check over
this repository's own notes through the composite action
.github/actions/architecture-check, and the spec-file check over its .dispatch/spec
through the composite action .github/actions/spec-check. gofmt -l . walks every .go
file under packages/envoy, and
the build step (`go build ./cmd/dispatch ./cmd/listener` and listenerwire's four envoy client
packages, queued in the job's pool right before the listenerwire step so its clients test reads
from the build cache the export data the build has written) and the darwin vet compile packages of
that module alone, as the two actions' builds of their commands do.

The job installs Bun and the workspace for the generated Go contracts check, "Check pmdoc
fixtures are up to date" (including `testdata/engine-answers.json`), and "Compare pmdoc's
reading with the browser editor's". The differential reads pmdoc's Markdown corpus at the base
and head with Go and the editor, and compares the head's display reads with the editor's
read-only engine. Both it and the edited-migrations check take the migration-base step's base
output. Nine nonzero counts fail the job: regressions, misreads, engine-tree regressions, head
panics, head panics in the gate's re-read, documents newly refused by the writer, engine readings
Go's schema refuses, display readings unlike the read-only engine's, and version readings unlike
the editing engine's.
Churn, engine-tree churn, and lost fixed points are reported without failing the job.
The `envoy-go` job, not this job, runs `TestRendererVersionGoldenHoldsTheCorpus`. The test fails
when Go's rendering of a document in `testdata/corpus/*.md` changes, and its message asks for a
`RendererVersion` increase. It hashes no other rendering: not Go's rendering of the engine's tree,
and not `testdata/corpus-display`.
The filter includes the differential script, generator, Go test closure, corpus, editor and
contracts sources, and Bun install inputs.
The job also typechecks every script under `packages/envoy/internal/dispatch/pmdoc/gen`
against the proof editor's committed upstream declarations, which its filter includes.

## envoy_go_build: Those two steps judge the files at the actions' default paths,

Those two steps judge the files at the actions' default paths,
.dispatch/architecture and .dispatch/spec. The pattern names .dispatch whole:
main holds no spec file yet, and check-ci-filters.sh refuses a pattern that
matches no file (its rule 9).

## envoy_go_checks: envoy's script tests (envoy-go-checks) and the scripts they drive

envoy's script tests (envoy-go-checks): each step runs a bash harness under packages/envoy
(scripts/, loadtest/ and deploy/scripts/) over fakes, and the harness runs, sources and reads
the scripts, fixtures and compose files beside it, so the filter names that tree whole, with the
workspace install the job's Bun step reads and .github/actions/install-helm, the helm the
cluster suite's render of nats.yaml runs. No step's `run:` starts a go command, so the
workspace's module files are not on it.

## text_checks: The text checks of the three Go modules, the Dispatch

The text checks of the three Go modules, the Dispatch API's static source
checks, and the two pure pins of packages/daemon's supervise table: the tests whose
subject is a file's words. Their job runs packages/envoy/internal/textcheck,
packages/envoy/infra/internal/textcheck and packages/daemon/internal/textcheck,
which the three Go lanes leave out of their own runs, those checks' tests
by name, and those two pins by name, which the daemon-go plain step skips.
packages/envoy stays a wide
root: file_copy_test.go walks every .go file under it (infra included), the API's
guards and one_expression_guard_test.go walk every non-test .go file of the
module, and the guard step compiles that package's whole test closure, which
reaches testdata and goldens across the module.
Of packages/daemon the job reads the .go files its own file_copy_test.go walks,
the .go files the supervise pins type-check from source - internal/supervise and
every package of this module it imports - the committed copies
its text checks hold to the texts they copy, and the store's migrations; and its
credential-argument check reads every text file of the repository, so the `text_checks` filter's `'**'`
selects the job for every change but one under docs/plans or docs/superpowers. The
patterns after it name what the other checks read, which `**` covers too, so that
each read keeps its reason here.

credential_argument_test.go's credentialTextFiles lists every file git tracks or would
track, but docs/plans and docs/superpowers, which are dated history, and its
TestNoTextGivesACredentialAsACommandArgument reads each of them.

## text_checks: The twelve copies of shipped texts that readExtract reads

The twelve copies of shipped texts that readExtract (waiting_line_texts_test.go)
reads to hold them to the texts themselves: the waiting line's four; the two upgrade
way backs' (`packages/daemon/internal/textcheck/way_back_doc_test.go#TestTheWayBackExtractIsTheGuidesWayBackBlock` and
`packages/daemon/internal/textcheck/way_back_doc_test.go#TestTheArchitectEntryWayBackExtractIsTheGuidesWayBackBlock`, through
`packages/daemon/internal/textcheck/way_back_doc_test.go#assertTheExtractIsTheGuidesBlock`); the three way backs of the store,
the plan-needs way back's (`packages/daemon/internal/textcheck/plan_needs_way_back_doc_test.go#TestThePlanNeedsWayBackExtractIsTheGuidesWayBackBlock`,
through the same assertTheExtractIsTheGuidesBlock), the step-variant way back's
(`packages/daemon/internal/textcheck/step_variant_way_back_doc_test.go#TestTheStepVariantWayBackExtractIsTheGuidesBlock`) and the owner-step delete's
(`packages/daemon/internal/textcheck/owner_told_way_back_doc_test.go#TestTheOwnerStepDeleteExtractIsTheGuidesBlock`), both through
`packages/daemon/internal/textcheck/waiting_line_texts_test.go#quotedBody`; the troubleshooting page's refusal table's
(`packages/daemon/internal/textcheck/troubleshooting_refusals_doc_test.go#TestTheTroubleshootingRefusalsExtractIsTheGuidesRefusalTable`); and the two of docs/kubernetes.md's regions
(`packages/daemon/internal/textcheck/kubernetes_doc_extracts_test.go#TestTheKubernetesDocExtractsAreTheGuidesOwnLines`), each committed beside
the package whose own check reads it. They are .txt files, which the module's `'packages/daemon/**/*.go'` in the `text_checks` filter does
not match.

## dispatch_memory: `go test -tags memory ./cmd/dispatch`. memory_profile_test.go

`go test -tags memory ./cmd/dispatch`.
`packages/envoy/cmd/dispatch/memory_profile_test.go#TestProfileTheColdEditOfTheHeaviestDocuments` reads two guides and every Markdown file under
`scripts/e2e/docs` only when DISPATCH_EDIT_PROFILE_OUT is set, which CI never sets, so they are
not here. `packages/envoy/cmd/dispatch/nats_unreachable_test.go#testnats.Start`, which carries no tag, starts the
in-process NATS.

## dispatch_two_builds_go: The two-build job's Go step alone, behind a gate of

The two-build job's Go step alone, behind a gate of its own (dispatch_two_builds_go):
`go test -tags twobuild ./cmd/dispatch`, the same closure as dispatch_multiprocess,
the script its -run comes from, the script that builds the previous build it runs
against, the sizing of its Postgres, and the current build's CLI
twobuild_cli_test.go runs (`bun packages/envoy-client/bin/dispatch.ts`, with the
sources it loads, after a frozen Bun install). TAG_RUNS pairs the step with envoy_go,
whose filter rule 15 holds to all of this, the listed block's files among them, and
to nothing of the browser half, which the dispatch_two_builds filter names.

## dispatch_two_builds: The two-build job: its Go step's reads, named again

The two-build job: its Go step's reads, the dispatch_two_builds_go filter's, named again so the job runs for the
change that starts the step, and the browser half,
`bun run e2e:multiprocess:run -- cross-build.multiprocess` in packages/dispatch: the
harness and spec under e2e/, the two SPA builds (web/, the editor package and the
patches it takes, the notices script the build runs), the Dispatch server
e2e/run-server.sh builds (dispatch_command_tests holds its packages) and the script
that holds each server's socket (`packages/dispatch/e2e/run-server.sh#held_port`, e2e/harness-start.ts). Of
packages/contracts it reads the manifest whose build:dispatch its contracts build runs
(*bun_install holds it) and the modules of the dispatch_two_builds filter's `BEGIN listed` block.

## listener_server_change: The server-change soak (listener-server-change): `go

The server-change soak (listener-server-change): `go test -tags serverchange
./cmd/listener`. The listener's own packages, and what its test binary compiles
beyond them - the in-process NATS and Postgres helpers, the builder of the binary it
starts, and the Dispatch packages cmd/listener's tests drive. A dependency's own
testdata is no input of this job: the tests that read it are that package's, and
this job runs cmd/listener's alone.

## listener_server_change: What cmd/listener's test binary compiles that `go list

What cmd/listener's test binary compiles that `go list -deps ./cmd/listener` does
not, so listener_command, which is that build closure, leaves them to the jobs
that run the tests: the chat client and the router.

## formal_models: The formal models and the code they cover

The gate reads the model tree, the Go command and its module files, and the generated
`tests/models/reads.txt` list the text checks also read. This list covers model directories,
modelled code, fixed inputs, generators, and fault patches and their targets outside `tests/models`.
If a listed path disappears, the gate reads its nearest existing parent so a deletion or
rename still selects validation. The manifest names each Go comparison's package and build
tags, so the computed test closure adds imports and test fixtures. The gate also covers the
tool installers, Lean toolchain pin, PostgreSQL settings script and test-event upload.
A pull request whose changes select it needs no label.

## envoy_smoke: Every file packages/envoy/docker/Dockerfile builds from

Every file packages/envoy/docker/Dockerfile builds from, so envoy-smoke runs whenever
the image it smokes changes, every file the held-port image built on top of it reads
(packages/envoy/infra/host/heldportwrapper/Dockerfile and its .dockerignore), and what
the job's tests compile: TestSmoke in packages/envoy's own workspace, and envoy-infra's
host live tests and plugin in the infra one.
.github/scripts/check-image-trigger-paths.sh fails the build when this list misses a
file the image build reads; it reads this filter only as a flat list, so the one
anchor it names is ci_router, which stands for a single glob and leaves the list
flat. check-ci-filters.sh holds it to the rest: the job's go commands and its other
steps' reads.

## envoy_smoke: The job's steps, which build the image and smoke it

The job's steps, which build the image and smoke it: check-image-trigger-paths.sh
counts the workflow file holding a build step among the image's inputs, so a
change to it must start the build.

## envoy_smoke: The Envoy module, which the image's Go stage copies whole

The Envoy module, which the image's Go stage copies whole, and the envoy-infra
module under it, which the held-port image's build copies whole with it
(packages/envoy/infra/host/heldportwrapper/Dockerfile and its .dockerignore) and
envoy-infra's host live tests and plugin build compile in packages/envoy/infra's own
workspace. The envoy_smoke filter's two hand-written `!` patterns, `'!packages/envoy/deploy/**'` and `'!packages/envoy/.changes/**'`, leave out deploy and the changelog fragments,
which neither .dockerignore lets in; the generated block leaves out the test files
(internal/integration holds nothing else).

## envoy_e2e_local: And @legion/cipher-client with it: the tsc program of

And @legion/cipher-client with it: the tsc program of envoy-client holds all seven
of its modules, and at runtime, which is what this job's bun scripts do,
transport.ts's own closure holds two of them (delivery.ts's holds none), so the
pattern is needed through transport.ts (ci_job_reads.py's envoy_client_dep).

## envoy_e2e_local: The job reads no Markdown file: the listener, the renderer

The job reads no Markdown file: the listener, the renderer and the contracts
between them are its whole input, so a guide written under one of the directory
patterns of the envoy_e2e_local filter (`'packages/envoy-client/src/**'`, `'packages/cipher-client/**'` and the rest) would start it for nothing.

## worker_image: Every file packages/daemon/docker/worker.Dockerfile builds

Every file packages/daemon/docker/worker.Dockerfile builds from, for the worker-image
job (.github/workflows/worker-image.yaml, which the build reads too): the root
manifest, lockfile, patches and every workspace manifest the plugin-deps stage's frozen
install copies; the packages it copies whole (the daemon with the Dockerfile, the two
plugins and the workspace packages they inline, the Claude Code plugin, whose source
the plugin stage builds into the image's dist/ and legion/ with the .bun-version that
build is pinned to, the skills and the prepack that stages them); the Go workspace; packages/envoy, copied whole for its agent-secrets
binary but for packages/envoy/infra, which the .dockerignore drops, so each of its
top-level directories but infra is named; the scripts that write the image's
third-party notices; the Oh My Pi pin; and the context's .dockerignore. Then a `!`
pattern for each .dockerignore line that drops part of those packages, of
packages/envoy or of skills/, which the step's some-with-excludes reads as an
exclusion, so a merge group touching only files the build does not read builds no
image (.github/ci-notes/ci-job-worker-image.md#why-the-job-runs-on-merge-groups-only).
.github/scripts/check-image-trigger-paths.sh fails the build when this list misses a
file the image build reads, including a new top-level directory of packages/envoy, or
matches a file it does not read other than the two workflow files; it reads this
filter only as a flat list, so the one anchor it names is ci_router, which stands
for a single glob and leaves the list flat.

## worker_image: Changelog fragments, which worker_image's package patterns match and

Changelog fragments, which worker_image's package patterns (`'packages/daemon/**'` and the rest) match and no build reads: .dockerignore
leaves them out of the context, so a change that only writes a changelog entry builds no
worker image in its merge group, and a fragment stays where it was written, so no pattern
here matches nothing.

## browser_image: Every file the browser image's build reads, for the browser-image

Every file the browser image's build reads, for the browser-image job
(.github/workflows/ci-image-build.yaml, which the build reads too): that build's
context is .github/docker, so every file under it reaches the build, and the
Dockerfile it builds is the only file there today.
.github/ci-images.yaml is deliberately not named.
The `prepare` job reads the registry and the row's digest to decide whether it must build.
That file does not supply build inputs.
.github/scripts/check-image-trigger-paths.sh checks that the filter covers the inputs of
every build leg. It does not check the filter for extra paths because the called workflow
also has a `prepare` job that does not run a build.
Nothing is lost by leaving it out. A change to the row alone builds nothing, and
the digest a row names is one the package already holds: the ci-images job, whose
filter does name that file, is what reads whether it does
(.github/scripts/check-ci-images.sh package), and the push that writes the row
needs no build of its own: the image that row names was built and pushed by the
earlier push, the one that changed the Dockerfile under .github/docker, which
this filter does name. The `container:` jobs that run the image are in
.github/workflows/dispatch-browser.yaml, and the build workflow declares no `container:`.
That check also fails the build when this list misses a file the image build reads;
it reads this filter only as a flat list, so the one anchor it names is ci_router,
which stands for a single glob and leaves the list flat.
.github/scripts/ci_images.py is named, and is the one file here the build does
not read as a file: the build's `labels:` is
<the row step's label output>=<the row step's source output>, the label being
legion.browser-image.source-sha256 for this image, and that step computes both
outputs with that file's BUILT_IMAGES and recipe_sha256, so the file's own bytes
decide a label of the image this build pushes. Without it a change to the rule
that defines the hash selected the ci-images job, whose rule 10 then refused the
published image for carrying a hash this tree no longer computes, while no build
ran and no row could move. check-image-trigger-paths.sh reads it as an input of
this build for that reason, from the COMPUTED_BUILD_INPUTS entry that writes the
argument down, and that entry is what refuses this filter if it stops naming it.

## ci_filters: The directory rather than the workflows the check names one by one

The directory rather than the workflows the check names one by one in
ci_job_reads.py's reads for this gate: its rules read every
workflow of it - ci_workflow_rules.check_one_merge_group_workflow refuses any but
this one that runs on merge_group, check_cache_round_trip holds every workflow's
restore of a family a fill workflow fills (ci-caches.yaml, ci-caches-changes.yaml) to
the fill's key, ci_only_documents reads them all to find the files only this one
calls, and ci_report_rule.check_report_steps holds a job of any of them that runs
the results action to its list of go test lines - and a rule that reads a
workflow has to run on the change that adds or edits one, which a list of the
names already there cannot select.

## tool_fallback: ci.yaml's tool-fallback and tool-fallback-arm jobs, the

ci.yaml's tool-fallback and tool-fallback-arm jobs, the live proof of the second
source every tool install reads when the first source does not serve the bytes:
the manifest that names both sources of each row, the fetch helper every install
goes through, the filler and the gate beside it, the rig and the fault proxy it
drives, the ten actions it installs through, and the two files a row's version is
pinned in that the job itself reads (.bun-version for the bun rows and the
worker image's Dockerfile for mise, jj and uv).
packages/envoy/infra/internal/pulumitest/pulumitest.go, whose
`const DockerPluginVersion` the gate holds the pulumi-docker row's version to,
and packages/envoy/loadtest/cluster/render-nats.sh, whose `HELM=` line the gate
holds the helm row's version to, are not here and no step of either job reads
them: a raise of either pin must move its row, and .github/ci-tools.yaml is in
this list.
One filter for the two jobs, as `envoy_go_race_docs` is for its two: the arm64
job drives the same action over the same manifest through the same helper, so a
change that selects one of them must select both, and one list cannot drift from
another that does not exist. Each job carries a gate of its own in
.github/scripts/ci_job_reads.py for what it reads.
Each job holds its steps in a called file of its own, which this list names beside
ci.yaml, where both jobs keep their gate.

## ci_images: ci.yaml's ci-images job: the image copy (.github/scripts/mirror-ci-images.sh

ci.yaml's ci-images job: the image copy (.github/scripts/mirror-ci-images.sh,
through the crane .github/actions/install-crane installs), the package mode of
.github/scripts/check-ci-images.sh, which reads ghcr.io, and the tool copy
(.github/scripts/mirror-ci-tools.sh), which fills the second source of every tool
install. These files are what decides what those three steps do, each built row's
whole build recipe among them: the package mode hashes each recipe - the row's
Dockerfile's own path, every file of the directory it sits in and
.github/workflows/ci-image-build.yaml, folded by the recipe_sha256 of
.github/scripts/ci_images.py - and holds each built row's published image to that
hash. The gate's other half reads the whole tree and is a step of lint, which
runs on every change.
It names what this job reads and nothing else, the tool_fallback filter
included: rule 9's second direction refuses a pattern of a gate's filter that
matches no file its job reads, so this list cannot name that filter whole to be a
superset of it by construction. ci.yaml's tool-fallback job therefore carries
`!cancelled()` rather than leaning on that: its `needs: ci-images` is for order,
since a run that selects both must fill the copy before the proof reads it, and
the one file that can bring a new row in, .github/ci-tools.yaml, is in both
filters, so every change that adds a row runs the fill first.

## ci_images: The job reads no Markdown file: its steps read the image

The job reads no Markdown file: its steps read the image rows, the two scripts
that copy and check them, the tool rows and the filler beside them, and the
crane the action installs, so a guide written under one of those directories
would start it for nothing.

The tree-mode image check accepts `${{ matrix.model.postgres && '<pinned image>' || '' }}`
in a workflow service. An empty image starts no service. The checker accepts only this
matrix-flag form and checks its literal against the same pins as an unconditional image.

## proof_sdk_offline: The proof-sdk-offline job: a frozen install behind a

The proof-sdk-offline job: a frozen install behind a proxy that answers 504
for every host the proof editor's old `github:sjawhar/proof-sdk` route, pinned to a commit, used.
What can send that install to one of those hosts again is every file the install
reads, which is the shared group bun_install, so the filter names it whole rather than
the four sites of it this job is really about: bun.lock, which a reintroduced
remote dependency necessarily moves, package.json, the root manifest the frozen
install reads, packages/proof-editor/package.json, the manifest that names the
tarball, and packages/proof-editor/proof-sdk-*.tgz, the file itself. Beside it:
.github/scripts/ci-fault-proxy.py, the program that drives the install, and the
two files that hold the job: ci.yaml, which carries its `if:`, and the called
file its steps live in.

## envoy_client: The Envoy client's job (envoy-client)

The Envoy client's job (envoy-client).

## envoy_go_race: The shared race job: the closure of `go test -race`

The shared race job: the closure of `go test -race` over delivery, the Dispatch
store, the bus, the listener, the registry store, the session cache, kvwatch, natscred,
the NATS auth service, the sign-in code flow and the test NATS servers (`go list -deps -test -race` in
packages/envoy). The hand-held `packages/envoy/**` read leaves out Markdown and Go test
files. The job still selects Markdown its other reads name: tests' `//ci:reads` lines
(such as the store's search corpus and `packages/envoy/cmd/dispatch/README.md`, read by
the store's and delivery's `counts_in_documents_test.go`), its steps' scripts, and the
files `check-ci-filters.sh`'s rule 15 holds the job to.
`.github/scripts/ci_filter_coverage.py#directory_reads` also selects files beside the sources of
every package the job compiles, including non-Go files such as `internal/dispatch/store/README.md` and
`internal/dispatch/outbox/THROUGHPUT.md`. A change to only a Markdown file that none of these
reads names does not start the shared race job.

The computed filter includes the Go test files the job compiles and the tagged
`listener_server_change` soak test that rule 15 holds it to. No bun_install anchor:
no test of these packages runs bun.

## envoy_go_race: listener-server-change takes its -run from this script

listener-server-change takes its -run from this script, and this is the job that
runs cmd/listener's untagged tests, so it must run whenever the script changes -
and whenever that job's own definition does, for the same reason
(check-ci-filters.sh's rule 15).

## envoy_go_race_api: The API race job. Not packages/envoy/**, as envoy_go_race has: that

The API race job. Not packages/envoy/**, as envoy_go_race has: that root was here
because internal/dispatch/api's lock_level_test.go, event_insert_guard_test.go,
issue_route_writer_guard_test.go, review_write_guard_test.go and spec_form_guard_test.go
walk every non-test .go file of the module, and those source guards carry
`//go:build !race`, so the race build compiles none of them and the text-check job
runs their tests instead. one_expression_guard_test.go walks the module the same way
and is on that side of the tag for the same reason,
so no module-wide walk is left in this job's build (dispatch://INFRA-1413). What is
left is the closure of `go test -race ./internal/dispatch/api/` (`go list -deps
-test -race` in packages/envoy), one pattern per directory, with what those
packages embed and the testdata of the package whose tests this job runs: a
dependency's testdata is read by that package's own tests, which run in a job of
their own.

## envoy_go_race_api: The API's CI-reconcile passes route reads cireconcile's

The API's CI-reconcile passes route reads cireconcile's own record, so the race
build of ./internal/dispatch/api compiles that package too. Its testdata is not
here, for the reason this filter's header gives: a dependency's testdata is read
by that package's own tests, which run in a job of their own.

## envoy_go_race_api: The dispatch command one test runs under Bun

TestAReadingIsAChildNodeOfTheDecisionItReads runs this tree's dispatch command under
bun (runDispatchCLI, internal/dispatch/api/decision_entries_test.go): the frozen
install the job's steps make, and the files that command loads: its entry,
packages/envoy-client/bin/dispatch.ts, and envoy-client's, broker-client's and
contracts' sources, which they import. ci_ts_programs.py's BUNDLES row for this filter
holds it to every file the command's bundle loads. contracts' sources are read whole
(packages/contracts/src/**), not as a listed block of the modules the bundle loads, as
dispatch_two_builds_go's are: the package's no_reach_test.go reads contracts'
dispatch-api modules itself (its //ci:reads line), and a listed block is the only read
of its tree that check-ts-filters.sh lets a filter hold. Not packages/envoy-client/**
and packages/contracts/** whole: a changelog fragment or a README of those packages is
no file the command loads, and this is the slowest Dispatch race job.

## envoy_go_claim_model: The mention sender's claim model's own job

The mention sender's claim model's own job: `go test -run` of its two tests in
./internal/dispatch/api. A -run moves no closure, so this is what the package's plain
test build reads. packages/envoy stays a wide root, as text_checks' does: the !race
source guards that build compiles walk every non-test .go file of the module, infra
and testdata included, and the package's test closure reaches embedded files,
migrations and goldens across it.

## envoy_go_race_docs: The document service's own race job. Not packages/envoy/**, as envoy_go_race

The document service's own race job. Not packages/envoy/**, as envoy_go_race has:
a race job of twenty minutes or more must not run on every change under that tree
(INFRA-490). This is the closure of ./internal/dispatch/docs/ (`go list -deps -test
-race`), one pattern per directory, with what those packages embed and the testdata
its own tests read - this package's, and pmdoc's, which one of them names through
`..`. A dependency's testdata no test of this job reads is not an input.

## private_names_port: The private-name port harness, in a job of its own: it

The private-name port harness, in a job of its own: it builds the `legion` binary
of this head (.github/scripts/check-private-names-port.test.sh, its `go build` of
./cmd/legion) and holds the rules of .github/private-names.toml, as that binary
runs them, to the frozen shell script's verdicts, case for case. That build is why
this list is as long as it is - legion_command is what the binary is made of - and
why the step has a job: while it was the test job's, the whole closure sat on the
`test` filter, so a change to one package of the daemon ran thirty-odd shell
harnesses and the Bun suites of scripts/ with it (dispatch://INFRA-1413).

## private_names_port: The rule file the harness names to the binary

The rule file the harness names to the binary in LEGION_PRIVATE_NAME_RULES_FILE
(.github/scripts/check-private-names-port.test.sh, its `rule_file` and the line
that exports it), since the binary embeds none, and reads each rule's description
out of (its `description=` line).

## private_names_port: test-lib.sh, which the harness sources for check/is/summary

test-lib.sh, which the harness sources for check/is/summary (its `source` line), and
the frozen script it runs every case through beside the binary, symlinked into each
fixture (its four `ln -s "$frozen_script"` lines). That script is the subject of
the check_private_names_test filter, which gates another job's step: this job reads
it as the engine it compares against.

## dispatch_references: The reference rows' preview (dispatch-references): the eleven spec files

The reference rows' preview (dispatch-references): the eleven spec files
the reference framework's Verification document names and the nine of the reading
list's walk, which the `references` lane of dispatch-browser.yaml runs on Chromium, and
what they test. Narrow on purpose: unlike every gate's filter, which the changes job computes
from its job's reads, it names less than its job reads (the Bun
install, the Dispatch server's whole closure, the rest of the dashboard, the e2e harness every
spec shares, ci.yaml). That job gates nothing, so a change this list misses loses
a preview and no check, and the full lane the merge queue runs through the
dispatch_browser filter, which holds every read, runs every
one of these rows. It names the reference framework, the shared field, and the one
file of each covered box of the writing list, whose change can take a box's picker
away, and no more: over the 200 newest pull-request runs of 2026-11-13, a list that
also named the six feature directories mounting the field and the shared harness
selected about half of them (about 300 runs and 6,000 runner-minutes a day), so the
lane's shard machines start for a pull request that changes the references or a box
that holds the picker, and not for every dashboard change.
For the same reason its file of .github/ci-gates, dispatch-references.py, declares it EXCLUDED
(`EXCLUDED = excluded(...)`, its patterns written by hand) rather than as a gate, so the changes
job computes neither `!` patterns nor a listed block for it, as it does for a gate's filter. It
names neither ci.yaml nor its own file either, which every gate's filter reads, for the same
reason.

## dispatch_references: The workflow that holds the lane's jobs, and the script that holds its spec files

The workflow that holds the lane's jobs, and the script that holds its spec files:
.github/scripts/dispatch-browser-shard-suite.sh, the shard job's browser step, whose
`references)` arm lists them, so a change to that arm changes what the lane runs. Beside them
are the two scripts the merge job hands its caller's id, dispatch-references for this lane:
.github/scripts/dispatch-browser-reading-rows.sh keeps the reading to that caller's jobs, and
.github/scripts/dispatch-browser-latest-blobs.sh reads that caller's uploads by its prefix, so a
change to either changes what the lane reports.

## dispatch_references: The eleven spec files, and the helpers only they share

The eleven spec files, and the helpers only they share: the reference surfaces'
own helpers, the search helpers and the writing list's walk. check-ci-filters.sh
(rule 24) fails on a spec file the `lane_files` of the `references)` arm of
.github/scripts/dispatch-browser-shard-suite.sh runs that this list misses.

## dispatch_references: The server side of references

The server side of references: the text and reference resolution, the document
model, and the API files that answer search, references, comments, replies and
which sessions Dispatch holds a record of.

## dispatch_references: No browser row compiles a Go test file

No browser row compiles a Go test file, so a change to one of the packages above
that touches only its tests starts no preview. The changes job's some-with-excludes
quantifier reads a `!` pattern per changed file.

The sections from here on are `.github/workflows/ci.yaml`'s own, the router's, in the order
their comment blocks stood in it.

## The router: every check a pull request or the merge queue runs

The first job, `changes`, reads the changed paths and uses one dorny/paths-filter filter per job to select the jobs that read them.
`lint` and `priority-conflicts` run on every change.
`typecheck`, `test`, `tooling-checks`, `daemon-go`, `plugin-pack`, `step-models-chain`, `private-names-port`, `sessions-script` and `text-checks` also run when `changes` fails.
A pull request runs the fast jobs its paths select, and the merge queue runs the jobs its generator selects against the queue's base.
Pull-request-only jobs (`dispatch-browser-pr` and `dispatch-references`) never run in the merge queue (#which-lane-a-job-runs-in-the-pull-request-or-the-merge-queue), and `worker-image` runs there alone (.github/ci-notes/ci-job-worker-image.md#why-the-job-runs-on-merge-groups-only).
`ci-ok` fails when a job `changes` selected did not succeed.
Main's ruleset requires ci-ok and pr-title, and private-names once an administrator adds it after
.github/workflows/private-names.yaml reports it; this file posts private-names on a merge group
alone, and runs that job on the daily run under the name `private-names (schedule)`
(#the-private-names-job-on-a-merge-group). ci-ok is the `ci-ok` job
at the end of this file, which needs every job of it but itself and those CI_OK_EXEMPT names,
and fails when .github/scripts/ci-ok.sh's verdict over their results is failure, so the
verdict rides on that job's own check run — a job's check run is in its run's own check suite,
where a check run posted with POST /repos/.../check-runs joins the Actions App's first suite
at that commit, which is another workflow's as often as not (.github/scripts/post-check-run.sh's
header holds the measurement). Every job but `changes` and those CI_OK_EXEMPT names still
ends with the ci-ok-report step (.github/actions/ci-ok-report), which posts a failing ci-ok
at once when that job's own result decides a merge-group run of the queue's front group, so
the queue drops a doomed group at the first failure rather than at the end of the run; a group
behind the front posts nothing early, since the queue cannot drop it before the groups in front
of it end (.github/scripts/ci-ok-report.sh's header says what that costs), and the ci-ok job
holds a failing verdict of such a group until the group is the front
(.github/scripts/ci-ok-hold.sh), so the queue builds nothing on a failed entry; on every other
run the ci-ok job's last step then
sets every ci-ok check run on the head that is not its own to its own conclusion, so one
verdict stands at the end of every attempt. pr-title, another check that ruleset requires, is
the `pr-title` job at the end of this file, in the same shape and for the same reason: it runs
check-pr-text.sh on a pull request that is not a draft and on the merge queue's group, the two
events this workflow runs that carry a pull request's text, and its own check run is the report,
so it posts nothing. pr-title.yaml carries that same check when the pull request is edited, the
event this workflow does not run on, as its own job's check run too; its header says why it runs
on nothing else.
The docs site's build on a push to main, and its GitHub Pages
deploy, are docs-pages.yaml's, a workflow of its own whose header says why. Its paths are the
docs filter the changes job computes, which `check-ci-filters.sh write` writes and rule 8 holds.

What a workflow file of this repository holds, and where its filter data, its longer shell
bodies and its prose go instead, is the rule .github/ci-notes/README.md writes down. Each
`changes` output that hands on a filter's verdict reads `steps.filter.outputs.<name>`, and
rule 19 of `check-ci-filters.sh` holds `<name>` to a filter a file of `.github/ci-gates` declares.

A new job joins the router in these places: a gate in `.github/ci-gates/<job id>.py` that names
the go commands the job runs and every other file it reads, from which its filter is computed,
with every name only that gate uses (a step's name, a script, a list of tests, a `TAG_RUNS` entry
for a step its filter gates that runs a tag with -run) written in that file rather than in
.github/scripts/ci_job_reads.py, which keeps what two or more gates share; an output of
`changes` for that filter; the job's `needs: changes` and an `if:` on that
output carrying the term that skips it on a re-run attempt of a merge-group run
(.github/ci-notes/ci.md#what-the-changes-job-selects-and-the-two-terms-every-job-carries
says why every job needs its own); the job's steps in a reusable workflow of
its own, `.github/workflows/ci-job-<id>.yaml`, which the job here calls with `uses:` and hands
`ci-ok-changes: ${{ toJSON(needs.changes) }}` in its `with:`, under a `permissions:` block of
its own (a calling job that declares none hands the called workflow the default GITHUB_TOKEN
permissions rather than this file's block, and the report step's ci-ok needs `checks: write`);
the ci-ok-report step as the
job's last step (a job that calls a workflow passes `ci-ok-changes` to it, and that workflow's
job ends with the step, as docs-site.yaml's and worker-image.yaml's do); the job's id in the
ci-ok job's `needs:`, without which the verdict is reached before that job ends and says
nothing about it; and `//ci:` lines at the top of each test file the job compiles that reads a
file outside its package. Its `if:` is also what puts it in ci-ok's classes: no list beside the
jobs names it (.github/ci-notes/ci.md#ci-oks-classes-are-read-off-each-jobs-if). Each of those
lines of this file but one is the job's own: the ci-ok job's `needs:` lists every job. Each pull
request puts its output, its block and its `needs:` line beside the job it belongs with, so two
that each add a job beside a different one edit no line in common, and two that add one beside
the same job still conflict there.
An output an event must force is written in `changes`' outputs
rather than left to its filter, as every output's every-job case is
(.github/ci-notes/ci.md#what-a-dispatched-run-of-a-branch-selects-and-when-to-ask-for-every-job),
and so is one an event must hold back, as a slow suite's pull-request case is
(.github/ci-notes/ci.md#how-a-slow-suite-is-held-back-on-a-pull-request).
The ci-filters job's .github/scripts/check-ci-filters.sh holds the filter to that gate, refuses a
job whose `if:` leaves it in none of ci-ok's classes, and holds the report step to every job, the
ci-ok job's `needs:` to every job of the file but the exempt ones, and the re-run term to every job but
`ci-ok` and `pr-title`: each of those two is named for a check main's ruleset requires, where a
skip is a passing required check, so each refuses such an attempt in a step of its own instead.
A job split off another keeps its steps in that job's file instead: its caller passes
`job: <its id>` and its steps' job carries `if: inputs.job == '<its id>'`
(.github/ci-notes/ci.md#two-jobs-that-call-one-file), and its gate finds them there through the
caller's `uses:`.
docs/solutions/github/join-a-job-to-the-ci-router.md walks through it.

Caches: no pull request or merge queue job saves an Actions cache entry.
On dispatch or on a scheduled run, setup-bun, architecture-check and spec-check can save one.
The formal-models deep fuzz legs can save one on main. dispatch-two-builds restores the two
earlier Dispatch builds it runs (ci-job-dispatch-two-builds.yaml) and builds one on a miss;
ci-caches.yaml's dispatch-builds job fills both on main (the two-build section below says why).
setup-go caches nothing here (`cache: false` on every step, the two check actions'
included). The jobs that cache Go restore, in steps of their own, one of the families below with
actions/cache/restore: go-daemon (typecheck, daemon-go, plugin-pack — which compiles internal/daemon's
test binary with no race detector — step-models-chain, which compiles that
package's test binary under the `e2e` tag, and pi-legion; the test job restored
it while it ran the daemon's Go suite and does not now), go-docs (docs, and the build job
of docs-pages.yaml, which saves it), go-envoy (envoy-e2e-local, envoy-session-stall and
envoy-refill, which build the same listener and natsd, listener-server-change and
envoy-go-build, which build the listener, and envoy-go-checks, whose script tests run under the
setup they had in envoy-go-build's job), go-envoy-test (envoy-go, which
builds the test binary of every package of the envoy module, envoy-go-claim-model, which builds
the API's of that set, the multiprocess
and visual jobs of dispatch-browser.yaml, which build the Dispatch server with cgo on out of
that same set, the two jobs of ci-job-dispatch-two-builds.yaml,
whose ceiling step and twobuild test step build out of it too, the two jobs of
ci-job-dispatch-memory.yaml, and dispatch-multiprocess; .github/ci-notes/ci.md#why-the-envoy-lanes-with-a-database-restore-go-envoy-test),
go-browser-binaries (the binaries job of dispatch-browser.yaml, whose CGO_ENABLED=0 builds of
the Dispatch server and the real broker's commands share most of their cache keys with a cgo
build: net and os/user build other files without cgo, so they and every package above them have
other keys, and on a go-envoy-test entry 427 of the 1,034 packages they build were stale;
.github/ci-notes/ci-caches.md#the-go-browser-binaries-family), go-envoy-smoke
(envoy-smoke, whose smoke test, envoy-infra live tests and plugin build no other family holds
together; .github/ci-notes/ci-caches.md#the-envoy-smoke-family), go-envoy-race (every leg of
envoy-go-race, envoy-go-race-api and envoy-go-race-docs, the envoy race lane, whose race objects
no other family holds; .github/ci-notes/ci-caches.md#the-envoy-race-lanes-family), go-envoy-darwin-vet
(envoy-go-build's darwin vet, whose step's env gives it a build cache directory of its own,
so the standard library and the envoy module's dependencies compiled for darwin ride in
neither the go-envoy nor the
go-envoy-test entry, which the other envoy jobs download), go-envoy-infra (envoy-infra-build
and envoy-infra-go) and go-notices (lint's notices step). Every family but go-docs is filled by
.github/workflows/ci-caches.yaml, which builds those sets on a push to main and saves them;
go-docs stays with docs-pages.yaml, which saves it on that same push. Each family is kept per
runner architecture, keyed on the runner's architecture and on the Go version its job's
setup-go installed: a build cache holds the objects of the architecture that compiled them, so
an entry an x86_64 runner filled would give a job on ubuntu-24.04-arm its modules and none of
its objects, so each family is filled on every runner one of its jobs runs on.
go-notices puts the architecture before the OS in its key and the other families put it after:
its entry holds go-licenses, a program lint's notices step runs, and a run of a workflow file
older than the architecture in the key restores by go-notices-<os>-, which an <os>-<arch> key
starts with (ci-job-lint.yaml's restore step says what that did). go-daemon, go-notices,
go-envoy, go-envoy-test, go-envoy-smoke, go-envoy-race, go-envoy-darwin-vet and go-browser-binaries are filled on every push to main: the fill
restores the newest entry
of the family, runs on it the build the job runs, which compiles only what changed since, deletes
from the build cache every entry that build did not use (.github/scripts/go-cache-working-set.sh;
without it an entry grew with each fill, go-envoy-test from 690 MB to 2,039 MB in a day, and every
job that restores it downloaded the growth) and from the module cache every zip, which no build
reads (.github/ci-notes/ci-caches.md#why-the-fills-delete-the-module-zips), and saves the result under the job's key followed by
the commit (`-${{ github.sha }}`). No entry
carries the job's key itself, so GitHub's matching gives each job the newest entry whose key
starts with it, the last fill's, and ci-caches.yaml's refill-superseded job then deletes every
other entry of the family, so each family keeps one entry per runner, as before. A job that is
downloading a deleted entry at that moment gets a cache miss: actions/cache/restore warns and the
job goes on, compiling what the entry would have given it, slower but not failed. The keys of
the first four named only the Go version before, and the fill saved only when that exact key was
missing, so an
entry was filled once per Go version: on 2026-11-22 every job restored go-daemon, go-envoy and
go-envoy-test entries saved on 2026-11-18, and at main's e7381b7d4c9 a job that restored them
compiled again 312 of the daemon module's 335 packages and 573 of the envoy module's 618, against
135 and 321 from an entry five merges old. The key still holds no go.sum hash: a go.sum change
downloads only the changed modules, and Go's build cache is content-addressed, so the next fill
compiles only what changed. go-envoy-infra keeps a key with the hash of its module files, filled
only when that key is missing, and ci-caches.yaml deletes the entry each such fill replaces (its
envoy-infra job says how); its save takes the key its lookup computed, since a hash of the module
files taken after the build drifted from the lookup's and made every push build it again (run
45088325195). What changed under it in eleven days had cost its linux vet 83 to 85%
of what the same vet for darwin took with nothing cached. Since no entry of the eight refilled
families carries a job's key itself, every restore of them takes the newest entry by prefix, on
main too: the key is a prefix of the fill's keys, so the dispatch-browser.yaml jobs that hold
their restore-keys off main still find the last fill's entry. Those restore-keys were held off
main so that the entry a run saved after a Go bump held nothing the older Go built, and no step
of this workflow saves a family any more (the two check actions below fall back only to an entry
of their own Go version, and a ci-caches.yaml fill's restore-keys hold its Go version; its key's
own prefix match can reach go1.27.30 for go1.27.3, whose objects Go keys on that other toolchain
and so never uses). There is no browser cache beside the Go
families any more: dispatch-browser.yaml's shard and alone jobs run in the image this
repository builds, which carries Chromium, WebKit and Firefox at /ms-playwright, so a
~/.cache/ms-playwright restore would carry nothing they do not already have, and
ci-caches.yaml's browsers job, the only writer of that entry, is gone with the restores
(dispatch://INFRA-1443). setup-bun reads and writes its cache only on main
(.github/actions/setup-bun), and
not in the tool-fallback and tool-fallback-arm jobs at all: that action reads the id of the
job that called it and passes no-cache for those two on every ref, so a restored Bun cannot
stand in for the install each of their cases is a reading of. Two more families are the composite
actions' own: `architecture-check-<os>-<arch>-go<version>-<hash>` is
.github/actions/architecture-check's, and
`spec-check-<os>-<arch>-go<version>-<hash>` is .github/actions/spec-check's; envoy-go-build runs
both. Each action restores its family and saves it itself, from $RUNNER_TEMP/architecture-check
or $RUNNER_TEMP/spec-check and not from the Go caches above, keyed on the Go version its own
setup-go installed and on the SHA-256 of packages/envoy/go.sum (a miss restores the newest entry
of that Go version), and the ci-caches.yaml job of the action's name fills it on main. Each
action saves only in a push, schedule or workflow_dispatch run, so within this workflow, which
runs on no push, only a dispatched or a scheduled run can save it (the bypass check dispatches
one at main), only on a miss of the exact key, and into the scope of the ref it ran
on. check-ci-filters.sh's cache-family rule reads a workflow's own actions/cache steps and not a
composite action's, so this paragraph is the one record of the two actions' restores and saves.

Runners: a job of this workflow, or of a workflow it calls, runs on ubuntu-24.04-arm unless it
needs an x86_64 machine, and runs on ubuntu-24.04 then. The two pools queue apart, and both
queue. On 2026-11-16 a job of this repository waited 456 s for an ubuntu-24.04 runner at the
median and 678 s at the 90th percentile, and the jobs every run waits on twice (`changes` at
the start, and `ci-ok` after the last job ends) paid that x86_64 wait both times. On the run
that first moved jobs here (run 44069656523, 2026-11-17), the 24 arm64 jobs waited 217 s at the
median and 542 s at most, the 19 x86_64 ones 890 s and 1428 s: an arm64 job that starts with
twenty others still waits for its turn, but the gating jobs started in 7 to 23 s (`lint` 7 s,
`ci-ok` 14 s, `changes` 17 s, `pr-title` 23 s). What keeps a job on
ubuntu-24.04, each a reason of its own machine and not of the job's code:
  * a tool with no arm64 row in .github/ci-tools.yaml: the Pulumi CLI, its docker plugin and
    uv, which only x86_64 jobs install (envoy-smoke, daemon-go, tool-fallback). A tool that has
    one is installed from its `-aarch64` row there, as changie (test and tooling-checks), crane
    (ci-images), mise and jj (pi-shared) and elan (formal-models) are;
  * the pinned Oh My Pi build, which .omp-pin names and whose release ships linux-x64 alone:
    daemon-go, plugin-pack, step-models-chain, pi-envoy and pi-legion (pi-legion-build installs
    none, and runs on arm64);
  * a browser: dispatch-browser, dispatch-browser-pr and dispatch-references (the container of
    their shard and alone legs is an image built for linux/amd64 alone), dispatch-two-builds and
    docs (Playwright's Chromium on the runner's own libraries);
  * an image of this repository built for linux/amd64: worker-image, browser-image, and
    envoy-smoke;
  * envoy-go-build, whose pack step builds the release's listener archives with no
    CGO_ENABLED, as release-envoy-listener.yaml does on ubuntu-24.04: Go's default turns cgo on
    for a native build and off for a cross build, so only an x86_64 runner builds the release's
    own pair (ci-job-envoy-go-build.yaml says what the arm64 runner built instead);
  * envoy-go-checks, whose script tests drive this image's own Compose plugin and its en_US.UTF-8
    locale, which the job generates only where the image lacks it, and have run on no other image;
  * tool-fallback, which is the x86_64 half of the tool proof; tool-fallback-arm is its arm64
    half.
Every Go cache family carries the runner's architecture in its key, as the paragraph above
says, so a job moved from one runner to the other reads a cold entry until
.github/workflows/ci-caches.yaml fills its family on the runner it moved to.

## Why the router runs on these events and no others

No `paths:`: every change starts this workflow, and `changes` selects what runs. No `branches:`
on pull_request: a pull request on any base is tested. No `edited`: a title or body edit starts
no run (pr-title.yaml checks those). `ready_for_review` starts the run a draft skipped. No
`closed`: tests-closed.yaml cancels a closed pull request's run
(.github/ci-notes/ci.md#what-a-newer-push-cancels-and-what-is-never-cancelled).
merge_group runs the router on the merge queue's commit of each queued group: `changes` selects
by what the group's tree changes from main's commit under it, the entries ahead of it included
(#the-commit-a-change-is-measured-against), and
ci-ok reports there, so the required checks pass on the merged tree before anything lands. No
`push`: the queue tests every change on the tree it lands as, so a run on a push to main would
only test that tree again, and .github/workflows/ci-caches.yaml fills the Go caches on that push
instead.
workflow_dispatch is the bypass check's (.github/workflows/main-bypass-check.yaml): it starts a
run at main's tip when a commit reached main without a passing merge-group ci-ok, and `changes`
selects every job there. A dispatch of any other branch (`gh workflow run ci.yaml --ref <branch>`)
selects what that branch's diff with its merge base with main touches, through the same filters a
merge group reads, unless it asks for every job
(.github/ci-notes/ci.md#what-a-dispatched-run-of-a-branch-selects-and-when-to-ask-for-every-job),
and it reports under names of its own
(.github/ci-notes/ci.md#why-a-dispatched-run-off-main-reports-under-names-of-its-own).
release-envoy-listener.yaml's release_publish dispatches it at each legion-envoy-v* tag it pushes,
naming the release before that one, and that run selects the two-build job alone
(.github/ci-notes/ci.md#a-dispatch-that-names-a-previous-build-runs-the-two-build-job-alone).
`schedule` starts one run a day at main's tip that selects every job a merge group can run,
whatever the paths say: the audit of the path selection
(.github/ci-notes/ci.md#the-daily-run-every-job-a-merge-group-can-run-at-mains-tip).
workflow_call is .github/workflows/large-pr-lanes.yaml's: it calls this file on an approval's
pull_request_review event, which the called run keeps as its own event, so `changes` selects as
on a merge group (.github/ci-notes/ci.md#a-large-pull-request-runs-its-slow-suites-once-at-the-approved-head).
It passes no input. The `migration-base`, `every-job`, `two-builds-previous`, `formal-models-deep`
and `formal-models-models` inputs belong to a dispatch.

## The daily run: every job a merge group can run, at main's tip

The `schedule` trigger starts this workflow once a day. GitHub starts a scheduled run on the
latest commit of the default branch, main, with main's copy of this file: a schedule starts from
the default branch alone (GitHub's "Events that trigger workflows", `schedule`), so a change to
the trigger, or to what a scheduled run selects, takes effect once it is on main, and no pull
request's run shows it. The trigger is this file's, and no workflow of its own calls this one: the
deployment reads the scheduled runs by workflow file and event.

What it runs, and why. A merge group runs only the jobs its own changes reach, through the filters
the changes job computes, so a test whose job's gate misses a file the test reads passes every
merge group that changes that file, and fails later in a group that did not. The scheduled run
selects every job a merge group can run, with no selection by paths, so a test no filter selects
for the change that broke it still runs, at main's tip, within a day: it is the audit of the path
selection, and a job it fails that the merge groups before it skipped points at a read missing
from that job's gate under .github/ci-gates.

What it does not run: cancel-started, which cancels the runs of the groups the queue replaced,
while a scheduled run replaces none, and worker-image, which runs on a merge group's first attempt
alone (.github/ci-notes/ci-job-worker-image.md#why-the-job-runs-on-merge-groups-only).

Its hour, 16:37 UTC, and the reading it rests on: 2,564 merge-group runs of ci.yaml were created in
one week before this trigger was added (`gh api
repos/cybermonklabs/legion/actions/workflows/ci.yaml/runs?event=merge_group&created=…`, one query
per half day, since the API returns at most 1,000 runs for a query). Per UTC hour of creation:
00 126, 01 76, 02 86, 03 60, 04 100, 05 124, 06 115, 07 140, 08 161, 09 162, 10 124, 11 136,
12 171, 13 111, 14 83, 15 68, 16 61, 17 102, 18 111, 19 78, 20 98, 21 105, 22 94, 23 72. Hour 03
has one run fewer, but lies between dispatch-browser-nightly.yaml's full lane and e2e.yaml's
nightly; hour 16 is clear of every other schedule of the repository. A dispatched every-job run on
main took 45 min (run 46386407029), 56 min (46239011106) and 117 min (44273912999), so a run
started at 16:37 ends well before any other schedule starts. Minute 37 is off the hour: GitHub's
documentation of `schedule` says "High load times include the start of every hour"
(https://docs.github.com/en/actions/reference/workflows-and-actions/events-that-trigger-workflows#schedule).

Its group. The workflow's group of a scheduled run is `ci-schedule-<run id>`, and its
cancel-in-progress is false, so no run cancels it and it cancels none
(#what-a-newer-push-cancels-and-what-is-never-cancelled). Keyed on github.sha, a scheduled run
would be the group of the bypass check's dispatch of main at the same commit, and GitHub cancels a
pending run of a group when another is queued in it, whatever cancel-in-progress says (GitHub's
"Control the concurrency of workflows and jobs": "When a new job or workflow run is queued, any
existing pending job or workflow run in the same group is canceled"). It is keyed on the run id,
not the commit, because main can stay at one commit for a day and a re-run of an older scheduled
run keeps that run's id, so no two scheduled runs share a group either. No run of another event
can have such a group: a pull request keys on its number, a merge group and a dispatch of main on
a commit, and a dispatch of any other ref on that ref. ci-image-build.yaml's group keys a
scheduled run on its run id the same way (`ci-image-build-<Dockerfile>-schedule-<run id>`), since a called
workflow's `github` context is its caller's. ci-router-outputs.test.sh holds the group of a
scheduled run, two scheduled runs at one commit, and a copy of this file whose group has no
schedule arm, which keys a scheduled run on its commit.
A `formal-models-deep` dispatch is the exception to the dispatch rule above: of main or of another
branch, it uses `ci-formal-models-deep-<run id>`.

Its verdict, on main's tip. The changes job's ref step reads refs/heads/main on a scheduled run,
so ref_is_main is true, the ci-ok job is named `ci-ok`, and its step "Set every other ci-ok on this
head to this job's conclusion" runs, exactly as on the bypass check's dispatch of main
(#why-every-other-ci-ok-on-this-head-is-set-to-this-jobs-conclusion): the verdict stands on main's
tip, which is no pull request's head. pr-title checks nothing on a scheduled run, which carries no
pull request: find-pr-payload.sh, which reads one for a merge group alone, would hand
check-pr-text.sh the schedule's own payload, and that script would fail on it. So the job is named
`pr-title (schedule)`, which no ruleset reads: a pr-title that checks nothing never carries the
plain name (#why-a-dispatched-run-off-main-reports-under-names-of-its-own). check-ci-filters.sh
checks that name in `.github/scripts/ci_filter_coverage.py#dispatch_name`, and ci-router-outputs.test.sh holds the
scope step's schedule arm, with a copy of this file without it, which selects no job on a
scheduled run whose filters all say no.

private-names (#the-private-names-job-on-a-merge-group) runs on a scheduled run too, over main's
tip, and is named `private-names (schedule)` there, which no ruleset reads: the plain name, a
check main's ruleset requires, stays off every run a merge group did not start, as pr-title's
`(schedule)` name keeps the plain pr-title off a scheduled run. What the job runs on that run is
main's own: a schedule runs main's copy of this file over main's tip, so no pull request changes
it, and the job holds no list (PRIVATE_NAME_PUBLIC_ONLY=yes) and `contents: read` alone.
check-ci-filters.sh holds its name and its `if:` (workflow_paths.py's merge_group_check_name and
MERGE_GROUP_CHECK_JOB_IF).

## What a dispatched run of a branch selects, and when to ask for every job

A dispatched run of any branch but exactly refs/heads/main selects the jobs its own commit's diff
with its merge base with main touches: the filter step runs paths-filter over that diff with
the filters and the predicate a merge group reads, and every output takes the filter's verdict
as a merge group's does, the slow suites' included, since their lane term holds a suite
back on a pull request alone. So a branch that touched only a shell script runs that script's
harness step, lint and ci-ok, and not the Go suites, as the merge queue would. A diff that
touches ci.yaml still selects every job, since every filter names it (`ci_router`), and so does a
branch so far from main that its diff reaches every filter; a diff that changes how the filters
are computed selects every job whose filter it moves, as a merge group's does (below). The bypass check's
dispatch on main still selects every job: its run answers for a push the queue never tested, and
the push's range, not one diff, is what it must cover.

The `every-job` input (`gh workflow run ci.yaml --ref <branch> -f every-job=true`, default off)
selects every job on a branch too, as a run of main does. Use it only when the result needed is
of a job the branch's diff does not reach: checking that a suite still passes on the branch's
tree after a change outside its filter (which is a missing read in that job's gate under
.github/ci-gates to fix as well), or a full run to compare against main's. A test of the branch's own change needs no
input: its diff selects every job that reads what it changed. A branch with an open pull request
gets its result from the pull request's run and the merge group, and needs no dispatch at all.

The `round-trips` choice sets how a selected envoy-go job [measures its Postgres round trips](#the-round-trips-of-each-envoy-go-jobs-postgres) and defaults to `default`.
It does not select jobs; use `every-job` when the branch's diff does not select envoy-go.

The changes job's step "Read whether this run selects every job" decides it, and writes
every_job=true on a workflow_dispatch run whose ref step read exactly refs/heads/main, whose
`every-job` input is true, or whose ref is no branch: a tag's checkout can hold a tag named main,
which paths-filter would read as its base and diff the commit with itself, so a tag dispatch
keeps every job as before. It also writes every_job=true for every scheduled run
(#the-daily-run-every-job-a-merge-group-can-run-at-mains-tip).
A dispatch with `two-builds-previous` selects only the two-build job
(#a-dispatch-that-names-a-previous-build-runs-the-two-build-job-alone). A dispatch with
`formal-models-deep` selects only the formal-models job (#a-dispatch-can-run-the-formal-models-at-deep-depth).
The scope step writes `two_builds_alone` or `formal_models_deep` instead.
When a scope output is off, the step writes an empty string, not `false`, which an expression reads as true.
Every gated output opens with `steps.scope.outputs.every_job && 'true' ||`. The filter step runs on
`${{ !steps.scope.outputs.every_job && !steps.scope.outputs.two_builds_alone && !steps.scope.outputs.formal_models_deep }}`.
Rule 19 of .github/scripts/check-ci-filters.sh refuses a changes job without the scope step or a
gated output without the every-job term. Main's older `github.event_name == 'workflow_dispatch' && 'true' ||` term fails
the check rather than selecting every job on every dispatch of a branch.
.github/scripts/ci-router-outputs.test.sh evaluates ci.yaml's own steps and outputs
(.github/scripts/ci_router_outputs.py) and holds them to this: a dispatch of main, with every
filter saying no, selects every job; a dispatch of a branch selects for each filter exactly what
a merge group with the same verdict selects, and every job when every filter says yes; a tag
dispatch, `every-job` and a scheduled run select every job.

The changes job's step "Find the commit this run's change is measured against"
runs on such a dispatch, on a pull request and on a merge group
(#the-commit-a-change-is-measured-against), and on no run that selects every job or runs the
formal models at deep depth. It runs
.github/scripts/edited-migrations-base.sh, which finds the same commit for envoy-go-build's
migration check: it fetches main into refs/remotes/origin/main and both histories deep enough that
no newer common commit hides past the fetch, and prints the merge base, or fails the step when
the two histories share none. The filter generation is handed that commit as `CI_FILTERS_BASE`, as
a pull request's and a merge group's base are, so a branch whose diff changes how the filters are
computed is held against the merge base's own filters, and each filter it moves selects every path
(.github/ci-notes/ci.md#the-changes-job-computes-its-filters-when-it-runs). Handed none, a dispatch
of a branch would be the one run selected by the branch's own engine alone: a read dropped from a
helper every Bun gate shares would skip those jobs in the very dispatch meant to test the drop.
The step stays off a dispatch of main, where the script exits 2 for want of a migration-base.
The step must come before the generation step: the runner evaluates a step's `env:` when that
step starts, so a generation step that ran first would read `steps.base.outputs.sha` unwritten and
be handed no base. ci-router-outputs.test.sh holds the base the generation is handed on each
event, reading the generation's `env:` where the step starts (.github/scripts/ci_router_outputs.py
evaluates each step there; its `--group-base` is a merge group event's own base_sha, apart from
the base step's commit), and these copies of ci.yaml fail it: one whose generation step reads
no `steps.base.outputs.sha`, one whose generation step reads the merge group event's own
`base_sha` first, one whose generation step reads the pull request event's own `base.sha` first,
one whose filter step takes no base on a merge group, one whose base step runs on no pull
request, on no approval's run or on no merge group, one whose base step runs on a dispatch of
main, and one whose base step comes after the generation step.

## A dispatch that names a previous build runs the two-build job alone

`gh workflow run ci.yaml --ref <tag or branch> -f two-builds-previous=<commit or tag>` runs the
dispatch-two-builds job alone, with that commit as its previous build in place of the newest
legion-envoy-v* release in main's history. release-envoy-listener.yaml's release_publish
dispatches it at each legion-envoy-v* tag it pushes, naming the release before that one
(.github/ci-notes/release-envoy-listener.md#why-release_publish-dispatches-the-two-build-job-at-the-tag-it-pushed),
so every release commit carries a run that paired it with the release before it. The deployment
repository's move of Dispatch from one release to the next reads that run: a ci.yaml run at the
new release's commit that concluded success, whose job dispatch-two-builds passed and whose log
prints the earlier release's commit as PREVIOUS_COMMIT, the env of the step "Build the previous
build".

Without it no run held that proof for most releases. Of the 20 legion-envoy-v* releases from
v35.39.0 to v35.54.0, read 2026-11-28 23:19Z, the merge group's dispatch-two-builds job was skipped
by its filter at 9 release commits, and at 3 more it passed beside an older release than the one
before (its group's base predated that release's tag): legion-envoy-v35.50.0 beside v35.48.1,
v35.51.0 beside v35.49.0, v35.42.0 beside v35.41.0. A dispatch at a release's commit without the
input cannot pair it either: once the release is tagged it is the newest release in its own
history, so `--previous-release`, the resolve the job runs without the input, names the release itself
(workflow_dispatch run 46190613120 at legion-envoy-v35.53.0's commit 66566668d5 named 66566668d5),
and a tag dispatch selects every job, about 100 of them, any of which can fail the run.

The changes job's scope step writes two_builds_alone=true and every_job empty on a
workflow_dispatch that names the input. The filter step and the step "Say what decided each slow
suite on this run" are skipped, so every output reads as its job not selected, but
dispatch_two_builds and dispatch_two_builds_go, which read `steps.scope.outputs.two_builds_alone &&
'true' ||` right after the every-job term; rule 19 of .github/scripts/check-ci-filters.sh lets
those two alone read it. lint, priority-conflicts, `pr-title (dispatch)` and `ci-ok (dispatch)`
run as on any dispatch off main, and the base step and the filter generation run too, so the run
keeps its ci-filters artifact. The step refuses the input on a dispatch of main, whose ci-ok is
the bypass check's and sets every other ci-ok on main's head, and beside `every-job`, which asks
for the opposite. ci-router-outputs.test.sh holds all of this, and copies of ci.yaml without each
term fail it.

ci.yaml hands the input to ci-job-dispatch-two-builds.yaml as `previous`, empty on every other
run. Its step "Resolve the previous build's commit" resolves it with `build-dispatch-build.sh
--commit <it> --resolve`, which refuses a commit outside the history of HEAD or older than
legion-envoy-v30.11.0, and prints the release tags at it. The previous build's cache entry is the
one ci-caches.yaml saved in main's scope when that release was tagged. The `if:` of
dispatch-two-builds-same admits no dispatch, so the run skips it.

## A dispatch can run the formal models at deep depth

Dispatch `ci.yaml` with `formal-models-deep=true` on a branch. Set `formal-models-models`
to space-separated model IDs, or leave it empty for every model. The scope step refuses
tags and combinations with `every-job` or `two-builds-previous`.
A deep dispatch skips the base step, the paths filter and the slow-suite statement.
It selects only `formal_models` among filtered jobs.
The router's always-run jobs and final checks still run.
On main, this limited run reports `ci-ok (dispatch)` and does not change other `ci-ok` checks.

ci-results.yaml's scheduled run, at 03:23 UTC on main, runs at deep the models a program check
names ([its job formal-models](#why-the-ci-results-workflows-are-a-pair-and-why-their-jobs-hold-no-private-input));
any other model runs at deep only on such a dispatch.
Each deep router dispatch has its own workflow-level group. At deep depth each leg has a
concurrency group keyed by ref and the matrix entry's `id` (the model, or `<model>/<leg>` for a
leg of a depth's `legs`), with `cancel-in-progress: false`. A newer run can replace a pending run
of the same ref and entry, but never a running one.

## The commit a change is measured against

The changes job hands the filter generation the commit the run's change lands onto
(`CI_FILTERS_BASE`), and the generation compares the base tree's filters with this tree's when the
change touches a file the filters are computed with: on a merge group, main's commit under the
group, the merge base of the group's head with main; on a pull
request, and on the approval-time run of a large one, which runs under pull_request_review and
checks out the same merge commit
(#a-large-pull-request-runs-its-slow-suites-once-at-the-approved-head), the first parent of the
merge commit the run checked out, which is main as GitHub merged the branch into it; on a
dispatch of a branch, its merge base with main
(#what-a-dispatched-run-of-a-branch-selects-and-when-to-ask-for-every-job). The step "Find the
commit this run's change is measured against" finds all three with
.github/scripts/edited-migrations-base.sh, which picks the base of envoy-go-build's migration
check by the same rule.

At `ci` depth, the models command uses the same base on a pull request, its approval run
or a merge group. A scheduled run selects all models, as does a router dispatch at `ci` depth
when its filter selects the job.

The pull_request event's own `base.sha` is not that commit. It is the commit the branch is based
on, older than the merge commit's first parent whenever main has moved since: in 98 of the 149
pull-request runs created 2026-11-26 03:31-05:30 UTC. Measured against it, the diff to the merge
commit holds main's own commits since then, so the generation counted main's files as files the
change touches: 35 of those runs counted at least one, 21 of them none of the pull request's own,
and each of those 21 ran the base tree's generation (about 18 s) for main's files alone. Every
filter main's commits had moved since the branch's base was `'**'` in such a run, and selected its
job though no file of the pull request reaches it: 474 job-minutes (530 billed) in those 21 runs,
the browser suite's pull-request lane, dispatch-ui and envoy-infra-build among them. The
paths-filter step takes no base on a pull request: it reads GitHub's list of the pull request's
own files.

A merge group's own `merge_group.base_sha` is not that commit either. The queue builds each group
on the head of the group ahead of it, so for every group behind the queue's front that base is the
group ahead's head, and a diff from it holds the group's own entry alone. With the queue's "Only
merge non-failing pull requests" setting off (`HEADGREEN` grouping), the queue merges the entries
ahead of a passing group although their own groups failed, so a check that read the group's own
entry alone would let an entry land on the pass of a group that never checked it. Measured from
main's commit under the group, a group runs the jobs and checks of every entry ahead of it too, so
a group that passes has checked every entry it lands. The cost: a group of several entries runs
the union of its entries' jobs and checks, more than its own entry selects; with the setting on,
every group must pass anyway, so that union buys nothing there. Once the group ahead has merged,
main's tip is that group's head, and the base moves up to it.

Every step that checks a merge group's change reads this one commit, which
edited-migrations-base.sh finds: the filter generation and the paths-filter step's `base`,
envoy-go-build's edited-migrations check and the pmdoc differential that takes its base,
text-checks' step "Point origin/main at the commit this run's tree lands onto", the formal-models
job's step "Select models" (.github/workflows/ci-job-formal-models.yaml), which selects the
models a change reaches at `ci` depth from it, the lint job's
daemon API contract check and its ShellCheck step, which both read the commit the job's step
"Find main's commit under this merge group" found once, the tool-fallback job's checkout of the
merge base for its negative control, the ratchet of dispatch-ui's clone gate
(packages/dispatch/web/scripts/clone-gate.ts), which reads the base's clone baseline,
priority-conflicts, which holds every pull request of the range to the approved and queued
priority pull requests (#why-a-change-that-conflicts-with-a-priority-pull-request-fails), and
pr-title, whose find-pr-payload.sh hands check-pr-text.sh every pull request of the range
(#the-pr-title-job-what-it-checks-and-why-it-posts-nothing); those two read the range through
.github/scripts/merge-group-entries.sh, its one reader. Each job finds it for itself: lint,
text-checks, priority-conflicts and pr-title run when the changes job failed too, and a changes
output carries only filter verdicts and `ref_is_main` (`.github/scripts/check-ci-filters.sh`).
The ci-ok job's hold and ci-ok's report keep the event's `base_sha`: they are the queue's
mechanics, not checks of the change. The hold waits until the queue's branch is at the group's
parent, and the report (.github/actions/ci-ok-report) names the group's parent and the queue's
branch.

## The commit main pointed at before the push the bypass check read

The commit main pointed at before the push the bypass check read. It has two readers, and a
change to the input's name or to what the bypass check passes changes both.

- envoy-go-build and text-checks take it as an input ci.yaml passes their jobs, and
  .github/scripts/edited-migrations-base.sh: envoy-go-build compares every migration it holds,
  and text-checks the move registry (tools/moves/registry), with this run's tree, the range the
  push landed. A dispatch on main without it fails envoy-go-build's check, which cannot tell what
  the run lands. A dispatch on another branch without it compares with the branch's merge base
  with main.
- The clone gate of dispatch-ui (`packages/dispatch/web/scripts/clone-gate.ts#baseCommit`)
  reads `inputs.migration-base` from the event payload at GITHUB_EVENT_PATH, not as an input
  ci.yaml passes its job, and compares the head's clone baseline with that commit's, so a bypass
  push that grew the baseline fails. A dispatch without it, on main or on a branch, compares
  the head's baseline with itself and passes, printing that the head is its own base: a branch
  reaches main only through a pull request and the merge queue, where the gate reads the real
  base.

## What a newer push cancels, and what is never cancelled

A newer push to a pull request cancels its older run, waiting or running. On pull_request the key
is the pull request's number: tests-closed.yaml joins this same group when the pull request
closes, cancelling what still waits or runs, and a merged pull request's closed event carries
github.ref = the base branch, so the number is the only key that names the pull request on every
event. A reopen within about a minute of the close can race tests-closed.yaml's run:
tests-closed.yaml says what happens and what to do. A merge group is a group of its own per
commit (its head) and is never cancelled: the queue waits for its ci-ok. A `formal-models-deep`
dispatch uses its run ID in the workflow-level concurrency key, so that group cancels nothing.
See [the deep dispatch section](#a-dispatch-can-run-the-formal-models-at-deep-depth) for the
legs' own groups. Other dispatches of a ref other than main key on that ref
(`ci-refs/heads/<branch>`) and cancel the ref's older dispatched run, waiting or running:
the newer dispatch tests the ref's newer state, and the
older run's `ci-ok (dispatch)` is required by nothing
(.github/ci-notes/ci.md#why-a-dispatched-run-off-main-reports-under-names-of-its-own), so a
cancelled one blocks no merge. A re-run of an older dispatched run of the branch (`gh run rerun`)
joins that same group, so it cancels the branch's newer dispatched run, waiting or running, and
tests the older commit in its place: re-run only the newest dispatch of a branch, or dispatch
again. A dispatch that names two-builds-previous
(#a-dispatch-that-names-a-previous-build-runs-the-two-build-job-alone) adds that input to the key
(`ci-refs/tags/<tag>-<previous>`; on main, which the scope step refuses, `ci-<commit>-<previous>`),
so release_publish's run at a release's tag, which names the release before it, and a run a
person or another workflow starts at that tag beside another release are two groups, and neither
cancels the other: the deployment repository's move of Dispatch can read a run of either kind.
Two dispatches of one ref that name the same previous build share a group, and the newer cancels
the older. Keyed on the ref alone, the second cancelled the first: on 2026-11-29, run 46273103161
at legion-envoy-v35.60.2, naming legion-envoy-v35.51.1's commit, cancelled that tag's
release_publish run 46271851086, which named legion-envoy-v35.60.1's. A dispatch of main
without `formal-models-deep` keys on its commit and is never cancelled: each bypass check's
run answers for its own push. That one comparison is GitHub's
`github.ref != 'refs/heads/main'`, which ignores case, so a dispatch of a branch spelled
refs/heads/Main keys on its commit and is never cancelled either; it errs toward running, and
the selection reads the ref step's exact shell test, not this. GitHub compares concurrency group
names without regard to case too, so two branches whose names differ only in case share one
group, and a dispatch of one cancels the other's.
A scheduled run is a group of its own, keyed on its run id (`ci-schedule-<run id>`), and is never
cancelled; it cancels nothing either, since no run of another event can have that group
(#the-daily-run-every-job-a-merge-group-can-run-at-mains-tip).

## Why the router's permissions block holds those two scopes

Read-only but for the two scopes the ci-ok steps use: `actions: read` reads the run's jobs,
which the ci-ok-report step names in the check it posts, and `checks: write` posts ci-ok (the
ci-ok job's reconcile step reads and PATCHes check runs with it too). The token also clones,
downloads pinned tools, and, in `changes`, reads the pull
request's file list, which this public repository serves without `pull-requests: read`. The
jobs whose scopes differ declare them in blocks of their own: pr-title (what check-pr-text.sh
and find-pr-payload.sh read, and neither of the two above, since it posts nothing),
priority-conflicts (its read of the priority pull requests beside the ci-ok-report step's two),
ci-images (the ghcr.io push its copy makes) and worker-image (the image
push and its attestation's scopes). docs-pages.yaml publishes the site to GitHub Pages.

## ci-ok's classes are read off each job's if

ci-ok judges each job by one of four classes, and no list beside the jobs names them: each
job's own `if:` says which (.github/scripts/ci-ok-classes.jq). A job CI_OK_EXEMPT does not
name is selected by the one output of `changes` its `if:` tests for 'true', on a pull request
only when its `if:` also holds `github.event_name == 'pull_request'`; a job whose `if:` tests no
output runs on every change. A job whose `if:` also holds `github.event_name == 'merge_group'` is
selected on a merge group only (.github/ci-notes/ci-job-worker-image.md#why-the-job-runs-on-merge-groups-only).
A test that an output is not 'true' counts as a test of that output:
it skips the job on a run that selects that output, where ci-ok, judging the job by one output,
would fail the skip, so a job carrying one is in no class and belongs in CI_OK_EXEMPT, as
dispatch-references does. The list of matched
filters gates steps, never a job. ci-ok.sh and
ci-ok.jq say how a class decides a job's verdict.
The ci-ok job's "Read ci-ok's classes off each job's condition" step reads them out of this file
(.github/scripts/ci-ok-classes.sh) and hands them to its verdict; ci-ok-report.sh, which runs from
a composite action this file hands its job's own inputs alone, reads them the same way out of
this file at the commit the run checked out. `.github/scripts/ci_router_outputs.py#held_back`
reads them through the same program (.github/scripts/ci_ok_classes.py): a job ci-ok reads as pull
request only holds nothing back, though its output may read the labels, so the outputs of those
jobs are left out of the slow suites it lists. lane-verdicts.py, which prints a line for each of
those suites, reads the classes through it too, to name each one's job
(.github/ci-notes/ci.md#the-changes-job-says-what-decided-each-slow-suite).
No reader works a job's class out a second way: check-ci-filters.sh refuses each job the program
leaves in no class, one whose `if:` tests two outputs or one for not 'true', and
ci-ok-report.test.sh holds the program to each shape of `if:`. This file's env carries no list of
the classes: check-ci-filters.sh refuses an env that still binds CI_OK_SELECTED_BY,
CI_OK_PULL_REQUEST_ONLY or CI_OK_ALWAYS_RUN, the lists every pull request that added a job once
edited beside every other one, and .github/scripts/ci-router-carry takes them out of a branch
made before.

## The jobs that run on every change

The jobs that run on every change: no `changes` output gates one, so ci-ok-classes.jq reads each
as always run, and ci-ok passes only when each of them succeeded — a skipped, cancelled or
absent one fails the verdict, since nothing else says the job ran. `changes` is here because
it selects every other job, `lint` because every change is linted, and `priority-conflicts`
because any change can conflict with a priority pull request
(.github/ci-notes/ci.md#why-a-change-that-conflicts-with-a-priority-pull-request-fails). ci-ok.sh
reads this class rather than knowing those names, and every job of ci.yaml but those CI_OK_EXEMPT
names is in exactly one of the four classes.

## The jobs outside ci-ok's accounting

The jobs outside ci-ok's accounting, each for a reason of its own. `cancel-started` exists
only to stop a merge-group run the queue has already thrown away, so it runs only on
`merge_group`, holds `actions: write`, runs no dependency code, reports no result to ci-ok
and is no job any verdict waits for. `ci-ok` is the verdict: it reports nothing to itself,
and the jobs it judges are its `needs:`, which check-ci-filters.sh holds to every job of this
file but the exempt jobs. `pr-title` is another check main's ruleset requires, carried by that
job's own check run: its result is nothing the verdict waits for, it carries no report step,
and the queue reads it as a check of its own, so a verdict that needed it would only make one
required check wait for the other. `dispatch-references` runs a slice of the browser suite on
a pull request for feedback alone: the merge queue's full lane gates every row of it already,
and a required check is the repository owner's to change, so it carries no report step and
the verdict waits for nothing of it
(.github/ci-notes/ci.md#the-reference-rows-preview-job
says the rest).
`changelog-fragments` gives pull request authors warnings and never gates a merge.
It checks out the pull request's merge commit and checks only fragments added relative to its first parent.
Use `--custom Issue=pr<number>` for the filename's issue part and the `Issue` field.
The checker finds deployment project prefixes in the repository's `legion/<KEY>-<number>` branches.
In other fields and the body, it warns only for keys with one of those prefixes, apart from `LEGION` and the placeholder `ACME`.
The step log lists every finding, including findings past GitHub's annotation limit.
`private-names` runs on a merge group's first attempt, for the check of that name: its result is
the group's `private-names` check run, so it carries no report step, and the verdict waits for
nothing of it (the next section says why the job exists). On the daily run it runs as
`private-names (schedule)`, and a failure of it shows in the run's conclusion.
That check asks none of the ci-ok rules of a job named here, and refuses
one that carries the ci-ok-report step: ci-ok.sh fails a result for a job in none of its
classes. The list is a JSON array written over lines rather than one long one, and it is the one
list of ci-ok's this file keeps: a job outside the accounting is a decision, which no `if:` says.

## The private-names job on a merge group

.github/workflows/private-names.yaml reports `private-names` on each same-repository pull
request's head, from a `pull_request_target` run that checks the head and its text with the
deployment's own list (.github/ci-notes/private-names.md). No `pull_request_target` run comes on
a merge group, so once main's ruleset requires `private-names`, the queue needs that check from
this job: it runs on the group's first attempt, holds no secret, since a pull request's own
workflow files run it, and runs the rules check-private-names.sh spells over the group's tree
(PRIVATE_NAME_PUBLIC_ONLY=yes). Its name is an expression that is `private-names` only where a
group's first attempt runs it. On the daily run the job runs as `private-names (schedule)`
(#the-daily-run-every-job-a-merge-group-can-run-at-mains-tip), and on every other run GitHub
skips it and its check run carries the expression's text, never `private-names`: a skipped job's
check run is a pass, and a pull request's head must get `private-names` from the list's run and
nothing else.

## Why changes, pr-title, cancel-started and ci-ok run on arm64

changes, pr-title, cancel-started and ci-ok run on arm64: each runs JavaScript actions and
shell scripts over the image's own gh, jq, yq, git and coreutils, and builds or fetches no binary,
so the architecture reaches nothing they compute; at busy hours the x64 pool queues a job for
about 15 minutes where the arm64 pool starts one in seconds (INFRA-4222). priority-conflicts
runs there for the same reason: git, jq and gh are all it runs.

## Why a change that conflicts with a priority pull request fails

A pull request labelled `priority` merges first. No other change may land ahead of it a conflict
with it, which would leave the priority pull request, once approved or queued, to resolve a
conflict it did not make. The priority-conflicts job runs .github/scripts/priority-conflicts.sh on
every pull request that is not a draft and on every merge group, and no output of changes gates it, so
ci-ok fails with it and the check is required without a change to main's ruleset. A person
asked for exactly that: a blocking check that holds every other change to the priority pull
requests all the time. The script's header says what it reads, what counts as a change's
conflict, and why a read it could not make fails the check rather than pass it.

The label is read live on every run, through GraphQL, a page of 100 at a time, and the check makes
no Dispatch call: whoever keeps the label in step with the priorities moves it on the pull
requests, and the next run reads it. Only a priority pull request that is approved or in the merge
queue is held against other changes: one still in review may change much before it lands, and
holding every other pull request to a head that may not merge would block work for nothing. A
change whose every pull request is labelled `priority` is not held to the others; a priority pull
request in a merge group with other pull requests is judged with them. In a merge group the change
is every squash commit from main's commit under the group to its head
(#the-commit-a-change-is-measured-against), which .github/scripts/merge-group-entries.sh lists:
the group's own pull request and each entry ahead of it, which the queue lands with the group. So
a group behind an entry that conflicts with a priority pull request fails too, and a priority
pull request that is itself an entry of that range is passed over as one of the change's own,
since it lands with the group. Where the group conflicts with a priority pull request, the script
judges each commit of the range on the commit before it, and the failure names the pull requests
whose own commits add the conflict, each to merge main. A priority entry is never one of them:
priority pull requests are not held to each other, so a conflict that only a priority entry's
commit adds, such as an entry ahead that conflicts with another approved priority pull request,
fails neither that entry's group nor the groups behind it. Where no one commit adds the conflict
alone, the failure names every pull request of the group that is not labelled `priority`.

A priority pull request that has fallen behind main does not fail every other change in the
conflicts it already has with main. The plain merge of a change with such a head carries every one
of those conflicts, and on 2026-11-26 the one approved priority pull request, #4156, conflicted
with main in 304 files, so a check of the plain merge would have failed every pull request of the
repository. Where the plain merge conflicts, the script merges the change's base with the
priority pull request too and counts only the conflicts the change's merge adds to that one: a
new conflict anywhere, inside a file the priority pull request already conflicts on or not, fails
the check, and one the base's merge holds alike does not. The script's header says how it tells
them apart.

Both events, because they answer two questions. On a pull request the check tells the author at
once, at the push, and judges the change as the queue will land it, one squash commit on its
base, so a pull request a priority pull request is stacked on gets the verdict its merge group
will get. The merge group is the gate: a pull request that passed before a priority pull
request was approved is checked again when it is queued, against the priority pull requests
approved or queued then, and the ci-ok-report step posts the failing ci-ok as soon as the job
fails at the front of the queue. A failure names the priority pull request, its title and the
files, and the remedy: wait for it to merge, then merge main and resolve the conflict.

What it costs: one ubuntu-24.04-arm job on every pull request push and every merge group, which
is a standard runner of a public repository and bills nothing. Its timeout is 10 minutes; it
fetches only when a priority pull request other than the event's own is approved or queued, and
the script's header counts the git merge-tree runs it makes for each.

## What the priority-conflicts job's scopes are for

`pull-requests: read` is the script's one read: the open pull requests labelled priority,
through GitHub's GraphQL API. `contents: read`, `actions: read` and `checks: write` are the
ci-ok-report step's, the step every job ci-ok judges ends with. The script's fetch needs no
token: this repository is public, and the script fetches it anonymously, as the ci-ok job's hold
step reads the queue's refs.

## What the changes job selects, and the two terms every job carries

Selects the jobs that read what this change touched. Skipped on a draft pull request, so no
test job runs; marking it ready for review starts a run that selects by the same diff.

Also skipped on a re-run attempt of a merge-group run, by a term every job of this file but
the two named for a required check — `ci-ok` and `pr-title`, each of which refuses such an
attempt in a step instead — carries:
`(github.event_name != 'merge_group' || github.run_attempt == '1')` in
a job that runs on more than one event, and `github.run_attempt == '1'` in
`cancel-started`, which runs on merge_group alone, in `private-names`, beside its
`github.event_name == 'merge_group'`, and in `worker-image`, beside its own
(.github/ci-notes/ci-job-worker-image.md#why-the-job-runs-on-merge-groups-only). No job may lean on this one's skip
instead: `gh run rerun --failed` leaves out a `changes` that succeeded and hands the attempt
that job's outputs again, so an `if:` testing only `needs.changes.outputs.<x> == 'true'`
would run the job again in full, and its own report step would post a failing ci-ok on the
dead group's head the moment it failed. .github/scripts/check-ci-filters.sh holds every such
job to its term. A group is tested once: the queue tests a pull request it removed again
when it is added again, and a merge-group run `cancel-started` or
.github/workflows/merge-group-removed.yaml force-cancelled tests a group the queue has thrown away, so
a passing re-run of it would put a ci-ok on a head no queue entry waits for. A re-run must
therefore test nothing and post nothing; the jobs of it that do run are `ci-ok` and
`pr-title`, neither of which can be skipped without leaving a passing required check behind,
and each concludes the failure such an attempt must get in a step instead
(.github/ci-notes/ci.md#why-a-re-run-attempt-of-a-merge-group-run-is-refused-in-a-step and
.github/ci-notes/ci.md#why-pr-title-refuses-a-re-run-attempt-in-a-step-of-its-own say why).

## Why the docs output is selected like any other

Selected like any other job now that no run of this workflow is a push to main.
docs-pages.yaml still builds and deploys main's site, on a push trigger of its own.

## The fast half of a split job comes back on every push

tooling_checks, pi_legion_build and envoy_infra_build select the halves of three jobs that a
pull request runs: the builds, lints, typechecks, vets and fast tests that shared a job with a
slow suite until that job was split in two
(.github/ci-notes/ci.md#which-lane-a-job-runs-in-the-pull-request-or-the-merge-queue). No hold
term, only the every-job one, so they come back on every push, as envoy_go_build does
(.github/ci-notes/ci.md#why-envoy-gos-build-and-checks-come-back-on-every-push). The slow half
keeps the old job's id and output and takes the hold term: test, pi_legion and envoy_infra_go.
Each half runs all its steps wherever it runs, or its own output skips it, so no check of
either reads `success` for a step that did not run.

## Why the daemon's Go suite has an output of its own

The daemon's Go suite, a job of its own since dispatch://INFRA-1413: the test job used
to carry it behind the `test` output, so a change to a shell script ran it too. It is a slow
suite (.github/ci-notes/ci.md#how-a-slow-suite-is-held-back-on-a-pull-request): 43.1 minutes at
the 90th percentile of a pull request's run on 2026-11-22.

## Why the plugin pack has an output of its own

The one test of that suite that packs the two plugin releases, in a job of its own: its
pack reads bun.lock, so with it in daemon-go a lockfile change ran the daemon's whole Go
suite (dispatch://INFRA-1413, A4).

## Why the step-models chain is a job of its own

The chain drives both real harnesses behind the real shim and the real daemon, in a job of its
own. It is the one job of ci.yaml that runs the daemon's `e2e` build tag. Its two tests need Oh My
Pi, Claude Code, a Postgres service and a NATS image, which no other daemon lane needs together.
It is a slow suite (.github/ci-notes/ci.md#how-a-slow-suite-is-held-back-on-a-pull-request): the
merge queue runs it on the tree the change lands as. Its steps are in
.github/workflows/ci-job-plugin-pack.yaml, which it shares with plugin-pack. ci.yaml may call no
more reusable workflows, and that file is the nearest one. Both jobs run named tests of
internal/daemon on the real Oh My Pi, off the go-daemon cache family
(.github/ci-notes/ci.md#two-jobs-that-call-one-file).

Its step joins `-tags e2e` with `-run`, so it runs those two tests and none of internal/daemon's
untagged tests. Its untagged companion is `daemon-go-race-legs`. The one run of the package untagged
is that matrix's step "Test the concurrent packages under the race detector", whose legs ci-ok
reads through ci.yaml's daemon-go ([below](#a-job-split-into-legs-is-judged-through-its-caller)).
The `TAG_RUNS` entry of `.github/ci-gates/step-models-chain.py` holds `daemon_go_tests` to every
file this job's step reads. That entry selects no job: ci.yaml's own label terms turn each
output on. So a pull
request that needs this job's result at its head carries `lane:step_models_chain` and
`lane:daemon_go_tests` together. `lane:step_models_chain` alone runs the tagged
job while its companion stays off. Such a run is not the paired result
(.github/ci-notes/ci.md#a-lane-label-turns-on-one-slow-suite-on-a-pull-request).

## Why the private-name port harness has an output of its own

The private-name port harness, in a job of its own: it builds the `legion` binary of
this head, so as a step of the test job it put that build's whole closure on the test
filter (dispatch://INFRA-1413).

## Why the session message-wait suite has an output of its own

The session message-wait suite, in a job of its own: it is the one test of the test job
that needs a database, and a Postgres service there would start one for every change
that selects any of that job's harness steps.

## One list for the test job's step gates

Each `*.test.sh` step of the test job, and tooling-checks' guides layout step, has a filter of its
own naming that harness and the script it tests (the guides' step, the guides), so the step runs
when either changes and skips when neither does. Each job's own filter names every one of these
lists, since a step gate decides nothing in a job that was not selected.

The steps read those filters out of one output of the changes job, `matched_filters`: the
paths filter's own `changes` output, the JSON array of every filter that matched
(`["release_push_test","test"]`, written by JSON.stringify), or `all` on a run that selects every
job, whose filter step is skipped, and on a run whose filters fell open: the fallback file
(#the-changes-job-computes-its-filters-when-it-runs) is named from the changes job's outputs and
holds none of these filters, and the generate step's `every_filter` output, which the script
writes `true` with that file, turns the list to `all`. Without that term every step gated on the
list would be skipped on exactly the run whose filters could not be computed, which is the run
the filter engine's own harnesses must run in. A dispatch of a branch runs its filter step over
its diff with its merge base with main, so its list is that step's and it runs the harnesses its
diff reaches, as its merge group would
(.github/ci-notes/ci.md#what-a-dispatched-run-of-a-branch-selects-and-when-to-ask-for-every-job):
the output opens with the every-job term, `steps.scope.outputs.every_job && 'all' ||`, as every
other output does, and a `github.event_name == 'workflow_dispatch'` term there would run every
harness on every dispatch of a branch. Each of ci-job-test.yaml's two callers hands it on as one
input, `matched-filters`, and the whole of each gated step's condition is
`inputs.changes-result != 'success' || inputs.matched-filters == 'all' ||
contains(inputs.matched-filters, '"<filter>"')`, with one more `|| contains(...)` term for each
other filter whose match also runs the step (the step that fetches the computed filters runs for
either of the two harnesses that read them). The quotes make the `contains` match one whole
name of the array: `ci_tools_test` without them would match `mirror_ci_tools_test` too. Before,
each gate was an output of the changes job and a `with:` line of its calling job, about 197
bytes of ci.yaml per gate, in a file .github/scripts/check-workflow-files.sh holds under 64,000
bytes; replacing the 50 of them with this one output took 10,512 bytes out of the file, and a
gate added now costs ci.yaml nothing.

.github/scripts/check-ci-filters.sh reads a step's filter out of the `contains` as it reads one
out of an output (rules 2 and 3, both through one reader, `gated_filters`); rule 2 asks an
output of the changes job only of a filter read through one, since the list hands on every filter
that matched. It holds the shape:
rule 19 holds `matched_filters` to its one value, `all` on a run that selects every job and on a fall-open
run included, and its job to one step of id `generate` running the generation; it refuses a
gate declaring a filter named `changes`, under which the paths filter would write that filter's
verdict in place of the list, or `<another filter>_count` or `_files`, names the paths filter
writes those filters' counts and files under, and refuses a filter name JSON would escape or two names that
differ only in case, which the quoted `contains` (GitHub's ignores case) could not tell apart;
rule 23 refuses a condition naming the list that is not that whole shape (`!= ''`, a `!` before
a `contains` or a term after the last, a `contains` without the quotes, a missing `all` or
result term), a job-level
read of it, and, in a condition or in any other `${{ }}` of a job, a spelling of the changes job
or an input it does not read (`needs['changes']`, `outputs['x']`, `INPUTS.x`, `inputs['x']`,
`toJSON(inputs)`). It also refuses every other read of a value that carries every filter's
verdict - the list, `filter_verdicts`, the ci-ok payload (`toJSON(needs.changes)`, which holds
both), `toJSON(needs)` and every job's outputs through `needs.*` (but `needs.*.result`): in a
condition but the payload's `!= ''`, which asks only whether ci.yaml is the caller, and in a
`run:`, `env:` or `with:` but ci.yaml's own `with:` to a called workflow, the ci-ok report
action's `changes:` and the ci-ok job itself. A step that read one of them for a filter
(`case '${{ inputs.matched-filters }}' in *apx*)`) would be gated on a filter no rule reads. No
job is gated on the list: ci-ok reads a job as selected by the output that is `'true'`
when changes selects it (ci-ok-classes.jq), and the list is never `'true'`, so each job
keeps an output of its own.
.github/scripts/ci-router-outputs.test.sh evaluates each gated step's `if:` through the `with:`
that ci.yaml's calling job passes, as GitHub would (`ci_router_outputs.py --steps`): with each
filter matched alone, the steps that run are exactly the steps naming that filter, a dispatch of a
branch hands on its filter step's list and runs the steps it names, and every one runs on a run
that selects every job, on a fall-open run and when changes did not succeed.

## Why the browser image's build carries no label term

The browser image's build. No label term, and none is wanted: the image is what the
shard and alone jobs of .github/workflows/dispatch-browser.yaml pin, so gating its build behind a label would leave a pull request that edits
the Dockerfile writing a row whose digest the package does not hold, which the
ci-images job then refuses.

## The browser suite's two outputs, one per lane

Two outputs, one for each caller of .github/workflows/dispatch-browser.yaml that ci-ok needs.
Both gates start with browser_gate in .github/scripts/ci_job_reads.py. The full gate also names
packages/envoy/internal/cipher/store/**. dispatch_browser_pr selects the dispatch-browser-pr job,
which runs the `pull-request` lane's `@pr` rows on each selected push.
When the same pull-request run selects the full lane, its output is false: the full lane runs
every one of those rows and the same embedder check, so a second invocation adds no coverage.
The condition checks the full lane's paths as well as `lane:dispatch_browser`.
With no full-lane selection, the pull-request lane still runs. ci-ok requires the selected full
lane to succeed and explains the subset's skip as coverage on this head, not work deferred to
the merge queue. If generation widens every filter to every path, a labelled pull request
selects the full lane alone.
dispatch_browser selects the dispatch-browser job, which runs the full lane, a slow suite held
back as the others are, with its own label `lane:dispatch_browser`. A job runs whole or not at
all, so the two lanes are two jobs, and their checks carry the caller's id:
`dispatch-browser-pr / shard (1)` on an ordinary pull request; `dispatch-browser / shard (1)`
when the full lane is selected, on a labelled pull request or in the merge queue.
.github/ci-notes/ci.md#what-the-lane-input-reads says what each lane runs. The third
caller, dispatch-references, runs the `references` lane behind an output and a narrower filter
of its own, and gates nothing
(.github/ci-notes/ci.md#the-reference-rows-preview-job).
If an issue names browser checks in its `ci_check` blocks, use only one browser lane.
For `@pr` rows, use `dispatch-browser-pr / <job>` unless another check of the issue already needs the full lane.
In that case, use `dispatch-browser / <job>` for those rows and keep `lane:dispatch_browser` on.

## Which lane a job runs in: the pull request or the merge queue

A pull request's run is a fast filter: the builds, the vets, the format, typecheck and lint
checks, and the fast tests. The merge queue runs a job when the queue's own generator selects it,
on the tree the change lands as, except the two jobs that run on a pull request alone (below),
so a slow test runs once, in the queue, and main stays green. The rule that
sorts a job, read off its pull-request runs (attempt 1, every leg of the job that ran succeeded,
a job's time from its first leg's start to its last leg's end; the numbers below are
2026-11-22's):

- A job whose pull-request run takes 10 minutes or less at the 90th percentile runs on a pull
  request wherever its paths select it.
- A build, vet, format, typecheck or lint check runs on a pull request whatever its job's time,
  so a change that does not build or is not formatted fails while its author still has it.
- Every other test is a slow suite: the merge queue runs it when the queue's own generator selects
  it, and a pull request runs it only
  under its `lane:<output>` label, for a need the pull request names
  (.github/ci-notes/ci.md#a-lane-label-turns-on-one-slow-suite-on-a-pull-request says what the
  label is for, and that no label runs them all). A slow suite is held back through its job's
  `changes` output
  (.github/ci-notes/ci.md#how-a-slow-suite-is-held-back-on-a-pull-request). No job runs in part:
  a job that held a slow suite beside steps a pull request runs is split in two, the slow half
  keeping the job's id and output and the other half a job of its own, so each runs all its
  steps wherever it runs
  (.github/ci-notes/ci.md#the-fast-half-of-a-split-job-comes-back-on-every-push).

What that gives, with each job's 90th percentile in minutes:

- held back: daemon-go 43.1, envoy-go 39.1, envoy-go-race-api 36.4, envoy-go-race-docs 33.7,
  dispatch-memory 32.5, envoy-go-race 29.8,
  envoy-go-claim-model 21.1, dispatch-multiprocess 18.7, envoy-go-checks (24.0 as the one job
  it was; its script tests 17.4), pi-legion (14.8 as one job), envoy-infra-go (14.0 as one
  job), test (12.3 as one job), dispatch-browser (the full lane), dispatch-two-builds 13.7,
  envoy-smoke 11.4 and step-models-chain (unmeasured when it joined; its step's own -timeout is
  40 minutes);
- on the pull request: envoy-go-build 6.8 and the halves split off the jobs above -
  tooling-checks 1.0, pi-legion-build 0.8 and envoy-infra-build 3.0 - dispatch-browser-pr 14.2,
  and every other job, each at 9.8 or less.

dispatch-browser-pr is the one exception the rule names: at 14.2 minutes it is above the line,
and it stays on the pull request, since its rows tagged `@pr` are the ones a change to the
dashboard is held to (.github/ci-notes/ci.md#the-browser-suites-two-outputs-one-per-lane).
A job whose numbers cross the line moves class by the same rule. dispatch-references is in
neither class: it is outside ci-ok, runs on a pull request alone and never in the queue, whose
full lane already runs every row of it
(.github/ci-notes/ci.md#the-reference-rows-preview-job). dispatch-browser-pr, the one job ci-ok
reads as pull request only, runs on a pull request alone too, and ci-ok accepts its skip in the
queue (.github/ci-notes/ci.md#ci-oks-classes-are-read-off-each-jobs-if). worker-image runs in the
queue alone (.github/ci-notes/ci-job-worker-image.md#why-the-job-runs-on-merge-groups-only).

What this accepts: a slow test that would have failed the pull request now fails first in the
queue, where the failure takes the entry out and the queue rebuilds the groups behind it. Every
build, vet, format, typecheck and lint failure, and every failure of a fast test, still comes
back on the pull request. A large pull request, where a slow failure in the queue is likeliest
and costs most, runs its slow suites once more before the queue, at the head a reviewer
approves (.github/ci-notes/ci.md#a-large-pull-request-runs-its-slow-suites-once-at-the-approved-head).

Why a slow suite runs in the queue and not on every pull request its paths select, measured on
2026-11-27 (dispatch://INFRA-3862) over the merge groups of 2026-11-25 and 2026-11-26 (1,085 runs;
289 pull requests merged) and 420 pull-request runs whose paths verdicts ci-ok logged: a merged
pull request had 10.98 pull-request runs and 3.75 merge-group runs, rebuilds included. So every
slow suite cost fewer runner-minutes in the queue, counting the queue runs a failure threw away,
than it would on the pull request: per merged pull request, envoy-go 80 in the queue against 265,
envoy-go-race 82 against 119, dispatch-browser 101 against 567. A pull-request run that ran one
of envoy's five unit suites reached its ci-ok in 33 minutes at the median (54 at the 90th
percentile), a run of the fast jobs alone in 11 (22), and envoy-go's paths select 86% of
pull-request runs. On a model of the queue's slot-hours, moving those five suites out of it would
have raised its ceiling by about 4% once their flaky tests are fixed (17 of the 27 queue failures
they caused in those two days were of a pull request that later merged with no new commit), at
that cost in runner-minutes and verdict time, and without the queue's run of them on the combined
tree.

## How a slow suite is held back on a pull request

A slow suite (.github/ci-notes/ci.md#which-lane-a-job-runs-in-the-pull-request-or-the-merge-queue)
is held back through its job's `changes` output. The merge queue runs it when the queue's own
generator, against the queue's base, selects it, and that is where its result normally comes from; a pull request runs
it only when it carries its `lane:<output>`
label (.github/ci-notes/ci.md#a-lane-label-turns-on-one-slow-suite-on-a-pull-request). Each such output is false on a pull-request run without the label, so
the skip is one `changes` chose: ci-ok reads it as it reads any other output, and no job's `if:`
knows about the label. The run says so where a reader looks: the changes job's log names each
suite it held back and why
(.github/ci-notes/ci.md#the-changes-job-says-what-decided-each-slow-suite), and ci-ok's notice on
the pull request's checks names them again
(.github/ci-notes/ci.md#the-paths-filters-own-verdict-for-every-filter-before-the-label-term). The label is read
from the pull request the run's own event carries, so it takes effect at the next push,
reopen or ready-for-review, not when it is added: this workflow takes no `labeled`
trigger, which would start a run that joins this workflow's concurrency group and cancels the
pull request's run in progress. Take the label off once the run it was added for passes,
since every later push would run the slow suites again, unless a `ci_check` of the issue
names one of them: then that job's own `lane:<output>` stays on, since without
it that job's own check run (`test`) concludes `skipped`, no job of the file it calls starts, and
the run the check names (`test / test`) is absent.

## The changes job's timeout

The changes job's `timeout-minutes` of 40 is above the sum of its steps' own timeouts, 39
minutes: the filter generation's 9 (ci-filters-generate.sh stops this tree's run at 300 s and
kills it 15 s later, and bounds the base's fetch at 65 s and its install at 125 s, so it ends
within 505 s), 3 each for the two cache restores, the checkout, the Go install, Bun's setup and
install, the merge base, the upload and the paths filter, and 1 each for the ref, the scope and
the statement of what decided each slow suite.

## The changes job says what decided each slow suite

dorny/paths-filter's own log prints `Filter <name> = true` for each filter whose paths matched,
and for a slow suite on a pull request without its label that line says the opposite of what the
run does: the suite's output is false and the suite does not run on this head. The step "Say what
decided each slow suite on this run" (`.github/scripts/lane-verdicts.py`) prints, for each output
`.github/scripts/ci_router_outputs.py#held_back` lists, what decided it: whether its paths matched, the label the
pull request carries, whether the suite runs on this run, and, for one held back, that the merge
queue runs the suites its own generator selects against its own base, which may be fewer than
this head's selection. Whether a line says its suite runs is the output's own expression,
evaluated by ci_router_outputs.py's evaluator over what the step is handed, and the reason beside
it is a fact the step is handed too: that the run selects every job, that the filters file dorny
read was widened to every path, that the paths matched, or the label carried. Whether a filter was
widened is read from that file's first line, which must be, as a whole line, one of the four
ci-filters-generate.sh writes: the fail-open line, the every-filter FORCED line, the FORCED line
naming the filters that differ from the base tree's, or the computed filters' own header (the
first line of ci_filter_coverage's GENERATED_HEAD, nothing widened). The script imports that
header only when the first line is none of the other three, since the fail-open file is what the
generator writes when the engine fails, and on that run the engine may not import. A file that
cannot be read, a first line in no such form, or a computed header that cannot be checked
because ci_filter_coverage does not import, is an `::error::`, and each line that would say its
paths matched says instead that whether its filter was widened is UNKNOWN.
ci-router-outputs.test.sh hands the script the env ci.yaml's step evaluates to on pull requests
with and without a label, a merge group, and dispatches of main and of a branch. It checks that
the step's FILTERS_FILE is the file the paths-filter step reads, feeds the script files the real
ci-filters-generate.sh wrote (this run's computed filters, its fail-open file, and what it writes
for a base it cannot read and for a base whose filters differ), and holds each suite's line to
its output. The step writes no notice, since ci-ok's notice names the suites a run held back; it
writes one `::error::` for an output it cannot evaluate, for a line that would contradict the
output, and for a filters file whose widening it cannot read. A failure of the step is its own red
mark and fails no job (`continue-on-error`): it only reads.

## A citation names a symbol, never a line

A line number names whatever line a later edit moves there, and nothing reads a citation of a
file the citing change does not touch, so a line-number citation in the CI's own files drifted
with the next merge that edited the cited file (dispatch://INFRA-4017), and so did the line
numbers that the //ci: lines of the test files under packages/ cited. A citation under .github,
or in a //ci: line outside it, is therefore one exact token on one line: a backtick, the path of
a tracked file from the repository root as git ls-files prints it, a hash, a name, a backtick, as
in `.github/workflows/ci.yaml#browser_image`. Several names are several tokens, each with its
path.

.github/scripts/ci_citations.py reads every tracked text file under .github, and each //ci: line
of every tracked text file outside it, as plain text, and claims this much and no more:
- a token whose path is no tracked file fails, and so does a token whose name its file's code
  does not hold. The code is the cited file as its language's own scanner reads it: Python's
  tokenize, the typescript package's parser for TypeScript and JavaScript (one bun run of
  .github/scripts/ci_citations_code.ts), go/scanner for Go (one go run of
  .github/scripts/ci_citations_code.go), and for shell, YAML and the other hash-comment kinds a
  pass that removes a hash comment outside quotes. So a rename fails the change that makes it
  even when a comment keeps the old name. In Python, TypeScript, JavaScript and Go an identifier
  must be one of the file's identifier tokens, so a string or a Python docstring that keeps the
  old name holds nothing either. Any other name, such as a quoted test title, must be text of
  the code whose ends run into no longer word: a letter, a digit, an underscore or a hyphen
  right beside an end that is one of those means a longer word, so setup-go is held by neither
  setup-golang nor setup-go-x;
- a code span that starts with a path word and goes on with a hash, a colon or two colons and a
  name, and is no token, fails: a citation in that span is either a token, which is held, or
  refused, never skipped. A code span is read as CommonMark pairs one, from its backticks to the
  next run of as many, over every line of its paragraph, so a span over three lines is read as
  one over two is. A token wrapped onto another line is refused rather than joined, for a token
  is one line so that a search for it finds every citation of its name, and where a wrap fell,
  at a space or inside a word, and what comment marker it added, is a guess. In a span's line
  break a comment marker is one only where a space or the line's end follows it, so a token
  wrapped just before its hash is refused too. A path word followed by a space alone is a
  command, such as `.github/scripts/release-push.sh release`, and is read as prose;
- a path word followed right away by a hash and a name, outside a token, fails: a token with its
  backticks left off, or one inside a code span that other text starts. A Markdown file's path,
  a hash and a heading's anchor, as this note's links are written, is a link and passes. Inside
  a code span that the path does not start, a colon after it is a command's or an annotation's,
  such as ::error file=ci.yaml::x, and is read as prose, as a space before a hash is;
- a line number written beside a path word fails, in each spelling its docstring lists, a line
  that wraps between the path and the number included. A spelling it does not list passes: a
  colon and a space before the number, an @ before it, "ln" or "around line" are none of them.
  The rule is the listed spellings, not every way to write a line;
- a backticked text that is no token fails only where it stands beside a path word: right after
  it (after nothing, a possessive, a comma, a colon or an opening parenthesis, on the path's line
  or wrapped onto the next), or followed by in, of or from and the path word, because either is
  the shape of a name written beside its path, which no check could hold. A citation is
  rewritten as a token, and a text that is no citation is reworded so that it does not stand
  beside the path. Any other backticked text is read as prose and is not checked, so a citation
  written further from its path, as in "ci.yaml holds, among others, the `x` output", is
  neither held nor refused. That is the stated limit of this rule, and the test shows it.

A path word is the path of a tracked file, the end of one that holds a slash or a dot, or a
capitalised file name such as CODEOWNERS. A backticked text with a hash in it that is no citation
reads as a token whose path names no file, so it is written without the backticks or reworded.
A name is chosen so that the rename of what the citation means fails it, and so is text the
cited code holds once: a word every such file holds, such as a YAML key like if: or a shell
case's command word, is no such name, and nor is text that another part of the same file holds
too, which the rename of the part the citation means leaves standing. The release command of
release-push.sh is cited by its case arm, `.github/scripts/release-push.sh#release)`: that file
holds the arm's text once, so the rename of the arm alone fails the citation, which a citation
of its usage line would not.

Outside .github a //ci: line alone is read: a line whose text, after any whitespace, starts with
the five characters //ci:, the test that the parser of .github/scripts/ci_filter_sources.py puts
to each line of a Go file before it reads the rest as what a test reads
(`.github/scripts/ci_filter_sources.py#DIRECTIVE`). So every line that parser reads is read here,
and such a line in any other text file is read too, so that a guide's example is held as well.
Each such line is read alone, as that parser reads it: no rule reads across its end into the next
line, and a problem names the line it is on. Any other line outside .github, among them a //ci:
that does not start its line, as in a string or after code, is not read, held or refused. The
check runs in the lint job, which every pull request and merge group runs, since a rename can be
in any file of the repository, after the job's setup-go and its bun install, which its scanners
need, and its test, .github/scripts/ci-citations.test.sh, runs just before it. The TypeScript
scanner's bun run resolves typescript from this repository, where the scanner stands: in CI from
the node_modules that the lint job's bun install --frozen-lockfile fills from bun.lock. A local
run with no node_modules does not fail on that: Bun installs typescript itself into its own
cache, at the version the root package.json and bun.lock give.

## A lane label turns on one slow suite on a pull request

A pull request label `lane:<output>` turns on that one slow suite. `<output>` is one of the
sixteen outputs the lane terms gate. The label turns that
output on where its paths matched. The sixteen are `daemon_go_tests`, `dispatch_browser`,
`dispatch_memory`, `dispatch_multiprocess`, `dispatch_two_builds`, `envoy_go`,
`envoy_go_checks`, `envoy_go_claim_model`, `envoy_go_race`, `envoy_go_race_api`,
`envoy_go_race_docs`, `envoy_infra_go`, `envoy_smoke`, `pi_legion`, `step_models_chain` and
`test`. The label is for a pull request that needs one slow suite's result at its head, without
running the others. The result it needs is that of a test that only that suite runs, or of a
`ci_check` naming that job; the pull request's body names that need. Each term names its own
label, so the label that turns a job on is written beside it and nowhere else, and the paths term
stays: a lane label never runs a suite its filter did not select. Between 19:40 and 21:35Z on
2026-11-26 the slow suites took 13,072 of the 24,967 pull-request runner-minutes, and on Legion's
branches 819 of 9,384 went to a suite a `ci_check` of the issue named (dispatch://INFRA-3862).

No label runs every slow suite. No output carries a `full-ci` term any more, so that label turns
on nothing on a pull request, and the two needs it
was kept for are served otherwise. A change to the Dispatch store's migrations carries, before its
approval, the `lane:<output>` label of each suite the changes job's log says the run held back
(.github/ci-notes/ci.md#the-changes-job-says-what-decided-each-slow-suite). Whoever wants every
slow suite on a head dispatches the workflow by hand instead: `gh workflow run ci.yaml --ref
<branch>` selects by paths as a merge group does, and `-f every-job=true` runs every job
(.github/ci-notes/ci.md#what-a-dispatched-run-of-a-branch-selects-and-when-to-ask-for-every-job).
On 2026-11-30 the sixteen suites took 82,746 of the 172,422 pull-request runner-minutes, 31,803
of them under `full-ci` on heads a later push replaced, and 57 open pull requests carried the
label (dispatch://INFRA-6366).

A label that names no such output - a misspelling, a job id such as `lane:envoy-go` where the
output is `lane:envoy_go`, or an output that is not held back - turns on nothing and fails
nothing. The label decides only what runs, never the verdict, and ci-ok's report names each job
a pull request held back with the label that would run it, so a misspelt label shows as its
job not run. Failing the run on such a label would fail every check of it for a typo and need a
step of its own that reads the labels. GitHub compares the label without regard to case.

A lane label is read from the pull request the run's own event carries: it
takes effect at the next push, reopen or ready-for-review, not when it is added, since this
workflow takes no `labeled` trigger. On a head with no new commit to push, close the pull
request and reopen it. For when to remove the label, see
[How a slow suite is held back on a pull request](#how-a-slow-suite-is-held-back-on-a-pull-request).
.github/scripts/ci-router-outputs.test.sh evaluates ci.yaml's own outputs
(.github/scripts/ci_router_outputs.py) and holds them to what follows. Each lane label turns on
its own output, and every other output stays as an unlabelled pull request has it, but for
dispatch_browser_pr: `lane:dispatch_browser` turns it off when the full lane's
paths match, since the full lane covers that subset. The paths term still holds under a label. A
label naming no such output, `full-ci` among them, turns on nothing.

## A large pull request runs its slow suites once, at the approved head

A pull request of 100 changed files or more, or of 10,000 changed lines (additions and
deletions) or more, runs every slow suite its paths select once before it can enter the merge
queue: at the head a trusted reviewer approves. Its pushes run what every pull request's pushes
run, the fast lane and any lane label's suite. A push after an approval runs it again only once
the new head is approved. A smaller pull request is not changed, and its approval starts no job.

Why: a pull request's run holds the slow suites back for the queue
(.github/ci-notes/ci.md#which-lane-a-job-runs-in-the-pull-request-or-the-merge-queue), so a
defect only a slow suite finds fails first in the queue, which takes the entry out and rebuilds
every group behind it. Of the 23 queue removals in the first hours after that rule (2026-11-23
22:13Z to 2026-11-24 02:35Z), 3 were failed checks, and one of them failed in a job its pull
request's run had skipped: #3125, 769 files and 70,803 lines, in envoy-go-docs-finalizers, about
1,140 runner-minutes and 5 rebuilt groups. A large change is the likeliest to carry such a
defect and the costliest to rebuild behind. The two lines are from the 360 pull requests merged
from 2026-11-21: changed files p95 98 and p99 340, changed lines p95 8,702, so about 7 pull
requests a day cross one of them.

Two workflows make it:

- .github/workflows/large-pr-label.yaml runs `.github/scripts/large-pr-lanes.sh label` at every
  push of a pull request that may be large, and also when GitHub retargets one to another base
  (an `edited` event whose base changed), which can change its size with no push: its job's `if:`
  admits 100 changed files or more, 5,000 additions or 5,000 deletions or more (a sum of 10,000
  has one of the two at 5,000), or the label already on, and skips every other push before a
  runner starts. The job of any other edit (its title or body) skips too, and cancels nothing,
  since the concurrency group is on the job, not the run: a group on the run would let such an
  edit cancel a push's label run and then write no label. The job is named `label` only where
  its `if:` holds, so such an edit's skipped run posts its name expression's text, a check name
  other than `label`, and never replaces the push's `label`. The edit also starts a newer
  `pr-title` run in the same settlement of the head. The Legion daemon tells no role and wakes no
  pod of a settlement whose only change is skipped runs beside newer runs that stay success, so
  an edit whose `pr-title` run stays success is told nobody; a newer run of a check that failed
  or was cancelled is a change, whatever skipped runs stand beside it
  (`packages/daemon/internal/workflow/review.go#changesOnlySkippedRuns`, dispatch://INFRA-6293).
  The script reads the size from the
  event's payload and puts the label `large-pr` on a large pull request, or takes it off
  one that shrank. Its `GITHUB_TOKEN` holds `pull-requests: write`, which a pull request's labels
  need (`issues: write` alone is refused: HTTP 403 "Resource not accessible by integration" at
  every attempt, test pull request #5347's run 45353759536), in a job that checks out `.github`
  alone and runs this repository's own script, no dependency's code. An event that token makes
  starts no workflow run, and none is wanted: the label is read later, by the approval's run. A
  fork's pull request is passed over, since its token cannot write a label.
- .github/workflows/large-pr-lanes.yaml runs on every submitted review. The review is made with
  the reviewer's own token, an App's or a person's, so its event starts a run; nothing this
  mechanism writes has to start one. Its jobs run only on an approval of a pull request that is
  not a draft and carries `large-pr`, by a reviewer this repository trusts: author_association
  OWNER, MEMBER or COLLABORATOR, which is the repository's owner, an organization member or an
  invited collaborator (a member's role on this repository, and a collaborator's, may be Read or
  Triage: such an account spends runner time here, and reaches no secret with code of its own,
  since a branch of this repository needs write access), or a GitHub App
  (`github.event.review.user.type == 'Bot'`), which can review here only where it is installed on
  this repository. The repository is public, and any signed-in account may approve one of its
  pull requests, so without that term any account could start these runs, a three-hour hold and
  every slow suite with this repository's secrets, as often as it liked. An App's approvals carry
  author_association CONTRIBUTOR, as does any account with one merged commit, so the association
  alone cannot admit the reviewer Legion uses (167 approvals by legion-reviewer[bot] on pull
  requests merged from 2026-11-23 read CONTRIBUTOR, the 2 by a person MEMBER, and review
  6042186091 on #5346 reads CONTRIBUTOR too; the hold step prints the type and association of the
  approval it runs for).
  Every other review's run is decided by the `if:`s, from the event alone, before any runner
  starts, and leaves three skipped check runs: `approval`, and `lead` and the hold, both posted
  under their name expressions' text, so none named `lead` or ci-ok. They are names new to the
  head at its first review, and newer runs of the same names at each later review and each reply
  to a review thread, so the head settles again each time. The Legion daemon tells no role and
  wakes no pod of a settlement whose only change is such skipped runs
  (`packages/daemon/internal/workflow/review.go#tellChecks`,
  `packages/daemon/internal/workflow/wake.go#wakeOnSettlement`, dispatch://INFRA-6293). Since
  `lead` and the hold post under those texts, a later review never leaves a skipped `lead` or
  `ci-ok` over an approval-time run's at the same head: a skipped run replacing a run of another
  word, which the daemon tells its roles of and wakes a pod for.
  - `lead` decides whether this approval runs the suites or follows the approval-time run
    already at this head: the earliest older run of this workflow at the same head whose ci-ok is
    still open or passed (`.github/scripts/large-pr-lanes.sh lead`). So one approval-time run at
    a time tests a head, unless GitHub refuses `lead`'s read, and later approvals of it, a third
    as much as a second, conclude as that run does. Two runs at once would meet in ci.yaml's
    concurrency group, which on this event is the merge commit (`ci-<sha>`), and in
    ci-image-build.yaml's workflow-level group for each image, keyed the same way: GitHub keeps one running
    and one pending run per group, and a third arrival cancels the pending one, whatever
    cancel-in-progress says, which would leave a failed ci-ok with nothing failed. A second call
    that does start, after a refused read, lists no job while it waits in that group, so its own
    ci-ok fails 300 s after its `lead` ended. The group keeps that call waiting rather than
    cancelling it (`cancel-in-progress` is false; only a third call would cancel it), so it starts
    once the first run ends and runs every suite again (#5347's run 45411425611: its `approval / changes` started 5 s after the
    first run's `approval / ci-ok` ended). Its failed ci-ok stays until that run has ended and its
    failed jobs are re-run (`gh run rerun <run> --failed`, which GitHub refuses with HTTP 403 while
    the run is still running); the new attempt concludes as the suites that ran did. Its `lead`'s
    warning and its hold's error say so. Keying those two groups per run on this event instead was
    weighed and not taken: ci-image-build.yaml is part of every built image's build recipe
    (ci_images.py's recipe_sha256), so any edit of it rebuilds those images and moves their rows, and
    following does the same work with no second run of the suites at all.
  - `approval` calls this file, through its `workflow_call` trigger, when `lead` says to run. A
    called workflow runs under its caller's event, and on pull_request_review the lane term
    of every held-back output (`github.event_name != 'pull_request' || …`) is true, so each takes its
    paths filter's verdict, as on a merge group. ci-router-outputs.test.sh holds a review run's
    outputs equal to a merge group's for the same paths verdicts. This file's own ci-ok judges
    that run as `approval / ci-ok`, a name no ruleset reads.
  - `ci-ok` is the check main's ruleset reads. GitHub creates the check run of a job with no
    needs when it creates the run, and that of a job with needs only once they have ended: on
    run 45314504563, read at 2026-11-24T02:45:31Z, the `changes` and `pr-title` check runs were
    there from 02:43:54Z while 23 jobs ran, and no ci-ok check run was. So `approval / ci-ok`
    appears only at the run's end, and this job, which needs nothing, holds a pending ci-ok on
    the head from the run's first seconds, then concludes as `approval / ci-ok` concluded, or as
    the ci-ok of the run it follows (`.github/scripts/large-pr-lanes.sh hold`). A run that ends
    with no verdict fails it, and so does a caller that never starts, five minutes after `lead`
    ended, so a broken or cancelled run never holds the head pending until the job's timeout.

What an approval's run runs beside a merge group's. The jobs and steps of ci.yaml's tree that
test the event, read at this head: dispatch-two-builds-same runs on both
(ci-job-dispatch-two-builds.yaml); `pr-title` runs on an approval's run too, since #5231 left
its `if:` the draft term alone, and it gates nothing (CI_OK_EXEMPT); the daemon API contract
step of lint runs on a pull request and on a merge group (ci-job-lint.yaml), and
dispatch-browser-pr and the dispatch-references preview on a pull request, so an approval's run
skips all three, and each ran at the same head on that head's push run; worker-image runs on a
merge group alone, so an approval's run skips it where a merge group runs it
(.github/ci-notes/ci-job-worker-image.md#why-the-job-runs-on-merge-groups-only); ci-ok's step "Refuse a
draft pull request" runs on a draft's run alone, and an approval's run is of a pull request that
is no draft, so it skips that step as a merge group does; cancel-started, ci-ok's steps "Refuse a
re-run attempt of a merge-group run" and "Hold a failing verdict until this group is the front of
the queue", and every ci-ok-report post are merge-group mechanics; ci-ok's step "Set every other
ci-ok on this head to this job's conclusion" runs on an approval's run, as on a pull request's;
and two payload reads take the pull request's values on an approval's run, where a merge group's
take the group's: ci-image-build.yaml's BUILT_SHA
(`github.event.pull_request.head.sha || github.sha`) builds the pull request's head, and
ci-job-tool-fallback.yaml's checkout of the base checks out the pull request's `base.sha`. The
tree an approval's run tests is the head merged with its base as GitHub last merged it, not with
the entries ahead of it in the queue.

What keeps the pull request out of the queue while the run is going, and what is not known. A
required check of the pull request's own event that exists and is pending makes GitHub refuse
`enqueuePullRequest`: at 2026-11-24T16:11:03Z the coordinator tried it on #5380 (approved, base
main) while its required `pr-title` was queued after an edit, and GitHub answered
UNPROCESSABLE, "Pull request Required status check \"pr-title\" is queued." pr-title.yaml's
header records a review's run that waited for a runner holding the required pr-title pending
until the queue took the pull request (dispatch://INFRA-1825). This mechanism's case differs from
both: the head holds the push run's ci-ok, passed, under the `pull_request` event, beside this
workflow's ci-ok, pending, under `pull_request_review`. Whether GitHub refuses
`enqueuePullRequest` then is UNKNOWN: no large pull request has been approved on main with this
workflow there. The first such approval answers it, and until it does, whoever enqueues a pull
request labelled `large-pr` waits for its review-event ci-ok to conclude first, and enqueues
only on success. Legion's merger enqueues with `enqueuePullRequest` and waits for a required
check still running (packages/daemon/internal/prompts/roles/merger.md, steps 4 and 6), but
Legion's own readers do not read checks as GitHub does: cistore keeps one check run per name and
GitHubLink.tsx the newest per name, workflow and event, where GitHub's rollup reads every one of
them, so either can show a head green that GitHub holds (dispatch://INFRA-5728). The seconds
between the approval and GitHub creating the run, before the ci-ok check run exists, are open in
any case: on test pull request #5347 the ci-ok job was created 4 to 7 s after the review's
submission (reviews 6038732981, 6039778587, 6040743425 and 6040755108), and the rollup read
PENDING 9 s after it. Over the 384 queue entries of the 228 pull requests merged from 2026-11-23
to 2026-11-24 12:00Z, the shortest time from an approval to the next entry was 7 s, and 2 entries
came within 10 s of theirs, both enqueued by the coordinator.

Why a run that tests nothing leaves no passing ci-ok. A skipped job's check run is a passing
required check, so a skipped job named ci-ok on a head whose own ci-ok is red would read as
green to any reader that takes one check run per name. Both jobs here are skipped on every
review but a large pull request's approval, and GitHub evaluates a skipped job's name not at
all (.github/ci-notes/ci.md#why-a-dispatched-run-off-main-reports-under-names-of-its-own): the
check run carries the expression's text. The name repeats the job's whole condition besides, so
it reads `ci-ok` only where the job runs even if it were evaluated.

No approval-time run is cancelled: the workflow holds no concurrency group, on a job or on the
run. A ci-ok an older approval's run left at a head, cancelled or failed, stays beside the newer
run's, and GitHub's rollup reads FAILURE with both there. Test pull request #5347 showed it both
ways: at 3a30f85f12a a run-level group cancelled the older run (ci-ok check runs 138437935113
cancelled, 138438707923 success), and at 9749b52fcd2 a group on the `approval` job cancelled its
suites (138468630340 failure, 138469054547 success); both heads read FAILURE. A run-level group
also held the newer run with no job, so with no pending ci-ok, for 39 s while the older run
cancelled (run 45392143357, created 12:17:56Z, its ci-ok job 12:18:35Z). A later approval of a
head follows the run already testing it, as `lead` says above; an approval of a newer head leaves
the older head's run to finish. To run an approval-time run again after a failure that was not
the change's, re-run its failed jobs (`gh run rerun <run> --failed`): a later attempt of a job
replaces its own check run (the k28 probe of INFRA-1066, ci-ok-reconcile.sh's header). A run
that follows it does **not** take that new verdict: a follower concludes on the first poll that
sees the followed run's ci-ok completed, whatever its conclusion, and the polls are 60 s apart,
so by the time anyone re-runs the lead run its followers have already failed their own ci-ok,
and each failed ci-ok keeps the head red. Re-run the lead run's failed jobs first, then each
follower's: a follower's new attempt chooses a run to follow again and follows the lead run's
new attempt. Another approval would run the suites anew beside the failed verdict, which stays
on the head.

What it leaves as it was:

- Main's ruleset keeps an approval across a push (`dismiss_stale_reviews_on_push` is false), so a
  head pushed after the approval and not approved again reaches the queue with its fast lane
  alone, as before this rule. Approve each new head again: that approval runs the slow suites at
  the new head. Legion's review step does so, since it approves each head it reviews.
- An approval sent before the `Large PR label` run has put `large-pr` on a head that has just
  become large runs nothing, because the review's event carries no size, so its run reads no
  label (#5944: review 6095318330 at 03:02:51Z, Large PR lanes run 46100963090 skipped every
  job, and run 46100958913 put the label on at 03:05:48Z). That head reaches the queue with its
  fast lane alone, as before this rule, and the queue runs its slow suites. Approve a head that
  has just become large only after its `Large PR label` run has concluded, and where an
  approval came first, approve it again once the label is on.
- ci.yaml's ci-ok reads a runner shutdown off check runs named for its own jobs
  (.github/scripts/runner-shutdown.sh), and under this caller each is named `approval / <job>`,
  so a job the platform killed in an approval-time run reads as a failure, not as cancelled.
  Re-run that run's failed jobs, and then each run that followed it.
- The lane labels decide nothing here: the approval's run selects by paths alone,
  as the queue does.

## Why envoy-go's build and checks come back on every push

envoy-go's build and checks (envoy-go-build: the format and generated-code checks, the vets,
the migration check and the build and pack of the envoy commands), split out so they come back
on every push: no lane term, only the every-job one,
`steps.scope.outputs.every_job && 'true'`.
So a `ci_check` of the format, generated-code, OpenAPI, pmdoc or migration steps
names `envoy-go-build / envoy-go-build`, which runs without a lane label when its paths match,
rather than `envoy-go-checks`, the held-back suite that runs Envoy's script tests and none of those
steps.

## The two-build job builds the previous release and runs both halves against

The two-build job builds the previous release and runs both halves against it (the Go
suite and the cross-build browser spec), which is the longest run of them all, so it is
gated like the other slow suites.

## The two-build job's Go step alone, behind a gate of its own

The two-build job's Go step alone, behind a gate of its own (ci-job-dispatch-two-builds.yaml
says why). The dispatch_two_builds output decides whether the job runs at all, the lane term with
it, so this one carries only the every-job term.

## Why the tool fallback proof carries no label term

The second source of every tool install, proved by driving it: no label term, so the
proof comes back on every change that selects it. It selects the arm64 half of that
proof too, which drives the same action over the same manifest through the same helper
and so reads the same files.

## The paths filter's own verdict for every filter, before the label term

The paths filter's own verdict for every filter, before the label term (`(github.event_name != 'pull_request' || contains(github.event.pull_request.labels.*.name, 'lane:<output>'))`) rewrites
the outputs the slow suites run behind. On a pull request without that
label each of those is `false` whether its paths matched or not, so a reader of the
outputs alone cannot tell "the filter said no" from "the label is absent"; with this
beside them ci-ok's report tells the two apart and says which
(`.github/scripts/ci-ok.jq#selection`). It gates no job and needs no plumbing of its
own: `toJSON(needs.changes)` carries every output of this job, so the ci-ok job and
ci-ok-report.sh both already have it. It is the one filter step's outputs as one object.
On a run that selects every job, that step is skipped and this is `{}`, which is right - the label
holds nothing back there, and the changes job's other outputs are all 'true', but for the list of
matched filters, which is `all` there. On a dispatch of a branch the step runs and this is its
verdicts, which no label term rewrites.

A job a pull request held back did not run at this head, and ci-ok passes over its skip, so
ci-ok.sh names it once more after its verdict, pass or fail, on a line of its own:
`not run at this head: <job> (selected by paths, held back on a pull request; the merge queue runs the suites its own generator selects against its own base, which may be fewer than this head's selection, and lane:<output> runs it here only for a need the pull request names)`,
where `<output>` is the job's own `changes` output, so the line names the one label that runs it
on a pull request
(.github/ci-notes/ci.md#a-lane-label-turns-on-one-slow-suite-on-a-pull-request). The same lines
go to the ci-ok job's summary, apart from the jobs that ran and passed, and all of them to one
notice annotation, which GitHub shows on the pull request's checks beside ci-ok, so a green ci-ok
on a pull request without the label is not read as those jobs passing, whether its reader opens
the run or only the pull request. The notice is written inside the verdict step, so a run
cancelled before that step ends carries none, as it carries no verdict. No job runs in part, so a
job that ran and passed ran all its steps. A run that held nothing back writes no summary and no
notice.

## What the filter step diffs on a dispatched run

On a dispatched run of a branch the step gets `base: main` and `ref: <the run's commit>`, and
paths-filter diffs `main...<commit>`: it reads main as refs/remotes/origin/main, which the merge
base step fetched with enough of both histories for git to find their merge base, so it fetches
nothing more (with no merge base in reach it fetches main and the commit 100 commits deep and
deepens both until git finds one), and lists what the commit changed since it
(dorny/paths-filter v4.0.3, src/git.ts getLocalRef and getChangesSinceMergeBase). The filter step
and the filter generation thus measure the branch from one commit
(.github/ci-notes/ci.md#what-a-dispatched-run-of-a-branch-selects-and-when-to-ask-for-every-job).
The commit, not the branch name, so a push to the branch after the dispatch does not change what
this run selects. On a pull request both inputs are empty, which paths-filter reads as unset: a
pull request's files come from the API. On a merge group `base` is the base step's commit, main's
commit under the group, and `ref` is empty, which paths-filter reads as the event's head_sha, so it
diffs the two with git (src/main.ts getChangedFiles and getChangedFilesFromGit); an empty `base`
would read the event's base_sha, the head of the group ahead
(#the-commit-a-change-is-measured-against). On a run that selects every job the step is
skipped, since the outputs take 'true' without it, and a run of main has no merge base to diff
with but its own tip.

## Why the lint job holds each of its scopes

The ci-ok-report step is the whole of this job's GitHub writing but one: it posts a failing ci-ok
with `checks: write` and names the run's jobs in it with `actions: read`. The quality report is
the one: its post step uses `checks: write` for the `quality-report` check run, and its report
step reads this job's own record with `actions: read`, for the queue wait its busy limit tests
(.github/ci-notes/ci.md#the-quality-report-in-the-lint-job). `contents: read` is the checkout's.
The daemon API contract check reads no pull request: on a pull request the job's base-fetch step,
and on a merge group its step "Find main's commit under this merge group", fetch its base from
origin with git, as the check's lazy blob reads do, with no token. The pull request's text is the
`pr-title` job's, which declares the scopes its own routes read.

## The census of file classes and the ShellCheck error gate

The root .gitattributes gives every tracked path one value of the attribute `quality-class`: its
class. Git, not a program of this repository, decides a path's class: `git check-attr` and the
pathspec `:(attr:quality-class=NAME)` read the file, and the last line of it that matches a path
sets that path's value, so each path has exactly one. tools/quality/internal/census/classes.go
holds the table of classes: for each, the tools of the quality report that read its files, or the
reason no tool reads them.

Three fallback lines class a file by its directory: a file in a `bin/` directory or under
packages/daemon/docker/ is `shell`, and a file under packages/dispatch/e2e/ is `text`. Every line
of a file kind comes after them, so a file whose kind a line names takes that kind's class. A
file of a kind no line names, under one of those directories, keeps the fallback's class: under
packages/daemon/docker/ that is `shell`, which ShellCheck then reads. So a new kind of file there
needs its own line.

The lint job's step "Check every tracked path has a quality class" refuses a path with no class
value and names it: `git ls-files ':(attr:!quality-class)' ':(attr:-quality-class)'
':(attr:quality-class)'` lists each path whose attribute is unspecified, unset (a line
`x -quality-class`) or set with no value (a bare `quality-class`). The ShellCheck gate below reads
the `shell` class, and a shell file with no class is one it would never read. The step also
refuses a tracked .gitattributes outside the root: one could move files into or out of `shell`
where the gate's sweep trigger, which watches the root file alone, cannot see it. A value the
table does not hold passes that step, since the path has a value, and fails the quality report's
check instead (`tools/quality/internal/census/census.go#Check` counts it, `set` and `unset`
among them, as unknown). To add a class, add its line to .gitattributes and its row to
classes.go: the census package's tests TestRootGitattributesUsesOnlyKnownClassesAndEveryClass
and TestRootGitattributesSetsEveryClassByValue hold the two to each other.

The lint job's step "Check the daemon API contract: no numbered entry is added or renumbered, an
entry and its fixture stay, and no file commits a number; then every shell file the change adds or
edits with ShellCheck at error severity" runs the daemon API contract check when `JOB_STATUS` is
`success` and then runs ShellCheck 0.11.0, the one the actionlint image of .github/ci-images.yaml
carries, with `--norc --severity=error` over the `shell`-class files that a pull request or a
merge group adds or changes: `git diff --no-renames --diff-filter=d` from the base commit to the
checked-out commit, through the pathspec `:(attr:quality-class=shell)`. The ShellCheck half is
written inline, with Git and that image alone, so it adds no script, no harness and no gate file,
and it fetches nothing: on a pull request the synchronous base-fetch step before the pool has
already fetched `BASE` (together with the base commits the contract check and the quality report
read, in one depth-1 fetch), and on a merge group the job's step "Find main's commit under this
merge group" has found and fetched it, so no pooled command fetches with a depth. When the change
edits .gitattributes or .github/workflows/ci-job-lint.yaml, it reads every `shell`-class file
instead, because a reclassified file or a new ShellCheck then reaches files the diff does not list.
`--norc` and no `-x` make the result for each file depend on that file alone, so once main holds
no error, the changed files are the whole set that can hold a new one. On a pull request the base
is `pull_request.base.sha`, which can be older than the merge ref's first parent: that only adds
files to the set, never removes one. On a merge group it is main's commit under the group, which
that step found with edited-migrations-base.sh for the daemon API contract check too, so both
checks measure the group from one commit and the group checks the files of every entry ahead of it
(#the-commit-a-change-is-measured-against). That step runs under `!cancelled()`, as this one does,
so an earlier failure does not skip it; where it found no commit it failed, and ShellCheck refuses
rather than fetch. The census is a pooled command of its own and cannot stop ShellCheck;
ShellCheck runs after the contract check whatever its result; and `!cancelled()` lets the step
queue them after an earlier plain step failed (the bun.lock check, the base step or the base
fetch). The combined command exits 1 if either half failed. When the `shell` class lists no
tracked file, ShellCheck prints UNKNOWN and fails: an edit of .gitattributes that leaves the class
empty passes the census step, since every path still has a value, and would leave this check
nothing to read and a pass. A typo in one pattern that leaves the class non-empty is the quality
report's to show, as an unknown class value. A dispatched run of main skips this step, the base
step and the base-fetch step before it
(`.github/workflows/ci-job-lint.yaml#check-daemon-api-contract.sh`): the change has merged, and no
base is there to compare with.

Each container runs one ShellCheck process per file, with `--` before the file's name, and 1 CPU.
One ShellCheck process holds the memory of every file it read, so a process over many files grows
past what the runner holds and is killed with no finding printed. A process per file holds only
that file, but the largest shell files still need more than a share of the runner: each of the
two largest takes gigabytes alone, one of them more than 4 GiB. So a file of 400 KiB or more runs
alone, one after another, capped at the runner's available memory less 1 GiB (4 GiB at least),
and every other file runs 32 to a container, capped at 4 GiB with no swap, as many at once as the
available memory holds in 4 GiB parts, at least one and no more than the CPUs. The caps keep one
file that grows past them from taking the runner's memory: the kernel kills that file's
ShellCheck alone, and the loop prints an error naming the file and the status. A file with a
finding prints it in gcc form, and its status 1 needs no other line. A container that ends
non-zero makes xargs exit 123, as does a `docker run` that cannot start its container (status
125); xargs exits 125 when a run is killed and 127 when it cannot start docker at all; each fails
the step. With no changed `shell` file, xargs runs nothing and the step exits 0.

## The quality report in the lint job

The lint job also builds tools/quality/cmd/quality and runs `quality report`: for each
of eight standard linters (golangci-lint, tsc, dependency-cruiser, Knip, ShellCheck, sqruff, ryl
and markdownlint), the findings the change adds, removes and keeps, read on the merge commit's
first parent (the base) and on the merge commit (the head), with the head's tool versions and the
base's configuration files. A tool runs only when the change touches a file of a class it reads
(tools/quality/internal/census/classes.go), so with no such file the report installs nothing.
The job summary holds the table and the findings, the artifact `quality-report` holds
report.json for 30 days, and a step posts the check run `quality-report` on the pull request's
head.

The steps run in the lint job, which every pull-request run already starts, and not in a job of
their own: a job of its own would add one runner allocation and one queue wait to every non-draft
push, and the shared runner pool is full at its busiest hours; it would repeat the checkout and
setup this job has already done; and it would hold the daemon's read of the head's checks open
while it ran (`packages/daemon/internal/daemon/merge_state_query.go#headChecks` waits on every
running check run).

The build and report steps run on `pull_request` alone, never on a merge group or a dispatch, so
the merge queue runs none of it. The build step runs synchronously after the Go-using checks are
queued, while the job's pool works, and the report runs in a second harness pool of its own
(`$RUNNER_TEMP/harness-pool/quality`, bounded by `--minutes 15` beside the report's own deadline
of 14 minutes) with its own wait step after the job pool's wait; the build, worktree
(`quality-head`, .github/ci-notes/ci-job-lint.md#why-the-quality-report-reads-a-worktree-of-head),
queuing, quality-wait and cancelled-job steps each carry `continue-on-error`, so the report
overlaps the required checks while a finding, a tool that cannot read its input or a hang never
fails lint, and ci-ok never depends on the report. The deadline starts with the report, so it
covers the git reads, the base worktree's checkout (the base commit itself is already in the
checkout from the job's base-fetch step, and a partial clone fetches each base blob then) and the
queue read as well as the tools.
The report passes `--job-timeout` the job's own limit (`JOB_TIMEOUT_MINUTES`), and ends earlier
where that limit, counted from the job's start, leaves less than 3 minutes for the upload, the
check and the job's end; the summary names such a deadline, and with no time left each selected
tool's row is FAILED, naming the job's limit. The job's start is the `started_at` of the record
the queue read reads; when that read fails, the report looks for a Runner.Worker process among its
parents in /proc, as `.github/scripts/gh-read.sh#_gh_read_deadline` does
(`tools/quality/internal/busy/busy.go#WorkerStart`) — which finds none once the queuing step has
ended and the pooled process is no longer a child of that step's shell. With neither, nothing
keeps the report inside the job's limit, so it sheds the whole-tree tools, as the busy limit below
does, and says why. The token the step passes reaches the queue read alone: the report takes
`GH_TOKEN` out of its environment before it starts a tool, git or docker. On a runner
(`GITHUB_ACTIONS=true`) the report removes none of its worktrees or files, since GitHub throws the
runner away, so no cleanup runs between the summary and its 15-minute bound. The report's verdict
is the check run
`quality-report`, posted complete through .github/scripts/post-check-run.sh, which no ruleset
requires. It is failure when a tool could not read its input, ran past its deadline or was not at
its pin (a FAILED row), or when a path has no class or one the table does not hold. A failed
check is read by Legion's daemon, which wakes the pull request's roles on "`<head>` failed
quality-report", so a role sees a tool that could not read the change as it sees any failed
check. It is neutral when a row is PARTIAL and none is FAILED: the tool ran, and the change holds
files it did not read (a TypeScript or JavaScript file in no tsc program, a Go file that the
default build tags leave out); the row keeps the counts of what it read, and the summary names
each file it did not, so the row is neither clean nor failed. GitHub and the daemon count neutral
as passed. Otherwise it is success. A new finding never fails it. The report writes the
conclusion into `conclusion` beside summary.md, and the post step (after the quality pool's wait)
posts failure when the file is missing, as it is when the 15-minute bound ended the report. A
fork's read-only token cannot post a check run, so the post step skips a fork's pull request; its
job summary still holds the report.

The quality report reads the guide checker and its tests through
`scripts/tsconfig.guide-layout.json`.
The guide layout step in `tooling-checks` still runs the tests with Bun.

Rule 4 of .github/scripts/check-ci-filters.sh needs a Run of a gate on the lint job to claim the
build's go command, and no gate file is added for it, since no new Python file is: the Run is in
.github/ci-gates/lint.go_notices.py, one of the job's two gates. So a change to the quality
command's own closure also runs the notices step and the release-path check. The tools module's
unit tests run in the text-checks job and block like any test; the ones that need a real linter
skip there (no step sets QUALITY_REQUIRE_TOOLS), since the report's own run on every pull request
reads the real tools.

The report sheds the four tools that read a whole tree (golangci-lint, tsc, dependency-cruiser and
Knip) when the lint job waited more than 5 minutes for its runner, which it reads from its own
job's record, and says so in their rows. The repository variable `QUALITY_REPORT=off` (Settings,
Secrets and variables, Actions, Variables) turns the build and the report off at once, without a
commit; deleting the variable turns them on again.

## Dispatch reaches Envoy through public packages

The lint job's step "Dispatch reaches Envoy through public packages" runs from `packages/envoy` with the configuration `packages/envoy/.golangci-boundaries.yml`.
Its fixed `dispatch-reaches-envoy-through-public-packages` depguard rule refuses an import of a package under `packages/envoy/internal` in Dispatch's server (`internal/dispatch` and `cmd/dispatch`, not `cmd/dispatch-seed`) that is neither Dispatch's own nor on the file's allow list.
Its `forbidigo` rule refuses a use of the bus client's raw NATS handles there: the methods `JS` and `Connection` and the field `Conn` of `bus.Client`, which return the connection or the JetStream context, and its methods `AddReconnectHook` and `ConfirmMarkedBy`, which hand the connection to the callback they take.
Generated `dispatch-module-order-*` depguard rules refuse imports that violate the module order declared by the notes under `.dispatch/architecture/`.
The configuration checks generated Go files too (`linters.exclusions.generated: disable`), because modules hold generated files such as `dispatchwire/events`.
No rule reads a test file.
The step has no `continue-on-error`, so a new denied import or raw handle fails the lint job, and with it `ci-ok`, on the pull request and in the merge group.
For the fixed Envoy-boundary rules, a file that still has a denied import or handle is excluded by its path and by a `text:` that names only the packages it imports or the handles it uses, one rule per linter, with a comment naming the issue that removes them: a new denied import or a new raw handle in that file still fails the step, and the pull request that removes one takes it out of that text and deletes the exclusion with the last one.
For the module-order rules, exclusions are generated from `cmd/dispatch-modules/baseline.txt`.
The root `.golangci.yml` stays the quality report's, which blocks nothing (`.github/ci-notes/ci.md#the-quality-report-in-the-lint-job`), so the boundary step changes none of the report's counts.

Each rule names its own files in the configuration, not through the step's package patterns alone, so a rule keeps to its files whatever the step loads.
`dispatch-reaches-envoy-through-public-packages` has a `files` list: the files under `internal/dispatch` and `cmd/dispatch`, less `$test`.
Each generated module-order rule names its module's claimed paths, less any more specific claim of another module, and less `$test`.
`forbidigo` has no list of files, so two exclusion rules, each matching that rule's own message, set its files: one drops its findings outside `internal/dispatch/` and `cmd/dispatch/` (`path-except`), and the other drops those in a `_test.go` file (`path`).
Another `forbidigo` rule, with a message of its own, keeps its own files.
The configuration sets `run.tests` to false, which keeps the step from loading and type-checking the test files while no rule reads them; a rule set that reads test files turns it on, and these rules leave the test files out by their own file lists either way.
While `run.tests` is false, the `path` scope rule matches no finding (and `path-except` matches none where no package outside Dispatch's server uses a forbidden handle), so golangci-lint's warning that such a scope rule is unused names no stale exclusion.

The step reads golangci-lint's version from `tools/quality/internal/tools/golangci.go#GolangciVersion`, the pin the quality report installs, so the repository keeps one pin, and fails with an `::error` on that file when it finds no such line.
`go install` of a package at a version builds it with the Go `setup-go` installed, in module mode outside the workspace, so it reads no file of this repository.
It installs into `$RUNNER_TEMP/quality-cache/golangci-lint-<version>`, the directory the quality report later in the same job runs that version from, under its cache (`tools/quality/internal/run/env.go#DefaultCache`), and the report installs it only where no binary is there (`tools/quality/internal/tools/golangci.go#golangciInstall`), so a pull-request run builds golangci-lint once.

Next, the step runs `../../.github/scripts/dispatch-modules-mode.sh`, which prints the check it chooses and why, and then three commands from `packages/envoy`: `go run ./cmd/dispatch-modules check` or `check --exact`, `go run ./cmd/dispatch-modules prove --golangci-lint "$golangci"`, and the installed `golangci-lint` with `-c .golangci-boundaries.yml` over the patterns that `go run ./cmd/dispatch-modules patterns` prints.
It records each of those commands' statuses and fails at its end when any failed, so one run shows every failure; where `patterns` fails or prints nothing, the step prints an `::error` and does not run the lint.
A failure of the version read, the install or the mode script fails the step before those commands run.

Each Dispatch Go package belongs to one module note, `.dispatch/architecture/dispatch-<module>.md`: the most specific claim of the note's `paths`, or of a note under it, holds the package, and the note's `depends_on` names the modules that its packages may import, directly or through their own `depends_on`.
`go run ./cmd/dispatch-modules write` writes the module-order rules and an exclusion for each line of `cmd/dispatch-modules/baseline.txt` between the markers of `.golangci-boundaries.yml`, writes `internal/dispatch/tables/lint-packages.txt` whole, and rewrites the baseline with its lines sorted.
`check` writes nothing.
It fails on the notes' order problems, on a Go file that does not parse, on a Go file under `internal/dispatch`, a `cmd/dispatch*` or `dispatchwire` that no module holds, where the committed list and `write`'s cover different packages that the lint must load, where the committed sections decide a file otherwise than `write`'s rules and exclusions, and on a refused import that no line of the baseline holds.
It warns, and its status stays, on what a move leaves and the next `write` drops: a pattern of the list that covers no package that the lint must load, and a line of the baseline that no import needs.
`check --exact` also fails where a byte of a generated section, of the list or of the sorted baseline differs from `write`'s.
`prove` plants the proof's rows, each a fixture package of one import (an import for each ordered pair of modules, each nest of claims and each fixed rule among them), in two scratch trees copied from the notes and the tracked files of `packages/envoy`, makes each tree's rules with `write`'s code, checks with `go list` that each planted file loads, runs the given `golangci-lint` over the fixture packages, and fails where a reported refusal differs from the one its row expects.
It refuses a `golangci-lint` of another release than `GolangciVersion`, and takes both the stock version string and a custom-gcl build's, so the proof runs the linter that the lint runs.
The lint runs over the patterns of the list that cover a package: for a pattern whose directory a move left absent, `go list` gives an error package, which golangci-lint would report as a load error.

The mode script chooses the check by the event and by the diff from the first parent of the commit the run checked out, which on a pull request is GitHub's merge commit, whose first parent is the base:

| Event | The change | The check |
| --- | --- | --- |
| `pull_request` | a move: it adds a file `tools/moves/registry/<id>/manifest.json`, and the head holds `tools/moves/registry/registry_test.go` | `check` |
| `pull_request` | no move, and it changes `packages/envoy/.golangci-boundaries.yml` or `packages/envoy/internal/dispatch/tables/lint-packages.txt` | `check --exact` |
| `pull_request` | no move, and it changes neither | `check` |
| `merge_group` and every other event | any | `check` |

A move's map renames the generated entries and runs no `write`, so a move's head is held to the decisions, and a head that changes an output is held to the bytes.
A manifest's name alone makes no move: `tools/moves/registry/registry_test.go#TestRegistryMoves`, which the text-checks job runs, holds each registry directory that a head adds to its map applied to the merge base, and without that test an ordinary pull request could add a manifest to skip `check --exact`.
On a pull request the script fetches the first parent with `.github/scripts/fetch-depth-if-shallow.sh --depth=2`, as `.github/scripts/edited-migrations-base.sh` does, and fails with an `::error` when it cannot read that commit, rather than fall back to `check`.
`.github/scripts/dispatch-modules-mode.test.sh`, a harness of the test job, holds each row in fixture repositories cloned one commit deep, as `actions/checkout` leaves a run's tree.

To change a module note or the baseline, edit it, run `go run ./cmd/dispatch-modules write` from `packages/envoy`, and commit each file it changed, rather than edit the generated sections of `.golangci-boundaries.yml` or the list by hand.
A pull request that adds a Dispatch package or any `*test` package anywhere in `packages/envoy`, or renames one outside a move's map, runs `write` too, since `check` names the package, with `write` as the remedy, until it does: the test-support rule denies each package of test support in `packages/envoy`, whether a module holds it or not.
Where a change keeps an import that a rule refuses, it adds a line for the import to `cmd/dispatch-modules/baseline.txt` and runs `write`: the line is `<importing package> <imported package> <rule> <issue key>`, with the importing package as its path under `packages/envoy`, the imported package as its path under `packages/envoy` where it is a package of this Go module and as its import path where it is not (such as `github.com/jackc/pgx/v5`, which `lib`'s order rule refuses), and the key of the issue that removes the import.
The change that removes the import deletes its line and runs `write` again.

A move's pull request holds one move map and the tree that its carry makes from it (`tools/moves/README.md`), and runs no `write`.
A `file_rename` of a package's directory needs no preparation where its map lists the module notes and the three outputs in `non_go_targets` and the package's path under `packages/envoy` in `symbols` (`tools/moves/README.md`, "The map"): each entry of the outputs is one exact entry, which the rename substitutes with the package.
Where a claim of a directory above the package holds it and the destination is outside that directory, a preparation pull request, which is no move, first adds to the module's note a claim of the package's own path at the base and runs `write`, so the list holds the package's own pattern for the rename to substitute.
A `go_decl_extract` into a new package needs a preparation that makes the package, one file with its package clause under a path that its module claims, adds a baseline line for each import that the carry adds and a rule refuses, and runs `write`.
A move puts each package under a path that its own module claims, or that no module claims, and keeps the set of rules that apply to it; `check` names each rule that differs.
The one exception is a rename inside the claim of another module that already held the package's directory at the base, which carries the package's own claim.
Where a map left bytes other than `write`'s, the next pull request that changes an output runs `write` and commits each file it changed, the baseline among them, and a pull request that changes neither output runs `check` and passes.

It is a step of the lint job, not a job of its own.
A lint check runs on every pull request and in every merge group whatever its job's time (`.github/ci-notes/ci.md#which-lane-a-job-runs-in-the-pull-request-or-the-merge-queue`), and the lint job already runs on both with Go set up, so the step adds no job, no runner allocation and no queue wait, and repeats no checkout or setup.
It runs under the notices step's condition: when the `go_notices` filter matched, or when `changes` did not succeed.
It runs after the go-notices restore, since its go commands write the module cache that restore names (`.github/ci-notes/ci.md#a-cache-restore-comes-before-every-step-that-can-write-a-path-it-names`), and so reads the modules that entry holds, those the release builds of this same module use among them, rather than downloading them.
The entry holds no golangci-lint: `ci-caches.yaml`'s notices job, which fills it, neither installs nor runs golangci-lint, so each run builds it.

Rule 4 of `.github/scripts/check-ci-filters.sh` needs a Run of a gate on the job to claim each go command a step starts.
The version read, the install and the run are outside the simple form, so `.github/ci-gates/lint.go_notices.py#GATE` pins the step whole to `.github/scripts/ci_job_reads.py#BOUNDARY_SCRIPT`, with one Run for `go run ./cmd/dispatch-modules` and one for what `golangci-lint` loads, the packages of `internal/dispatch/tables/lint-packages.txt` without their tests (mode `build`).
The gate reads each input of the step's commands that can change a refusal: the module notes, the lint file, the list, `cmd/dispatch-modules` with its baseline, the `GolangciVersion` pin, the mode script, `fetch-depth-if-shallow.sh` and every non-test Go file.
The Run of `go run ./cmd/dispatch-modules` reads the files beside the source of each package it builds, so it reads `internal/dispatch/tables`, the module reader that `check` and `prove` use.
So a head that the gate does not select changes no input of those commands, and each command's result there is its base's; `.github/scripts/check-ci-filters.test.sh` holds the gate to each input.
The gate reads no move map: a map changes no refusal, the mode script reads it only to choose `check` over `check --exact` for a change to an output, which the gate reads, and a move's Go files are reads of the gate.
A test file is no input of those commands, so the gate need not read one: the Go test jobs, whose filters read test files, check that a package with a changed test file still loads.
The cost of the shared filter: it also selects every file that sits beside the Go files of the packages the step builds from and every file they embed (`cmd/dispatch/README.md` among them), so a change to one of those, or to a module note or the configuration, also runs the notices step and the release-path check.

## Why every Biome step prints every warning and error

Every step that runs Biome over a tree links here, and each but lint's whole-tree check carries
`--diagnostic-level=warn --max-diagnostics=none`. Biome prints 20 diagnostics by default, and
infos count among the 20, so the error that fails a step can be one it does not print. #5195's
lint run
(https://github.com/cybermonklabs/legion/actions/runs/45179104499/job/137708378563) printed 20
infos, then `Diagnostics not shown: 17.` and `Found 1 error.`: the error, a formatting error in
packages/envoy/internal/dispatch/api/testdata/visual-shot-reads.json, was among the 17, and the
log did not name it.

`--max-diagnostics=none` removes the limit. `--diagnostic-level=warn` leaves out the infos, and
an info fails no step: of Biome's flags, only `--error-on-warnings` makes a diagnostic below an
error fail, and it makes warnings fail, not infos. The level must not go above `warn`. Biome
counts only the diagnostics the level keeps, so with `--diagnostic-level=error
--error-on-warnings` a tree whose one fault is a warning exits 0, where the step without the
level exits 1.

Lint's whole-tree check runs .github/scripts/check-biome-tree.sh, which passes
`--max-diagnostics=none` and no `--error-on-warnings`. Biome does not read a file of its
`files.maxSize` or more and says so in one diagnostic, a warning from Biome 2.4.12 (an info
before), while it exits 0; the script fails naming each such file from that diagnostic, whatever
its severity mark. `--files-max-size` would not stand in for it: it does not change the limit of a
nested biome.json that sets none (packages/claude-envoy's), which stays at Biome's default of
1 MiB. With the mark read as one exact letter, the pinned Biome's `!` made the script blind to
every skipped file: .github/scripts/check-biome-tree.test.sh's size cases are what failed.

## Why Biome is pinned

Every package.json that names `@biomejs/biome` names it as `2.5.15` exactly, so bun.lock holds one
Biome and no install moves it. These facts set the pin, and a move of it reads each again.

- 2.4.x has a race in the workspace's file sources (biomejs/biome#10268, fixed by #10774 in
  2.5.2). `insert_source` takes a file source's index from `boxcar::Vec::iter().position()`, which
  skips slots other threads are still writing and so counts a wrong index; the lookup that follows
  finds nothing. A scan that indexes the three biome.json files at once then fails with "The file
  …/biome.json does not exist in the workspace" and "the configuration resulted in errors": 1 of
  3,841 Biome steps in 1,000 CI runs (tooling-checks, run 45831764910), and 33 of 1,339,721 runs of
  that step's command on a tree of only the configs at 2.4.11, against 0 of 1,339,711 at 2.5.15.
  The same miss on any other file the scanner indexes is a warning the scanner drops unless
  `--verbose`, so that file leaves the module graph for the run, and `noImportCycles` and
  `noFloatingPromises` read less than the tree: two tsconfig.json files did so in one of 336,000
  runs with `--verbose`.
- 2.5.2 to 2.5.4 can deadlock when a type-aware rule is on (#10931, fixed in 2.5.5), and
  `noFloatingPromises` is one.
- From 2.5.14 Biome stops type inference at 200,000 types and says so in an internal warning.
  packages/contracts/src/dispatch-api.generated.ts, which `bun install`'s postinstall writes, is
  past it. The file is in .gitignore, but Biome still reads it as a module the checked files
  import, so biome.json leaves it out with `!!`; the whole tree's diagnostics are the same with
  and without it, less that warning.
- 2.5.15 panics ("path is expected to be under the root") on a file symlink that points outside
  the project while `vcs.useIgnoreFile` is on (biomejs/biome#12984, fixed in 2.6.9). No tracked
  file is such a link, so the panic is loud where it can happen: a change that adds one fails
  every Biome step until it goes or the pin moves to 2.6.9. For this reason
  .github/scripts/check-biome-tree.test.sh copies the script into its fixtures rather than linking
  it. 2.6.9 is not the pin yet: on this tree it checks 6,740 files in place of 3,155 and reports
  2,787 errors.
- 2.5.15's launcher, the `bin/biome` script that `bunx biome` runs and that starts the native
  binary, exits 0 when a signal kills that binary: it takes its exit code from the child's exit
  status, which is null then, so a crash reads as a pass (biomejs/biome#12233, fixed by #12251 in
  2.6.0, though Biome's changelog lists it under 2.6.2). The repository patches the launcher with
  that fix (`patches/@biomejs%2Fbiome@2.5.15.patch`) until the pin moves; a move to 2.6.0 or later
  deletes the patch.
- From 2.4.12 the diagnostic for a file over `files.maxSize` is a warning (`!`), not an info
  (`i`) (biomejs/biome#9980), which .github/scripts/check-biome-tree.sh reads
  (.github/ci-notes/ci.md#why-every-biome-step-prints-every-warning-and-error).

A change of the pin runs `biome migrate --write` and `biome format --write .` over the tree, and
names the open pull requests whose own lines the new formatter rewrites.

## What the ci-images job copies, and why the order is the point

Copies every row .github/ci-images.yaml names into ghcr.io/cybermonklabs/legion/ci, then reads the
package to check that it holds every row. The order is the point: the read fails a row the
package does not hold, so the copy for this change runs first. The ci_images filter selects
this job, and names the files that decide what its steps do: the rows, the scripts, the
module every reader of an image row goes through, the actions and this file. The gate's
other half reads the whole tree, and is a step of lint, which runs on every change: a file
that names a third-party registry again can be any file, and this filter names few of them.
This job is the one copy path: it runs on a pull request and on a merge group, which is every
event that can bring a new row in, and a failed copy is re-run with `gh run rerun`.
The copy of every tool asset is filled here too, in the step after the image half
(.github/scripts/mirror-ci-tools.sh): it is the same package, under the same login, and the
tool-fallback and tool-fallback-arm jobs read what this step filled, so that copy must
land before them.

## Why the ci-images job holds packages write

packages: write is the ghcr.io push, which is `crane copy` for an image row and the
registry API call .github/scripts/mirror-ci-tools.sh makes for a tool row; actions: read
and checks: write are the ci-ok-report step's.

## The tool fallback proof: what it drives, what it only reasons about, and how to read it when it is red

The live proof of the second source every tool install of this repository now has: it faults
the host the first source is on, installs all ten tools through the source
.github/ci-tools.yaml names for each, and then serves twenty corrupted payloads and reads
the refusal of every one of them.
It is permanent rather than a scaffold. A second source nothing exercises rots — a copy
nothing fills, a seam a refactor dropped, a digest nobody reads — and the hour of 504s this
work answers is the hour nobody wants to learn that in (dispatch://INFRA-1873). This
repository's own principle is that testing means booting and running it, so what says the
fallback works on the day the assets are down is a job that takes them down and installs
anyway.

Once the fault is up, no step of this job needs a GitHub release host to answer.
Every install that must succeed reads a source the fault does not hold — the ghcr copy, npm,
PyPI or get.pulumi.com — or, for the Pulumi CLI, whose primary is get.pulumi.com and whose
second source is the release asset, the origin serving that release's own staged bytes; the
bytes the corrupted cases serve were staged before the fault; and the one case about a
binary a third party installed seeds mise's install directory from that staged payload
rather than downloading one inside the fault.
That is what keeps ci-ok green during the very outage this job proves survivable: this job
is in ci-ok's `needs:`, and its filter selects ci.yaml, .bun-version, the worker image's
Dockerfile, the manifest and the helper beside it, and the ten actions, so
a step of it that waited on a release host would turn every pull request touching one of
those files red on exactly the day the fallback is doing its work.
.github/scripts/ci-tools-proof.sh is the rig, which this job and tool-fallback-arm drive;
the test job runs its ladder-report verb as well, over logs of its own.
It needs ci-images for order, since that job fills the copy this proof reads, and carries
`!cancelled()` so a run that selected this job and not that one still runs: the ci_images
filter names what the ci-images job reads and nothing more, so it is no superset of this
job's, and a skipped need would otherwise skip a job ci-ok has as selected. The file that
can bring a new row in, .github/ci-tools.yaml, is in both filters, so the fill runs before
this proof on every change that adds one.

WHAT THIS JOB DRIVES, AND WHAT IT ONLY REASONS ABOUT.
Everything a case is read on is driven here: the fault, the origin that stands in for all
four sources, the corrupted payloads, and the removals each case makes before it.
One thing is not. oven-sh/setup-bun, which .github/actions/setup-bun's second step pins,
restores a cached Bun into ~/.bun/bin/bun inside a step of its own, and the Actions cache it
restores from is on hosts this job's fault does not hold.
.bun-version holds an exact version, so that action builds its key and its URL without
asking any host which version to take, and nothing the fault refuses stands in its way.
Taking a bun away before that step is therefore no answer to the cache, since the step would
put a restored one back.
What keeps every case here a reading of an install is the wrapper's own `no-cache`, true for
every job whose id starts with `tool-fallback` — `github.job` in a composite action is the
id of the job that called it — so no call of that action in this job can be served by the
Actions cache, on any event and any ref.
That is read from the wrapper's expression rather than from a run of this job: a run that
told the action not to read the cache cannot measure what the cache would have served.
The removals the cases do make are about this job's own state: a case that must read the
second source takes ~/.bun/bin/bun and the bunx beside it away before its install, so what
it reads is not the bun an earlier case left.

READING THIS JOB WHEN IT IS RED AND HAS NO LOG AT ALL.
A job whose log GitHub answers `HTTP 404` with `<Code>BlobNotFound</Code>` for did not hang
and was not cancelled: it lost its runner. The log is written when the runner finalises it,
and a runner the service stops hearing from never finalises, while a job that was cancelled
keeps its log. What outlives the log is the check run's annotation, which the service
writes:
  gh api `repos/<owner>/<repo>/check-runs/<job id>/annotations`
On 2026-11-10 that answered, for this job: "The hosted runner lost communication with the
server. Anything in your workflow that terminates the runner process, starves it for
CPU/Memory, or blocks its network access can cause this error."
Read the job record beside it: a lost runner leaves one step `in_progress` and every step
after it `pending`, and the job ends before its own `timeout-minutes` would have fired.
Three wrong causes were offered for that one job before anyone ran that command
(dispatch://INFRA-2605). `docs/testing.md` says the same for any job of this repository.

BEFORE YOU PUT A BOUND ON A STEP OF THIS JOB: A BOUND BELONGS ONLY WHERE FIRING IT IS LOUD.
A step the runner ends at its `timeout-minutes` leaves the same `outcome` behind it as a
step that failed on its own, and GitHub gives a later step nothing that tells the two apart.
That is measured and not assumed: on this change's own run a step with `continue-on-error`
and `timeout-minutes: 1` whose action slept 180 s was ended after 72 s, and the step after
it read it as `outcome='failure' conclusion='success'`, so the failure is in the value an
assertion reads while the job's own result says nothing happened.
So on a step with no `continue-on-error` a bound is loud: it fails the job. This job's steps
are in .github/workflows/ci-job-tool-fallback.yaml, and on one of the twenty-nine installs
there whose control passes a step whose `outcome` is `failure`, a bound is silent: a hang
would satisfy that control and leave the job green, where the job's own ceiling would have
cancelled it and failed ci-ok. That is why each of those installs is timed as well as read -
the nine with nowhere to go by the control step "Check all nine installs with nowhere to go failed, and failed in their own time", the twenty corrupted cases by
`report` itself - and why a new bound on a step some later assertion accepts the failure of
needs the same treatment or none at all (dispatch://INFRA-2605).

## Why the tool-fallback job needs no packages scope

contents: read is the two checkouts'; actions: read and checks: write are the
ci-ok-report step's. Every read of the package here is the anonymous one an install makes,
so this job needs no packages scope at all.

## The arm64 half of the tool fallback proof

The same two halves of the Bun install, proved again on an arm64 runner.
.github/actions/setup-bun's third step selects a row from `uname -m` — `bun-linux-aarch64`
here — and reads .github/ci-tools.yaml through .github/scripts/ci-tools.sh, which needs
python3 with PyYAML. Every job of this file that runs on ubuntu-24.04-arm and installs Bun
makes that same read, so a runner image without PyYAML fails all of them; what this job adds is
the second half, the install from npm when the release asset serves nothing, which no other
arm64 job drives and which the arm64 leg of .github/workflows/release-envoy-listener.yaml would
otherwise meet first, on a push to main and so only after a merge.
It proves both halves: the healthy path, where the release asset serves Bun and the action's
fourth step holds it to the aarch64 row, and the npm path, under the fault the tool-fallback
job uses, where the release hosts answer nothing and the second source serves the same
binary. Each half ends in a reading of what this runner holds, printed for a person reading
the run: the machine, the version, the path, the row's own pins, and what ci_tools_verify
reads that binary as against the row.
The npm half says which source served it as well, because neither the version nor the
digest can: the release asset and the npm package are one binary by design, so a run where
the release host answered after all would read exactly as a run where npm served. What says
it is the fault proxy's own 504 for github.com after the probe, the refusal that sent the
install to its second source. The `ci-tools:` line the install wrote would say it too, and
no step can read it: a composite action writes that line to the job's log, which no later
step reads.
What .github/ci-notes/ci-job-tool-fallback.md#the-steps-of-ciyamls-tool-fallback-job-in-a-file-of-their-own
says of the Actions cache holds here too: the wrapper passes
no-cache for every job whose id starts with `tool-fallback`, so no call of it in this job
can be served by the cache either, on any event and any ref.
The npm half takes ~/.bun/bin away before its install all the same, so no Bun the healthy
half left behind satisfies it.
The `tool_fallback` filter selects this job, as it selects that one: both drive the same
action over the same manifest through the same helper, so one filter decides both and
neither can drift from the other. ci-ok reads this job as selected by that filter, and
.github/scripts/ci_job_reads.py holds a gate of its own on it for what this job reads.
After the Bun halves it proves the other arm64 rows the same way: crane-aarch64,
changie-aarch64, gotestsum-aarch64, mise-aarch64, jj-aarch64 and elan-aarch64, each installed once from its
release asset and once under the fault, where each must read its ghcr copy and each install's
own 504 is read after a probe of its own (the called file's comments say how). Those faulted
installs read the copies the ci-images job fills, so this job needs that job for order and
carries `!cancelled()`, as tool-fallback does and for the reason #the-tool-fallback-proof-what-it-drives-what-it-only-reasons-about-and-how-to-read-it-when-it-is-red gives.

## Why the tool-fallback-arm job needs no other scope

contents: read is the checkout's; actions: read and checks: write are the ci-ok-report
step's. Both sources serve this job's bytes without a credential, so it needs no other
scope.

## The fail-open jobs, and what they buy while changes is broken

`ci-ok` condenses the results of `lint`, `typecheck`, `test`, `tooling-checks`, `daemon-go`, `plugin-pack`, `step-models-chain`, `private-names-port`, `sessions-script` and `text-checks`; main's ruleset requires none of their names.
When `changes` fails, those jobs still run; `lint` runs on every change anyway.
`ci-ok` still fails, so the extra runs tell us whether anything else is broken.
`typecheck` and `test` have always run when `changes` fails, and jobs that took work from `test` kept that behavior.
`step-models-chain` took no suite from `test`, but uses the same condition as `plugin-pack` with its own output; both jobs call the same workflow (#two-jobs-that-call-one-file).
If a re-run of only failed jobs leaves a newly selected job skipped, `ci-ok` fails rather than passing without testing it.
Re-run every job in that case.

## What the test job runs, and how each harness step is gated

The script harnesses and the Bun suites of scripts/, a slow suite the merge queue runs
(.github/ci-notes/ci.md#which-lane-a-job-runs-in-the-pull-request-or-the-merge-queue). Each
`*.test.sh` step runs behind a filter of its own naming that harness and the script it tests,
which the step reads out of the changes job's one list of the filters that matched
(#one-list-for-the-test-jobs-step-gates), so a change to one script runs one harness. The job's
own filter names every one of those lists, since a job's `if:` tests one output and a step
gate decides nothing in a job that was not selected. When `changes` did not succeed every step
runs. The plugin build, the changelog check, the guides' layout step, the lints and the
typechecks that ran beside these tests are the tooling-checks job's, in the same file. All but
three of the test job's harness steps queue their harness through the harness pool
(#the-harness-pool) and the job's verdict on them is its step "Wait for the script harnesses and
judge them": gh-read.test.sh, whose last case reads the job's Runner.Worker among its parents,
dispatch-browser-run-reads.test.sh, whose waits of a few seconds are judged against the real
clock, and harness-pool.test.sh, which tests the pool itself, stay steps of their own, run
before the pool queues any. Every harness step has its own gate, so a change can reach none of
them; the wait passes `--allow-none` for that run.

The Go CPU record reader's harness reads captured CI records and follows Go imports in fixture modules, so changing the live Envoy module does not select `test` for this harness.

## Two jobs that call one file

`.github/scripts/check-workflow-files.sh` limits each workflow to 46 unique reusable workflows, including indirect calls, below GitHub's limit of 50.
`large-pr-lanes.yaml` calls `ci.yaml` and counts one more workflow than it does, so `ci.yaml` can call at most 45.
`ci.yaml` already calls 45, so a new job must use a workflow `ci.yaml` already calls or put its steps in `ci.yaml`.
test and tooling-checks call ci-job-test.yaml,
pi-legion and pi-legion-build call ci-job-pi-legion.yaml, envoy-infra-go and envoy-infra-build
call ci-job-envoy-infra-go.yaml,
envoy-e2e-local and envoy-refill, which build the same listener and natsd, call
ci-job-envoy-e2e-local.yaml, and plugin-pack and step-models-chain call ci-job-plugin-pack.yaml.
Such a file holds one job per caller and takes a `job` input. Each of its jobs carries exactly
`if: inputs.job == '<its id>'`, and each caller passes `job: <its own id>`. Each job ends with the
ci-ok-report step under its own id. A call runs the one job named for its caller, and the other
reads `skipped` under it.

.github/scripts/ci_filter_coverage.py holds that shape (check_called_jobs): once a file two
ci.yaml jobs call holds a job named for any of its callers, each caller must have a job of it
named for itself, which must carry that `if:`, and must pass its own id, since a job that ran
under a second caller would read files that caller's filter is never held to, and a caller with
no job of its own there runs nothing its filter is held to.
Each new half, envoy-refill and step-models-chain names the file it shares in its own `uses:`,
and `.github/scripts/ci_job_reads.py#job_file` reads it there, so its gates find their steps
there. Each job keeps a filter of its own, and both name the shared file, so a change to it
selects both.
dispatch-browser.yaml has three callers,
dispatch-browser, dispatch-browser-pr and dispatch-references, but every job of it runs under
any of them: it takes the caller's id as `job` for its artifact names, its read of its own jobs
and its report, never to pick a job
(.github/ci-notes/ci.md#the-browser-suite-jobs-their-lanes-their-inputs-and-why-the-matrix-is-in-the-called-file).

## What the tooling-checks job runs

The steps a pull request runs: the Claude Code plugin's build, check and pack as the release
runs them, the check that the plugin's build-input list covers what the build reads, the render
check of every changelog fragment with the changie it installs, the guides' layout step behind
its own guide_layout filter, read out of the same list of matched filters
(#one-list-for-the-test-jobs-step-gates), the typecheck of the guide checker and its tests
(scripts/tsconfig.guide-layout.json), and the lints and typechecks of scripts/dispatch,
scripts/github-apps, scripts/sessions and scripts/approval-eval, with the typecheck of
scripts/e2e/lib's scripts, fixtures and tests and of the TypeScript drivers in scripts/e2e
beside it. They are builds, lints and typechecks, which a pull request runs
whatever their time, and they come to 1.0 minutes at the 90th percentile
(.github/ci-notes/ci.md#which-lane-a-job-runs-in-the-pull-request-or-the-merge-queue).
The job shares ci-job-test.yaml with the test job
(.github/ci-notes/ci.md#two-jobs-that-call-one-file) and fails open as
that job does (.github/ci-notes/ci.md#the-fail-open-jobs-and-what-they-buy-while-changes-is-broken).

## The harness pool

.github/scripts/harness-pool.sh runs a job's script harnesses beside each other. A job's steps
run one after another, and a shell harness of fakes mostly waits - on a fake's answer, a poll, a
deadline - so as steps they kept the runner's other cores idle: on green pull-request jobs of
2026-11-22, before the test job and envoy-go-checks lost their builds, lints and typechecks to
tooling-checks and envoy-go-build, envoy-go-checks' harness steps were 944 s of its 1,292 s
median (n=724) and the test job's 366 s of its 638 s (n=416). Each harness makes its own
temporary directory (mktemp); the pool gives it none. Before the pool was written,
envoy-go-checks' 19 harnesses of the time were run at once on a dev box, each with its own
TMPDIR, and all passed but dev-stack.test.sh, which fails alone there too (its fakes use `$$` as
a port, and that box's process ids pass 65535).

Each harness step keeps its name, its `if:` and its working directory, and runs
`harness-pool.sh start <name> <command>`, which queues the command and returns: the step's
result says only that its harness was queued. The harnesses start in the order queued, no more
at once than the runner has processors (nproc), each in a session of its own with its standard
input from /dev/null, its output in a log of its own, SIGINT and SIGQUIT at their defaults (a
command started with `&` by a shell without job control starts with both ignored, which would
make a harness's own INT traps do nothing), and the runner's per-step files (GITHUB_STEP_SUMMARY,
GITHUB_OUTPUT, GITHUB_ENV, GITHUB_PATH, GITHUB_STATE) pointed at files of its own entry, since
the step that queued it has ended. The job's step "Wait for the script harnesses and judge
them" waits for the last of them and is their verdict: it prints each one's log in a group of
its own headed by its exit status, wall seconds, CPU seconds and seconds waiting for a slot,
fails with an `::error` naming each that failed, and writes the same table to the job summary.
It runs after a failed step too (`!cancelled()`), so a harness queued before the failure is
still judged. A cancel or the job's timeout during the wait signals it: the step `exec`s it, and
the runner signals a running step only when its condition no longer holds (on a cancel or the
job's timeout), which with `always()` it would always hold; on its own shutdown and on a step's
own timeout, whatever its condition. The runner sends an INT first when it cancels a step, when
the step times out and when the runner itself shuts down (actions/runner's ProcessInvoker,
CancelAndKillProcessTree). An INT stops the wait: it names each harness still running with its
log so far and exits 1. A TERM that reaches the wait while it still waits ends it at once, with
status 143 and no report, as a TERM ends the shell of a plain step; once the report has begun,
the wait ignores INT and TERM. The runner records no exit status for a step it stopped itself,
so .github/scripts/runner-shutdown.sh can read a shutdown, during the wait as during any step,
only where a TERM from outside the runner ended the step before the runner cancelled it. A wait
that trapped that TERM would report and exit 1, and the shutdown of a job whose suites the pool
runs would read as a failure of the change. A job cancelled before the wait began runs "Name the
script harnesses a cancelled job left" (`wait --now`, which exits 1) instead. A recorder killed
before its harness ended is a failure, and the pool ends that harness's session before its slot
goes to another. `start
--minutes <n>` bounds one harness as a step's timeout-minutes did and hands it
HARNESS_POOL_DEADLINE_MS. The runner ends a step's leftover processes only at the job's end, so
a harness outlives the step that queued it and the job's timeout-minutes still bounds it.

A harness belongs in the pool when nothing else in the job writes what it reads and it reads
nothing of its parents. One that needs an earlier step is queued after it
(release-push.test.sh after install-changie, disk_watch.test.sh after the user-namespace
sysctl, check-ci-filters.test.sh and go-cache-working-set.test.sh after setup-go, and the first
of them and ci-router-outputs.test.sh after the
step that fetches the filters the run's changes job computed, whose path each takes in its step's
env). In envoy-go-checks they are queued right after the Go cache restore and the helm install
(the cluster test's nats.yaml render runs that helm, and a pooled harness takes the PATH of the
step that queued it), longest first. Two plain steps stand after the fourth harness's step, when
the first four hold every slot: the one that generates en_US.UTF-8 where the runner lacks it, and
the one that pulls the Compose 2.12.2 image the deploy tests take. envoy-session-stall queues its
fourteen stack suites the same way, after the contracts build they all import and the build of the
Go commands they build that the go-envoy entry does not hold
(#the-session-stall-suites-the-session-state-rig-and-the-live-dispatch-stack). text-checks,
envoy-go-build and lint queue their independent commands the same way, and each job's note says
which and why:
.github/ci-notes/ci-job-text-checks.md#which-steps-run-in-the-pool-and-which-stay-plain-steps,
.github/ci-notes/ci-job-envoy-go-build.md#which-steps-run-in-the-pool-and-in-what-order and
.github/ci-notes/ci-job-lint.md#which-steps-run-in-the-pool-and-in-which-group.

The envoy-go-race-impossible test step starts its four Go test commands, not shell harnesses,
through the pool and ends with the pool's wait in the same step, since every step those tests need
comes before it. That job uploads no harness-times record: each command's go test events file
already holds the start and the end of each test it ran (docs/testing/which-tests-a-ci-job-ran.md#which-tests-a-ci-job-ran).

Each other job that queues commands through the pool (envoy-go-checks, envoy-session-stall, test,
text-checks, envoy-go-build and lint) also keeps a record of when each line of each harness's log
was written.
GitHub stamps a job's log by the line, and a pooled harness's log reaches GitHub only
when the wait prints it at the end, so the job's log says when the wait printed each line and
nothing about when the harness wrote it: every shell row of the weekly test inventory had no
seconds for that reason. The pool starts .github/scripts/harness_line_times.py beside each
harness, on that harness's log, and it writes `<epoch seconds with microseconds>\t<the line's
bytes>` per line to the entry's `.lines`. A line's time is after its write and normally within
one poll of it, 50 ms; the sleep between polls is a least time, not a most, so a loaded runner
can make it later. The harness starts only once that stamper is reading, and a stamper not
reading two seconds after its harness's slot is granted is killed, so no line carries the time
of a late first read. When the harness ends the recorder gives up its slot (`<entry>.ended`)
before it drains the stamper, so a queued harness never waits on the record. The stamper then
reads the log out, compares what it stamped with the log itself hash for hash, and writes the
bytes it read; the recorder writes the log's own size beside it, and the wait drops that size
where the log has grown since (a process the harness left behind), so a reader can tell a whole
record from a part. The step "Upload the harness case
times" (.github/actions/harness-times-upload, `if: always()`) keeps those files, with each
entry's name, start, exact end (`.ended`), seconds, status and bound and the wait's count of what it judged, as the
artifact `harness-times-<the job's check
run id>` for 90 days (a job with a second pool keeps that pool's directory under
`$RUNNER_TEMP/harness-pool/`, as lint's `harness-pool/quality`, whose record the artifact holds
under that directory's name), and .github/scripts/harness_case_times.py reads one run's cases out
of the top-level pool (docs/testing/when-each-shell-harness-ran-its-cases.md#when-each-shell-harness-ran-its-cases). The record decides
nothing: the stamper reads the log and never the harness, every file the record needs is written
so that a failure to write it cannot end the recorder, the harness runs in a subshell of its own
whose
`times` is the harness's CPU alone (`?` where that cannot be read, never 0), and a stamper that
fails leaves an incomplete record, which the reader reports as UNKNOWN, and its error output in
the entry's recorder log, which the wait prints in the harness's group. The upload step has
`continue-on-error: true` in each of those jobs: an upload that fails is a red mark on that step,
the job and its ci-ok report keep the harnesses' verdict, and the reader's UNKNOWN
for a job with no artifact covers the lost record. The one thing the
pool changes for a harness is PYTHONUNBUFFERED=1, so that a Python program's lines reach the log
when it prints them rather than when it ends and carry their own times.

envoy-go-checks also keeps the runner's load beside that record. Its step "Sample the runner's load
while the harnesses run" starts .github/scripts/runner-load.sh before the first harness is queued,
and the step "Stop sampling the runner's load" stops it before the upload: one line a second of
/proc/stat's processor ticks, forks and run queue and the kernel's pressure stall totals, which the
same artifact carries as `runner-load.tsv`. So an entry whose CPU is far below its wall is read
against what the runner did over its interval, never guessed at. The sampler decides nothing
either: its stop step has `continue-on-error: true`.

## Why the daemon's Go suite is a job of its own

The Go daemon's own suite: the plain step, the race step and the Stage 1 proof, with the
Postgres, the tools and the cache they need. It left the test job in dispatch://INFRA-1413,
where one filter had to cover both: a change to a shell script, to packages/claude-envoy or
to bun.lock ran 1,083 s (median) of Go tests that could not see it. Fail-open with typecheck
and test, for the reason #the-fail-open-jobs-and-what-they-buy-while-changes-is-broken gives.

It runs in legs of .github/workflows/ci-job-daemon-go.yaml, all at the same time: the race
step's legs and the plain step's, each over the packages .github/go-legs.yaml lists for it
(ci-job-daemon-go.md#why-the-daemons-tests-run-in-legs). ci-ok reads every leg through ci.yaml's
daemon-go ([below](#a-job-split-into-legs-is-judged-through-its-caller)).

## Why the three plugin pack tests are a job of their own

The three tests of the daemon's Go suite that .github/scripts/ci_job_reads.py's
PLUGIN_PACK_TESTS names: the one that packs the two plugin releases and loads them, and the
two prompt probes of agentmodels_omp_test.go. They left daemon-go in
dispatch://INFRA-1413: the pack reads bun.lock and the two plugin packages, and the
agent-model probe stages skills/, so that filter named the lockfile and skills/, and a change
to either ran the daemon's whole Go suite. Here they run on their own inputs, and the
daemon-go race step skips them by name (.github/scripts/ci_job_reads.py's PLUGIN_PACK_TESTS
builds both steps' text).

## The private-names-port job, and the closure it took off the test filter

The harness that holds this repository's four private-name rules, as the `legion` binary of
this head runs them, to the frozen shell script's verdicts case for case
(.github/scripts/check-private-names-port.test.sh). It left the test job in
dispatch://INFRA-1413: the harness builds ./cmd/legion, so that job's filter had to name the
whole closure of that build, and a change to any package of the daemon ran thirty-odd shell
harnesses and the Bun suites of scripts/ that could not see it. Fail-open with typecheck,
test, daemon-go and plugin-pack, for the reason #the-fail-open-jobs-and-what-they-buy-while-changes-is-broken gives, and as this step
ran while it was one of the test job's.

## What the docs job builds, and why it declares no timeout-minutes

Builds the documentation site (docs/site) on every pull request and merge group that could
change it. No run of this workflow is a push to main: docs-pages.yaml builds and publishes
main's site to GitHub Pages, at the address .github/scripts/repo-paths.sh derives from the
repository it runs in (https://cybermonklabs.github.io/legion/ today), one push at a time in push
order. Both callers run the steps of docs-site.yaml, which holds them once. The site's
reference pages are generated from packages/ and skills/ at build time,
scripts/third-party-notices.ts writes the THIRD_PARTY_NOTICES.txt it publishes, and the built
site is checked with the private-name guard; the docs filter names all of them, docs-site.yaml
among them.

No timeout-minutes: GitHub's keywords for a job that calls a reusable workflow leave it out.
docs-site.yaml's own job carries the limit.

## Why the docs job declares the scopes the called workflow needs

A calling job that declares no `permissions:` hands the called workflow the default
GITHUB_TOKEN permissions, not this file's block (GitHub's reusable-workflow reference,
"Supported keywords for jobs that call a reusable workflow"), so the scopes docs-site.yaml
needs are declared here. `contents: read` is its checkout's; `actions: read` and
`checks: write` are its last step's, the ci-ok report this call turns on.

## Why the session message-wait suite carries a database of its own

The session message-wait suite, which creates a session-store database of its own and
refuses without one. It was a step of the test job until dispatch://INFRA-1413: the one step
of that job that needs a database, which is why it has one here instead of a Postgres
service on a job whose other steps would start it for nothing.

## The pi-legion plugin's suite and its build

Two jobs over packages/pi-legion, both calling ci-job-pi-legion.yaml
(.github/ci-notes/ci.md#two-jobs-that-call-one-file). pi-legion runs
the plugin's test suite with what only it needs - jj, the pinned Oh My Pi, Go and the go-daemon
restore for daemon-pane's `go run`, and the NATS service controller-start-omp.test.ts's role
claim needs - on ubuntu-24.04, since the Oh My Pi release ships linux-x64 alone. It is a slow
suite (14.8 minutes at the 90th percentile as the one job it was), held back behind its
`pi_legion` output (.github/ci-notes/ci.md#how-a-slow-suite-is-held-back-on-a-pull-request).
pi-legion-build builds contracts, typechecks the plugin, runs the skills' guard
(src/skills-guard.test.ts: every skill within its budget, every link resolving, and the Legion
guides' sentences on what counts a review round) and packs the plugin as the release does,
uploading the tarball as
`pi-legion-pr`: a build, a typecheck and a text check, which a pull request runs (0.8 minutes),
on ubuntu-24.04-arm, since it installs no Oh My Pi. The guard also runs in pi-legion's suite in
the merge queue, where it costs under a second.

## The dashboard's and the proof editor's lint, typecheck, unit tests, build and

The dashboard's and the proof editor's lint, typecheck, unit tests, build, asset checks and clone
gate.
They were split out of the browser suite (the dispatch-browser job), whose full lane - the one
the merge queue, the nightly and a pull request labelled `lane:dispatch_browser`
run - is a slow suite, while these checks must come back on every push.
No Postgres service and no Go, but contracts is built
before the suites: one case of the dashboard's harness lane spawns Playwright, whose own
resolution reads contracts' built dist/ (the comment on the step "Build contracts for the
suites that spawn Playwright" of .github/workflows/ci-job-dispatch-ui.yaml says what failed
without it). tsc and
bun read @legion/contracts through the workspace's "bun" export condition and the dashboard's
Vite build reads its sources through the "browser" one, so that spawn is the whole of what the
build is for.
The checks run in two jobs of that file, at once, each on a runner of its own
(.github/ci-notes/ci-job-dispatch-ui.md#why-the-checks-run-as-two-jobs says why and what each
holds).

## The browser suite jobs: their lanes, their inputs, and why the matrix is in the called file

Every browser row of the Dispatch suite, which .github/workflows/dispatch-browser.yaml
holds: the binaries job that builds the Go commands the lanes run, the dashboard job that
builds the SPA they serve, the shard legs, the three
`-alone` projects a machine each, the two-process job, the fake-embedder job that runs on the
pull-request and full lanes, the ask-card job that runs on the pull-request lane alone, the
containerised visual review, and the merge job that joins the
shard and alone reports into one and posts its caller's ci-ok report. Three jobs of this file
call it.

Two lanes, and which run pays for which. dispatch-browser-pr runs `pull-request` on an ordinary
pull request, over the `@pr` rows (.github/ci-notes/ci.md#what-the-lane-input-reads). Such a run
proves those rows and no more - it is not the run that proves the suite before main.
dispatch-browser runs `full` - every project, the three `-alone` ones, the two-process job and
the visual review - in the merge group, on a workflow_dispatch and on a pull request carrying
`lane:dispatch_browser`, replacing the subset. The merge group also runs the whole
suite before it lands, and the nightly
(.github/workflows/dispatch-browser-nightly.yaml, which calls the same file with the full
lane, from main, under the job id dispatch-browser) runs it again on main's tip. A third lane,
`references`, is dispatch-references', a preview of the reference rows on a pull request that
gates nothing
(.github/ci-notes/ci.md#the-reference-rows-preview-job).

Two inputs, each a literal of its caller's. `lane` decides the projects each job of the called
workflow runs, so nothing here chooses them a second time; it picks no browser to install any
more: the shard and alone jobs run in the image this repository builds, which carries all three
engines (dispatch://INFRA-1443), and the two-process job installs Chromium whatever the lane.
`job` is the caller's own id. GitHub names each job of a called workflow `<caller> / <job>`, and
`<outer> / <caller> / <job>` where the caller is itself in a called workflow, as ci.yaml is under
`.github/workflows/large-pr-lanes.yaml#approval`. An ordinary pull request's browser checks are
`dispatch-browser-pr / shard (1)` and the like. Under `lane:dispatch_browser`, the
full lane supplies `dispatch-browser / shard (1)` instead. An approval-time run's checks are
`approval / dispatch-browser / shard (1)`. A `ci_check` naming `dispatch-browser / merge`
finds no run on a pull request without the label: the dispatch-browser job's own run concludes
`skipped`, and no job of
dispatch-browser.yaml starts under it. The merge job reads only the jobs named under its own
caller, every artifact name starts with the id so callers that share a run share none, and
the merge job's ci-ok report names it.

The matrix is in the called workflow and cannot be here. Every leg of a matrix shares one
job id, and .github/actions/ci-ok-report posts the failing ci-ok of a merge-group run from
the job whose own result decides that run, as that job's last step: legs written here would
each be `dispatch-browser`, so a decided group would take one such post per leg that failed,
each posting under a job id several legs answer to. A called workflow's legs are jobs of
that workflow, and one job of it - the merge job, which needs every other - posts the single
report its caller's id gets.

No timeout-minutes: GitHub's keywords for a job that calls a reusable workflow leave it out.
Each job of dispatch-browser.yaml carries its own limit.

## Why the dispatch-browser job declares the scopes the called workflow needs

The same rule as the docs job's: a caller that declares no `permissions:` hands the
called workflow the default GITHUB_TOKEN permissions rather than this file's block, so
dispatch-browser and dispatch-browser-pr each declare the same three, and dispatch-references
two of them
(.github/ci-notes/ci.md#the-reference-rows-preview-job).
`contents: read` is every job of dispatch-browser.yaml's checkout; `actions: read` is the
merge job's `gh api .../actions/runs/<id>/jobs` read of this run's jobs, and `checks: write`
that job's last step, the ci-ok report.

## What the lane input reads

`.github/workflows/dispatch-browser.yaml#lane`, which each of its three callers here passes as a literal:
dispatch-browser-pr `pull-request`, which runs chromium, iphone, stub and stub-phone over the
`@pr` rows; dispatch-browser `full`, which runs every project, the three `-alone` ones,
the two-process job and the visual review over every row, and dispatch-references
`references`, which runs Chromium over the reference rows' spec files
(.github/ci-notes/ci.md#the-reference-rows-preview-job).
Which lane a run gets is which caller runs: dispatch-browser-pr and dispatch-references on a
pull request alone, and dispatch-browser wherever its `dispatch_browser` output is true, which
a pull request gets only under `lane:dispatch_browser`
(.github/ci-notes/ci.md#the-browser-suites-two-outputs-one-per-lane). On the pull-request lane
the alone, multiprocess and visual jobs of the called file are skipped by their own `if:`, as
jobs of a lane it does not run, and on the references lane those three and the embedder job.
The ask-card job's `if:` skips it on the full lane, whose shard job runs its rows, and on the references lane.
No other job of this file passes a lane: a job runs all its steps wherever it runs, and a job
that held a slow suite beside steps a pull request runs is two jobs now
(.github/ci-notes/ci.md#the-fast-half-of-a-split-job-comes-back-on-every-push).

## The reference rows' preview job

What it runs, and why it gates nothing.

The reference rows' preview: every Chromium row of the eleven spec files
the reference framework's Verification document names and the nine of the reading list's
walk, through the `references` lane of dispatch-browser.yaml - its binaries job, its dashboard
job, its shard legs and its merge job, and none of its
alone, two-process, embedder or visual jobs. The pull-request lane, the dispatch-browser-pr job,
runs only the few of those rows that carry `@pr`, so without this job a change to the
reference framework got the rest from a run by hand.

Outside ci-ok on purpose: CI_OK_EXEMPT names it, ci-ok does not need it, and it passes no
`ci-ok-changes`, so its merge job posts no ci-ok report. What a required check runs is the
repository owner's decision, and the `@pr` budget the pull-request lane is held to
(packages/dispatch/e2e/__tests__/pull-request-lane.test.ts) stays as it is, so this job adds
rows to no check that gates. A red here does not block a merge: it is a reading for the
author and the reviewer of the pull request. What gates these rows is the merge queue: every
merge group runs the dispatch-browser job on the full lane, which holds every one of
them, and ci-ok needs that job.

So it joins the router in fewer places than the eight
.github/ci-notes/ci.md#the-router-every-check-a-pull-request-or-the-merge-queue-runs names for a
new job: an EXCLUDED file in .github/ci-gates, dispatch-references.py, where a gate would be,
which holds its filter's patterns by hand, an output in `changes` for that filter, its `needs:
changes` and an `if:` on that output with the re-run term and the full-lane term below, and its
name in CI_OK_EXEMPT. It has
no class of ci-ok's, no report step and no place in the ci-ok job's `needs:`,
each of which check-ci-filters.sh refuses for a job CI_OK_EXEMPT names. Its steps are
dispatch-browser.yaml's, as the dispatch-browser and dispatch-browser-pr jobs' are, rather than
a ci-job-dispatch-references.yaml of its own: they are the jobs of the one suite under another
lane, and a second copy of them would drift from the first. It passes its own id as that file's
`job`, as they do, so its checks read `dispatch-references / shard (1)` and the like, every
artifact it uploads starts with `dispatch-references-`, and its merge job reads only its own
legs when dispatch-browser-pr shares its run
(.github/ci-notes/ci.md#the-browser-suite-jobs-their-lanes-their-inputs-and-why-the-matrix-is-in-the-called-file).

Pull requests alone: the merge queue's full lane already runs these rows, so a merge group
would pay for them twice. The merge-group attempt term is the one every job of ci.yaml but
ci-ok and pr-title carries; with the pull_request term it holds nothing back, and it is there
because check-ci-filters.sh's rule 12 holds every job to it. Its `changes` output,
dispatch_references, carries no `lane:` term either: the job is no slow suite held
back on a pull request, and the merge queue's full lane runs the same rows whatever the labels.
The `dispatch_references` filter selects it;
.github/ci-notes/ci.md#dispatch_references-the-reference-rows-preview-dispatch-references-the-eleven-spec-files
says why that filter is narrower than what the job reads.

Not beside the full lane: the `if:` also holds `needs.changes.outputs.dispatch_browser != 'true'`,
so the preview runs only on a pull request whose own run does not run the dispatch-browser job.
A pull request labelled `lane:dispatch_browser` runs that job on the full lane,
whose `chromium` project holds every row of the `references` lane, and ci-ok needs it, so there
the preview ran each of its rows a second time in the same run and reported the full lane's
own failures again under a check that gates nothing. Measured over every pull-request run of
ci.yaml created on 2026-11-26: the preview ran in 495 attempts for 7,213 runner-minutes, 346 of
those attempts (5,170 runner-minutes) beside the full lane. It failed 275 jobs that day, 179
shard legs and 96 merge jobs, and 267 of them were in such attempts; in each of the eleven
attempts read row by row, one per pull request, every row the preview failed also failed on the
full lane's `chromium` project. The other 8 were the only browser reading of those rows, on
#3513 and #5677, and neither was a flake: each failed on every attempt at its head. The term
reads the output rather than the labels,
so the preview still runs where a label is set but the dispatch_browser filter did not select
the full lane. check-ci-filters.sh reads such a term as gating on no filter (its rule 3), so the
preview's filter stays EXCLUDED and the called file's jobs stay read under the gated callers.

No timeout-minutes: GitHub's keywords for a job that calls a reusable workflow leave it out.
Each job of dispatch-browser.yaml carries its own limit.

Its `permissions:` block is its own, for the reason the dispatch-browser job's
(.github/ci-notes/ci.md#why-the-dispatch-browser-job-declares-the-scopes-the-called-workflow-needs)
gives: a caller that declares no `permissions:` hands the called workflow the default
GITHUB_TOKEN permissions rather than ci.yaml's block. `contents: read` is every job's checkout
and `actions: read` the merge job's read of this run's jobs. No `checks: write`, which only that
job's ci-ok report needs: this call passes no `ci-ok-changes`, so the report step skips, as it
does in dispatch-browser-nightly.yaml's call, which declares these same two.

## envoy-go-build: envoy's Go build, vet, format, generated-code and migration checks

envoy's Go build, vet, format, generated-code and migration checks: the Go format check, the
generated-code checks, the pmdoc fixture check and differential, the vet of the module as darwin
compiles it, the check that no migration a database may have run is edited, and the build and pack
of the envoy commands. It also runs the tests of internal/dispatch/architecture/notes,
internal/runnerlog, internal/dispatch/specgraph, cmd/architecture-check, cmd/spec-check and
cmd/ci-report, whose one run this is (envoy-go's unit step leaves them out), the architecture-note
check over this repository's own .dispatch/architecture through the composite action
.github/actions/architecture-check, and the spec-file check over its .dispatch/spec through the
composite action .github/actions/spec-check,
both of which other repositories can call. These come back on every push; the slow half, the
envoy-go job (the module's unit tests, the container-backed NATS matrix and the integration
suite), and the script tests, envoy-go-checks, are slow suites
(.github/ci-notes/ci.md#which-lane-a-job-runs-in-the-pull-request-or-the-merge-queue). No
Postgres service: nothing here opens a database. It restores go-envoy rather than
go-envoy-test, the family of the slow half (the test binary of every package of the envoy
module) and of dispatch-browser.yaml's Go-building jobs. It also runs the guard that no CI file
of this repository compares the spec files with the approved spec.

## envoy-go-checks: envoy's script tests, in the merge queue only

envoy's script tests: each step runs one bash harness of packages/envoy (scripts/, loadtest/
and deploy/scripts/) over fakes. They shared a job with envoy-go-build's steps, and took 15.8
minutes of its 21.5 at the median over the 695 pull-request runs of 2026-11-22; split out, they
are a slow suite the merge queue runs, and the build and checks beside them stay on the pull request.
The job keeps the setup they ran under there (Bun, the workspace install, Go and the go-envoy
restore), so no harness loses a tool it reads. Each step queues its harness through the harness
pool (#the-harness-pool), so they run beside each other, and the job's last step but the ci-ok
report is their verdict. The minter check's harness
(packages/envoy/infra/scripts/operator-token-minters.test.sh) runs as one pool entry for each of
its row files, all queued by one step from the harness's own list of them (`--parts`). Each part
runs under OPERATOR_MINTERS_TEST_SLOTS=1, one row file and one item at a time, so it keeps about
one core busy (rows (cy) and (cz) pin their overlapping review calls to one CPU).

## What the envoy-go job runs

The slow half: the unit tests of every package of the envoy module, the container-backed NATS
matrix and the integration suite, all against this job's Postgres. Its format, generated-code,
build and pack steps are envoy-go-build's, and its shell-script tests envoy-go-checks'. The unit
step runs in legs by area, beside a job of the other steps
([below](#why-envoys-go-tests-run-in-legs)).

## Why envoy-go leg 5 installs Quint

Leg 5 runs `modelreplay`, which checks that a Go counter agrees with traces from the pinned Quint and its Rust evaluator.
The install step runs only in leg 5 and does not install Java. The `modelreplay/fixturelock` test
runs in the formal-models fixture leg, which installs its own tools.

## Why envoy's Go tests run in legs

A go test step lasts as long as its longest package, or as its packages' sum over the runner's
four cores when that is longer. envoy-go's unit step ran the module's 211 plain packages in one go
test: about 4,050 s of package time over four slots, 1,113 s at the median of ten green merge
groups on 2026-11-25 (14:00Z-17:15Z), after the job's other steps had spent about 8 minutes, so
envoy-go took 28.4-31.6 minutes there. In the eight green merge groups of 19:36Z-21:15Z that ran
it, envoy-go was 31.2-32.3 minutes and the slowest job of each, and those groups took 36.0-42.4
minutes where the four without it took 7.3-14.9, set by daemon-go-race's first leg. envoy-go-race
took 19.5-21.5 minutes, its one step ending with cmd/listener under the detector.

So each step runs in legs, one job per leg, all at the same time, each over the packages
`.github/go-legs.yaml` lists for it under packages/envoy, longest first, by area, so that a change
to one area's code can run that area's legs:

- envoy-go's unit step, through `packages/envoy/scripts/database-skips.sh --count-table`, in five
  legs: the broker's command cmd/cipherd with the writer hold's client and the NATS auth service,
  the rest of the broker, Dispatch's commands and lighter packages, Dispatch's heavier packages,
  and the rest of the module. The step kept go test's four `-p` slots: a leg is slot-bound as the
  one step was, so more slots on one runner would add load where more runners add none.
- envoy-go's other steps, which ran one after another before the unit step and after it, each on a
  runner of its own beside the legs: envoy-go-alone, the rows that a load on the runner can fail;
  envoy-go-race-impossible, the rest of the plain run the race build cannot make (the bus's
  allocation count, the priorities read's four tests over its corpus of production's counts, the
  API's two counts of the work of the walks of the list of terms and its 1 MB bound on the read
  route's judgment, and the documents package's memory bounds, render storms, upload past the
  decode cap and settlement past ygo's default queue), the four (`PG_STAT_STATEMENTS_TESTS`) on a
  second Postgres that preloads pg_stat_statements, started by the job on port 5433 for them;
  envoy-go-skips, the skip counter's own test, the store-form count and the two vets; and
  envoy-go-natslive, the container-backed matrix, the integration suite and the callout check.
- envoy-go-race's step in six legs: the listener's tests in two, a group each
  (`.github/go-legs/packages/envoy/cmd/listener.yaml`, written by `.github/scripts/go_legs_groups.py`
  as the daemon's are), the bus with the registry store, the session cache, kvwatch, the NATS
  credentials and the test NATS servers, Dispatch's delivery with the NATS auth service and the
  sign-in code flow, and the
  Dispatch store's tests in two more, a group each
  (`.github/go-legs/packages/envoy/internal/dispatch/store.yaml`), the last of which also runs the
  forced-order steps.

envoy-go-alone runs the rows whose assertion is a bound on how long something takes, on a runner
nothing else loads, since beside a leg's other packages such a row measures the load as much as the
product. Two kinds, each built from a list in `.github/scripts/ci_job_reads.py`, which the steps'
texts and the legs' `-skip` are both built from:

- the unit packages' rows whose bound, measured from the test's own clock, is under twice its
  slowest reading (`UNIT_ALONE_TESTS`, forty-five tests in twelve packages, by the rule of
  dispatch://INFRA-1075 that #2733 applied over its paired runs), one package and one test at a
  time (`-parallel 1`); the legs skip each by its name, which `hold_unit_alone_tests` holds to one
  package of the module. Each line of the step "Test the rows whose bound is on time, alone" is
  its package's own `-run`, built from that list, so a row added there and missing from the step
  fails the ci-filters job naming the step;
- the rows of the plain run the race build cannot make that a load on the runner can fail
  (`RACE_IMPOSSIBLE_ALONE_*`): every xid window test, which judges the statement-free gaps of a
  window against a bound; the xid rig's own tests, which read the thread clocks those gaps come
  from; the API's 200 ms bound on the issue list; and the auth service's restart storm, whose five
  hundred connections must all be admitted within the callout's deadline. The documents package's
  line runs under Go's cleanup detector and with `-v`, as its line in envoy-go-race-impossible
  does, and each line's `-run` is derived from the race lane's packages and their files'
  `//go:build !race` and `raceEnabled`, as that step's are.

It pulls no test image ([below](#why-envoy-go-alone-pulls-no-test-image)).

Measured with these legs on their own ubuntu-24.04-arm runners, each with its job's setup
(throwaway run 45676312472): the unit legs took 607, 532, 398, 413 and 233 s as jobs, setup 76-90 s
each; the race legs, with the listener whole in one, 1,057, 577, 671 and 362 s, before the
forced-order steps' minute in the last. cmd/listener ran 902 s alone, 226 serial tests summing
781 s and 698 parallel ones 824 s at its -parallel 8, so its tests are split in two groups,
modelled at 442 s each.

The Dispatch store and delivery then shared a leg, and the store set the job's time: in the 12
green merge groups of 2026-11-27 10:48Z-16:49Z that leg was the longest of the five every time,
639-715 s as a job, the store's package 583-654 s and delivery's 511-537 s beside it. Both
packages spend most of that in their serial tests, which wait rather than compute: in throwaway
run 46045787549 (main 45c293ad, vmstat every 2 s and each test process's CPU time) the store's
serial tests took 362 s of its 630 s with its process using 0.38 of a core, and delivery's 459 s
of its 530 s at 0.09 of a core; the listener's legs and the bus's are the same shape, their
serial tests at 0.03-0.11 of a core. Serial tests of one package cannot run beside each other, so
the store's are split in two groups, each a leg of its own, and delivery moves beside the NATS
auth service, whose leg was idle as well.

The rules the legs keep are the daemon's
([ci-job-daemon-go.md](ci-job-daemon-go.md#why-the-daemons-tests-run-in-legs)): each package
runs once, in one leg, which `.github/scripts/go_legs.py` holds against `go list ./...` in each leg;
a package the file names in no place runs in the last leg of the job `unlisted` names (here
envoy-go, whose leg 5 is the rest of the module), with a warning in every leg, since envoy-go is
held back on a pull request and a package added with no line would otherwise pass the pull
request and fail every leg of both jobs in the merge group; the gate's Run for the plain legs is
built from the module's `go list ./...` rather than from the file
(`.github/scripts/ci_job_reads.py#leg_run_packages`), so a change to only such a package's test
files still starts envoy-go; a package added under one of the race lane's trees
(`internal/dispatch/delivery`, `internal/dispatch/store`, `internal/kvwatch`) with no race leg
line would run in leg 5 without the race detector that `./<tree>/...` gave it on main, so
`.github/scripts/ci_job_reads.py#hold_envoy_legs` refuses it as that file is imported: the
ci-filters job fails naming it, and the changes job's generation falls open and selects every
job, which the lint job fails on without naming the package; each leg runs in its step's mode;
ci-ok reads the legs through ci.yaml's envoy-go and envoy-go-race
([below](#a-job-split-into-legs-is-judged-through-its-caller)); and the legs are rebalanced from
their own times. Two more are envoy's own:

- **The NATS auth service runs in two jobs, once in each.** Its hold rows read the broker's hold row
  from Postgres and skip without it, and only database-skips.sh counts skips, so a plain unit leg
  runs it for that count beside its race leg. `go-legs.yaml` names it under `twice`, and go_legs.py
  holds a package `twice` names to exactly two places, a leg of each of two jobs.
- **Every package of the counter's table is counted in some leg.** `--count-table` counts the skips
  of the table's packages among a leg's, and a leg with none of them prints `database_skips=NONE`
  rather than a zero. `.github/scripts/ci_job_reads.py#hold_envoy_legs` holds the entry: its job
  keys, the race legs to the race lane's envoy-go-race packages, `twice` to the race packages the
  table holds, and `elsewhere` to the packages other jobs' steps are built to run
  (envoy-go-race-api's and envoy-go-race-docs', envoy-go-natslive's integration suite, the text checks
  and envoy-go-build's). check-ci-filters.test.sh holds those refusals.

What it costs: each job repeats its setup, about 80 s for a unit leg and 65 s for a race leg, so
the legs use more runner minutes than the two jobs did. envoy-go-race-impossible installs
gotestsum, and envoy-go-skips installs gotestsum and jj. Neither installs Bun or sets a
testcontainers variable. Neither pulls a test image other than the Postgres service's image, which
envoy-go-race-impossible also runs as its second Postgres.
Standard runners on this public repository bill no money; the cost is runner concurrency.

## A job split into legs is judged through its caller

ci-ok needs the ci.yaml job that calls a legs file (daemon-go, envoy-go, envoy-go-race,
envoy-go-race-api, envoy-go-race-docs), and GitHub makes that caller's result out of every job of
the called file: a job that failed fails it, and a cancelled one fails it too. A job that its own
`if:` skipped fails nothing, so no job of those files carries an `if:` of its own: each runs
whenever the call runs. ci-ok.sh then fails a selected caller that did not succeed, and
`.github/scripts/runner-shutdown.sh` reads the legs' own check runs, under the caller's name,
for a runner the platform shut down.

No job of those files waits for the legs only to restate their result: no ruleset requires a
check-run name of the legs' callers (main's requires `ci-ok` and `pr-title`), and such a job
waits for a runner of its own on the run's critical path. `.github/scripts/ci-ok.test.sh` holds
each caller to this shape: ci-ok needs it, and its file holds no job of its id and no job with an
`if:`. It also hands ci-ok.sh each caller's result as GitHub would make it: a failed caller fails
ci-ok and names it, a failed caller whose leg the platform killed reads as a runner shutdown, and
a caller that succeeded passes.

## The envoy module's own workspace

packages/envoy has a go.work of its own (`use .`), so every go command run there selects the
versions packages/envoy/go.mod alone selects. Those commands include each of
ci-job-envoy-go.yaml's legs, the issue pods' checks, the release builds of envoy-listener and
agent-secrets (.github/workflows/release-envoy-listener.yaml) and the worker image's
agent-secrets build and the license notices of the modules it links, which both run in
packages/envoy (packages/daemon/docker/worker.Dockerfile's go and go-notices stages). The
server image builds at those versions too: packages/envoy/docker/Dockerfile copies
packages/envoy, its go.work with it, and no root go.work. So packages/envoy/go.mod alone decides the
versions of every binary built in packages/envoy. The root go.work decides only the versions of the
daemon's builds. A bump in packages/daemon/go.mod therefore changes nothing that a binary built in
packages/envoy links. Envoy has no reason to follow such a bump. When envoy-listener and
agent-secrets left the root workspace, packages/envoy/go.mod took each module that a package of
packages/envoy links at the version the root go.work selected for it then. The one exception is
github.com/gorilla/websocket, which stays at the version the pinned ygo fork requires. In the root
go.work the daemon's requirements (k8s.io/client-go) raise it past the version the fork's closing
handshake works with. So neither binary links a lower version of any other module than it linked
in the root workspace. packages/envoy/go.work.sum holds every checksum a download in this workspace
needs, and .github/scripts/check-go-work-sum.sh checks it as it checks the root's. packages/daemon
builds in the root go.work, which binds packages/envoy for it. An envoy test that fails at envoy's
own versions is fixed by raising the module it fails on in packages/envoy/go.mod, never by a return
to the root workspace.

## What envoy-go-race-impossible runs in its plain run

The step "Test what the race build cannot run at all or at full size" of envoy-go-race-impossible
(.github/workflows/ci-job-envoy-go.yaml) runs the tests the race detector makes impossible that
hold no bound on the wall clock, which the race job of each of these packages therefore cannot
make, so envoy-go keeps a plain run of exactly them: internal/bus counts HoldsSeed's allocations,
which the race runtime's own allocations would be counted into; the API's priorities read's four
tests run over a corpus of production's counts (15,771 issues, 699,947 events), whose seed is heavy
work, and the bound's test prints read times, which the detector stretches; the API's read route
judges a document of 1 MB in bounded work
(TestTheReadRouteJudgesADocumentOfOneMebibyteInBoundedWork, spec_form_bound_plain_test.go), a ratio
of the judging thread's CPU time and of the process's heap allocation between a broken document and
a clean one, which the detector's shadow memory and instrumentation change; and the documents
package measures the heap a room keeps, which the detector's shadow memory and instrumentation
move, and holds three regressions at a size that cannot shrink: an upload past the decode cap of
1 << 20 items (TestAnUploadPastTheDecodeCapRebuildsTheDocument), which took 150.3 s and peaked at
1.6 GiB under the detector; the decisions step's write past that same cap
(TestTheDecisionsStepRebuildsASpecWhoseNextWritePassesTheDecodeCap); and a settlement
that stamps 150,000 blocks, more than ygo's default pending queue of 100,000
(TestASettlementStampsMoreBlocksThanYgosDefaultQueue), which grew the binary by about 2.7 GB under
it. None starts a goroutine of its own, and the parallel tests of
their shared code stay in the race build. Those are out of the race build altogether
(//go:build !race), and the two render-reuse storms run fewer seeds and fewer edits under it
(raceEnabled), so this is their full-size run. The API's two tests of the work of the walks of the
list of terms read raceEnabled too: the race build walks each of their sizes and holds what each
walk found, and the API's first line in the step counts each walk's statements in a build of the
package's tests with coverage counters (spec_form_terms_counted_test.go), on the service's
Postgres, and runs the 1 MB bound. The API's second line runs the four on the
Postgres the job's step "Start a Postgres that preloads pg_stat_statements" starts
(DISPATCH_TEST_DATABASE_URL): the bound's test reads each statement's database time from
pg_stat_statements, which a server loads only at its start, and the service starts on the one
command line every Postgres service is held to, which does not preload that module. The four assert no time: the
bound's test holds the answers of the reads it times, their shape under each plan (the statements,
the round trips and the event probes) and each form's buffers on the generic plan against the plan
for its values, and prints their times, which c-both-forms' step, outside CI, holds to the bound,
and the other three hold answers, walks and buffer ratios on clones of the corpus the first of them
builds once per test binary (storetest.OpenFrom), so they run in its go test, on the same server. On
a four-CPU build pod (c4d-highmem-8, INFRA-5791), the bound's test
(TestThePrioritiesReadAnswersWithinItsBoundOnEveryPlan) took 93.7 s for the corpus's build and its
840 reads, TestThePrioritiesReadKeepsItsPlansWithAProjectNamed 3.2 s,
TestThePrioritiesReadWalksIssuesOnceOnTheCorpus 42.2 s and
TestThePrioritiesReadAnswersAsTheMergeBaseAnswers 12.3 s, 151.4 s for the package's run. The documents
package's line runs under Go's cleanup detector (GODEBUG=checkfinalizers=1), as envoy-go-race-docs'
run of the rest of it does, since it is the one package that registers a cleanup (ci_job_reads.py's
CLEANUP_DETECTOR), and with -v, so its TestMain's count of services left alive prints. The rows of
that run that a load on the runner can fail (the xid window tests, the xid rig, the API's
issue-list bound and the auth service's restart storm) run alone in envoy-go-alone.
The 1 MB bound stays here: its heap ratio reads only its own process's allocations, its CPU ratio,
which load on the cores can move, read 1.1 times the work against its bound of 3 while the step's
four commands ran at once (job 145210735110), and go test runs it, a serial test, before any
parallel test of its package starts. The API's mention sender claim model is out of the race build
too, and runs in a job of its own, envoy-go-claim-model; the API's source
guards, and one_expression_guard_test.go beside them, carry that tag as well and are deliberately
not here: they read the module's source, the text-check job runs their tests by name,
and ci_job_reads.py's CLAIM_MODEL_TESTS and TEXT_CHECK_TESTS leave exactly those tests out of the
step rather than have each of them run twice. The -run lists are derived in
.github/scripts/ci_job_reads.py from the race lane's own packages and those files' //go:build !race
and raceEnabled, so a test added to either and missing from the step fails the ci-filters job naming
it.

The step starts its four Go test commands at the same time through .github/scripts/harness-pool.sh.
That is safe because none of their tests holds a bound on the wall clock, and the rows that a load
on the runner can fail stay in envoy-go-alone, as above. Each moved row is still a serial test in
its own test process, so no other test runs in that process while the row reads its heap or its
thread's CPU time. Each command keeps its own events file, `-run`, 10-minute `-timeout`, GODEBUG
and database URL. The pool's wait prints each command's log in its own group, names each command
that failed and fails the step if any did.

## Why envoy-go-race-impossible starts a second Postgres

The priorities read's four tests over its corpus of production's counts run on a Postgres that
preloads pg_stat_statements (PG_STAT_STATEMENTS_TESTS in .github/scripts/ci_job_reads.py): the
bound's test reads each statement's database time from it, and INFRA-5791's checks run the four
on such a server. A server loads that module only at its start, and the job's Postgres service
starts on the one command line .github/scripts/postgres-service-settings.sh --command prints,
which check-workflow-files.sh's rule 7 holds every Postgres service to and which does not load
pg_stat_statements. So envoy-go-race-impossible's step "Start a Postgres that preloads
pg_stat_statements" (.github/workflows/ci-job-envoy-go.yaml) starts one more Postgres, from the
service's own image, which the runner already holds, on port 5433, with the settings those checks
name, and holds it to preloading the module before the step "Test what the race build cannot run at
all or at full size" runs the four on it. That image preloads pg_textsearch
(.github/pgvector-textsearch/pgvector-textsearch.Dockerfile), and the step's
-c shared_preload_libraries argument replaces the image's own preload, so the argument names both
modules and the step's guard checks that exact list. Its 3 minutes bound the seconds a server takes
to start.

## The round trips of each envoy-go job's Postgres

"Time round trips to the idle service and start the round-trip probe" builds the probe and measures each Postgres service before the tests start.
It measures the published `localhost` port the tests use and the direct container address, so their difference can show the cost of the published port's proxy.
It then starts one sampler per service, with a round trip on each path every 200 ms, or every 1 s in the `natslive` job because 200 ms sampling slowed `natslive` beyond its spread.
"Report the round trips" runs even if a test failed, stops the samplers, and prints their summaries and the file row counts.
The job uploads the measurements in `pg/roundtrips-<service>.tsv` in its go-test-events artifact.
`pg/services.tsv` maps invocations that use another server to its service name; the other invocations use `postgres`.
The `race-impossible` job is the only one with a second Postgres, `pg-stat-statements`.
The reader, `.github/scripts/go_cpu_record.py roundtrips`, matches each CPU row to an invocation by the events file of its package whose time window holds the row's start, and where two windows of one package overlap, as the two `internal/dispatch/api` commands of envoy-go-race-impossible's pooled step do, by the file whose events ran at least one of the tests the row's `-test.run` names and no other top-level test; a row still ambiguous or unmatched makes the reader exit 1.
`pg/mode.txt` records the mode because the run API does not return dispatch inputs.

The `round-trips` choice defaults to `default`, the mode used on pull requests, merge groups and the daily run.
`plain`, `delay-0.5ms`, `delay-1ms` and `sample-alone` add a mixed SQL and wall-time control to the idle measurements, except in `alone`.
The delay modes add 0.5 ms or 1 ms of delay after the first idle measurement and repeat it with the delay in place.
They put the delay on the host end of each Postgres container's virtual Ethernet link: both the published port and the direct address reach the container over that link, so the tests and the probe take the same delay without any URL changes.
The `alone` job normally takes only the idle measurements so the sampler does not compete with tests that measure time on an otherwise idle runner.
`sample-alone` starts the sampler in that job too, so a dispatched comparison can measure what adding it costs.

## The CPU time of each envoy-go test binary

Each Go job of `.github/workflows/ci-job-envoy-go.yaml` records, for each test binary its go tests
run, the package, the wall seconds and the user and system CPU seconds, so that a job's time can be
split by package and compared across the runners of one label, whose CPUs differ.

The file's workflow-level `env:` sets GOFLAGS to
`-exec=${{ github.workspace }}/.github/scripts/go-cpu-exec.py`. go applies a GOFLAGS entry only to a
command that takes the flag: `go test` and `go run` take `-exec` and run each binary through the
wrapper, and `go vet`, `go list`, `go build` and `go env` ignore it (go-cpu.test.sh's W12 holds
this of go test, go run, go vet and go list). So that one line reaches every go test of the five
jobs, among them those the skip counter runs (`packages/envoy/scripts/database-skips.sh`), those
the store-form count runs (`packages/envoy/scripts/backend-count.sh`) and those the skip counter's
own test runs (`packages/envoy/scripts/database-skips.test.sh`), and no go test line changes: the
pins in `.github/ci-gates/envoy-go.py` and the digests in `.github/scripts/audited-scripts/` stay the same. The wrapper runs
the binary unchanged, writes one JSON row for it into `$RUNNER_TEMP/go-test-events/cpu/`, then
exits as the binary did; its header says what it passes on and what a row holds.
`database-skips.test.sh` sets GOFLAGS itself at fourteen call sites, which run 23 times
(control 1's loop over four packages runs two of them four times each, and the loop over the two
variables, each unset and then empty, runs one four times), each replacing the job's, so it puts
the job's `-exec=` entry first in each of them, and points GO_CPU_DIR at the job's directory.

The CI filter engine refuses an env name outside `ENV_ALLOWED` around a go command it reduces or a step an exact entry pins, GOFLAGS among them, since most of its values change what go compiles or which tests run.
It takes this one value (`.github/scripts/ci_filter_coverage.py#GO_CPU_GOFLAGS`): with `-exec` go compiles the same files, and the wrapper hands the test binary its arguments unchanged, so the same tests run, which `.github/scripts/go-cpu.test.sh` holds the wrapper to.
It takes the value only whole, and only in a workflow's or a job's `env:`.
It takes it only for the steps of a ci.yaml job whose gate reads the wrapper, so that a change to the wrapper selects the job it runs in.
`.github/ci-gates/envoy-go.py` reads the wrapper, so a change to the wrapper alone selects envoy-go, and the value is taken for the steps envoy-go runs.
The grant is the job's, not the file's.
`.github/workflows/ci.yaml` holds the envoy-go job beside every other job, and a file that two jobs call runs its steps for each of them.
In such a file, the value is refused for the steps of each job whose gate does not read the wrapper.
Another `-exec`, the value beside another entry and the value in a step's `env:` are refused.

Two steps around each job's tests print what the rows add up to:

- "Record the runner's facts and start its CPU sample" (`.github/actions/go-cpu-start`), right after
  the cache restore, runs `go-cpu-runner.py start`. It prints one `go-cpu runner:` line (the CPU
  parts and their counts, the CPUs the job may use, the memory, the kernel, a fixed SHA-256 probe on
  one CPU and on all of them, the Go build cache's entries, GOFLAGS and the CPU model) and the raw
  lscpu and /proc/cpuinfo in a collapsed group, keeps the same under
  `$RUNNER_TEMP/go-test-events/cpu/runner/` with /proc/stat as the job's start, and leaves a sampler
  appending /proc/stat's cpu line there every 2 s. envoy-go-alone starts no sampler
  (`sampler: "false"`): its rows measure time on a runner nothing else loads, and the sampler would
  be one more process there.
- "Report the CPU time of each test binary" (`.github/actions/go-cpu-report`), two steps before the
  job's "Upload the go test events", runs `go-cpu-runner.py report`. It stops the sampler, keeps
  /proc/stat as the job's end, and prints the `go-cpu job:` line, the rows summed by class, and the
  `go-cpu usage:` line, the CPU the whole machine used between the two steps, with the build cache
  entries the job added and the CPU of the job's Postgres containers (the service, and
  pg-stat-statements in envoy-go-race-impossible). The upload then carries the rows and the
  runner's files in `cpu/` of the artifact `go-test-events-<job id>`, beside the `*.jsonl` events,
  so a reader of the events reads only `*.jsonl` and a reader of the record only `cpu/`.
  "Report the CPU time of each test binary" saves `cpu/runner/stat-end.txt` whether or not the start step ran, so `cpu/` holds a file in every job that reaches it, and the upload, which fails only on a directory with no file, would pass a job that kept no `*.jsonl`.
  The step between the report and the upload, "Check the job kept go test events" (`.github/actions/go-test-events-check`), fails such a job (docs/testing/which-tests-a-ci-job-ran.md#which-tests-a-ci-job-ran).

The report only measures: it runs under `if: always()`, so a failed or cancelled job is measured
too, with `continue-on-error: true`, so it fails neither the job nor its ci-ok report, and with
`timeout-minutes: 2`. The start's `timeout-minutes: 1` bounds its probe, which hashes 256 MiB once
and once on each CPU, and its `continue-on-error: true` keeps a start that runs past that minute
from failing the job or its tests, since no test result may depend on the record. Each job's
`timeout-minutes` and `JOB_TIMEOUT_MINUTES` include those 3. envoy-go-checks, which runs no go
test, runs the same two steps, its report printing the usage line alone (`rows: "false"`, with no
Postgres and no upload).

With `-exec` go caches no test result, so a go test that `-count=1` did not already keep from the
cache runs its binary every time: the `go test -list .` that `database-skips.sh` runs under a
`-run`, to hold its expected-skip table to the package's tests, now runs the binary on each call.

## Why envoy-go-alone pulls no test image

envoy-go-alone runs no row that starts a container, so it has no "Pull test container images" step
and does not set `TESTCONTAINERS_RYUK_DISABLED` (no job of envoy-go installs Bun; see "No job of
envoy-go installs Bun" above). Its go test lines pass no `-tags`, so the NATS rig's container
half, built only under `natslive`, is not compiled, and the starters of the two rigs an untagged
build can link, internal/testpg's `URL` and internal/tests3's `Start`, have no caller in the rows'
packages. At main the pull took 7 to 8 s of each run (jobs 140853846659 and 140850239615, of runs
46104362970 and 46103162044). A row that comes to need a test image brings the step back.

## The envoy-infra module, its own workspace and its live tests

The envoy-infra Pulumi plugin's module (packages/envoy/infra). It is not in the root go.work:
its own go.work binds it and packages/envoy, so Pulumi's requirements never move the versions
the Envoy binaries and the daemon build with, and every go command of ci-job-envoy-infra-go.yaml runs in that
workspace. Two jobs call that file
(.github/ci-notes/ci.md#two-jobs-that-call-one-file).
envoy-infra-build checks the module's format, vets it, the files behind the live-test tags
(pulumilive, natslive) included, as linux and as darwin compile them, and runs its unit tests
under the race detector: builds, vets and fast tests, which a pull request runs (3.0 minutes).
The unit tests start no container. envoy-infra-go runs the natslive files against real
nats-server and Postgres, on testnats.Image, testnats.HubImage and testpg.Image, pulled first
for the reason .github/actions/pull-test-images gives: a slow suite (14.0 minutes at the 90th
percentile as the one job it was), held back behind its `envoy_infra_go` output
(.github/ci-notes/ci.md#how-a-slow-suite-is-held-back-on-a-pull-request). That step runs only
the tests the tag adds, one call per package: envoy-infra-build's "Unit test envoy-infra" step
runs every untagged test of core, seed and gcp, so each call takes its -run from
.github/scripts/go-tagged-tests.sh, which reads the names off the source at run time, and
the TAG_RUNS entry of .github/ci-gates/envoy-infra-go.py holds envoy-infra-build's filter to every
file the natslive step reads, so a change that starts the tagged run starts the untagged one with
it. The step runs
packages/envoy/infra/scripts/natslive.sh with those three packages as its arguments, and it runs
them at once: each waits on real servers rather than computing (core 0.44 of one core, gcp 0.66
of one, of the runner's four), so in series they took 239, 1 and 400 seconds with three cores
idle (run 45950904157, job 140346269806), and together the step took 291 (run 45994063273, job
140489290342, whose packages were 256, 2.5 and 268 seconds). Every
pattern is read before any run starts, so a refused list fails the step with no run to orphan;
each run's output is printed whole under its own heading as that run ends, and the script fails
naming each package that failed. Each go test's -timeout is 25m, which fires before the runner
cancels this job at its 32 minutes, so a hung test prints the dump that names it. A script and
not a run: block, because what a script runs cannot be read line by line: one reading of it is
pinned by its SHA-256 in a file in `.github/scripts/audited-scripts/`, such as `race-unit.sh.json`,
and both go-test-step-expansion.py and check-ci-filters.sh's TAG_RUNS rule read the step through
that one reading. The gcp natslive tests pull no image: they install helm,
nats-server, the config reloader and the exporter with go install, at the versions the clustered
hub runs, and render the bundled chart from the path in the hub's registration.
The per-target compile runs in the lint job's notices step.

## The checks whose subject is text: each module's internal/textcheck package, the Dispatch

The checks whose subject is text: each module's internal/textcheck package, the Dispatch API's
static source checks, which read the module's own source, and the two pure pins of
packages/daemon's supervise table. None of them opens a database or starts a container, so the
job carries no service and no `bun install`, and the three Go lanes (daemon-go, envoy-go and envoy-infra-build) leave those
packages, those tests and those two pins out of their own runs
(.github/scripts/ci_job_reads.py builds both sides). Its filter names the trees those tests
walk, so it is selected often, which is why the job is kept this cheap: five `go test` calls —
the four that preceded the supervise pins take 4 minutes 4 seconds with an empty build cache,
and the pins' call adds about a quarter more cold time
(.github/workflows/ci-job-text-checks.yaml's header).

## The race lane: what it runs, why it is three jobs, and what is not in it

The race lane: delivery (its intake handler reads the routing settings the poll loop
publishes, from NATS's delivery goroutine), the Dispatch store (the pool's one-connection
guard, and the hold mark of its own each concurrent read takes), the bus (two connects on one
SOCKS5 dialer record each dial's error in one record and read it back,
TestConnectsSharingADialerRecordItsLastError), the listener, where the role claim watcher, the
session and interest watchers and the request handlers meet, with the role claim view, its
lock and its epoch in the registry store and the watchers' completeness and rescans in kvwatch
(INFRA-141), the session cache, whose reads take its shared lock beside watcher writes and the
expiry timer's callback as kvwatch's resume point is read while a replaced watcher still
applies, natscred, whose service keeper probes with the connection's options while
internal/bus may be setting its handlers (natscred/probe_race_test.go, which only the race
build compiles, so this lane is its one run), the NATS auth service
(internal/cipher/natscallout), which starts a goroutine per request from nats.go's delivery
callback, counts those waiting for a decision slot and waits them out at Close, the sign-in
code flow (internal/oidc), whose sign-ins and refreshes use one shared x/oauth2 config at the
same time (TestCodeFlowGrantsUseTheDiscoveredConfigWithoutARace checks that use for a data
race), the Dispatch API and the document service - all under the race detector. A read
that walks a live document without its lock races the room's peers, which no ordinary run
shows: envoy-go's unit-test step runs without -race (LEGION-499). The lane sits beside
envoy-go because -race runs these packages several times slower, and each job carries a
package deadline of its own, since go test's ten-minute default is a whole package's.
envoy-go runs none of these packages plain any more (INFRA-1408) but the NATS auth service,
whose skips its unit legs count, and the test NATS servers, whose untagged run envoy-go-natslive's
natslive step takes its -run from (`.github/go-legs.yaml#twice` and
`.github/scripts/ci_job_reads.py#ENVOY_RACE_AND_PLAIN`): its unit legs leave out every other
package the lane runs, each package under a tree's directory among them, since
`.github/scripts/ci_job_reads.py#hold_envoy_legs` refuses a package added under a tree that no
race leg lists (`unlisted` would otherwise run it plain); and the one other plain run it keeps
of them is the step named "Test what the race build cannot run at all or at full size"
(envoy-go-race-impossible) and, for the rows that a load on the runner can fail, the step "Test
the xid window rows, the API's issue-list bound and the auth service's storm, alone"
(envoy-go-alone), which run the handful of assertions the detector makes impossible or shrinks
and nothing else.

The lane is three jobs: envoy-go-race (delivery, the Dispatch store, the bus, the listener,
the registry store, the session cache, kvwatch, natscred, the NATS auth service, the sign-in
code flow and the test NATS servers), envoy-go-race-api and envoy-go-race-docs, whose notes,
.github/ci-notes/ci.md#why-the-document-service-runs-alone-under-the-race-detector,
say why the document service runs alone.

api sits apart, on a runner of its own, because isolation is what made it fast: sharing a
runner, the race binaries contended for the four vCPUs, and alone api fell from 1099.487 s to
746.718 s. The packages left in envoy-go-race shared one runner until their sum, about 4,000 s
of package time over four slots, set that job's 20 minutes; they now run in six legs, a runner
each, the listener's tests split over two of them and the Dispatch store's over two more
([why](#why-envoys-go-tests-run-in-legs)). Running a heavy package apart also reads its seconds
as its own job's, and leaves the others' numbers standing when one is red.

envoy-go-race-api's tests drive the Dispatch store, so its job carries the lane's Postgres
service.

pmdoc is not in this lane: its tests run plain only, in envoy-go's unit-test step
(INFRA-1408). It sat here because LEGION-571's flakes - pmdoc's own under -race and load, not
a race in production code - cost three review rounds when nothing ran the package under -race
before a PR claimed it. Its product code is still race-instrumented wherever a race job
compiles it, since envoy-go-race-docs imports pmdoc; what went is the second, race-built run
of pmdoc's own tests.

Of this lane's jobs, envoy-go-race-api alone installs Bun: the API's
TestAReadingIsAChildNodeOfTheDecisionItReads runs this tree's dispatch command under it. pmdoc's
Go tests read committed fixtures without Bun; the fixture check and the differential that uses the
browser editor run in envoy-go-build. The delivery, bus, natscred and auth service tests run NATS
in the test process (internal/testnats), so no job here needs a container runtime of its own.

Delivery, the Dispatch store, the bus, the listener, the registry store, the session cache,
kvwatch, natscred, the NATS auth service, the sign-in code flow and the test NATS servers share
this runner. The
Dispatch store's tests take their databases from
`packages/envoy/internal/dispatch/store/store_test.go#testDatabaseURL` and delivery's from storetest.Open
(`packages/envoy/internal/dispatch/store/storetest/storetest.go#Open`), each of which reads
DISPATCH_TEST_DATABASE_URL and skips without it, and
`packages/envoy/cmd/listener/dispatch_resolution_test.go#migratedDispatchDatabase` gets its database through internal/testpg, so the
job carries the lane's Postgres service; the registry store itself is the NATS KV view, and
natscred's, the auth service's, the code flow's and the test NATS servers' tests open no store,
so they need none.

## The mention sender's claim model alone, on a runner of its own

The mention sender's claim model alone, on a runner of its own: its search takes every core
the runner has for as long as it runs, which beside envoy-go's other steps would put its
minutes on theirs and theirs on its deadline. Its rules' test opens the store, so the job
carries a Postgres service.

## Why the document service runs alone under the race detector

The document service alone, under the race detector, with a deadline of its own. It is by far
the slowest package of the race lane - 1773 s of the 1842 s the first step of envoy-go-race
spent on main at 14d907b6 (job 123461966609) - and sharing a 30-minute step with the other
five groups left it no headroom: that step died on go test's own deadline at job 123503246603.
Its own filter is the closure of this one package, not packages/envoy/**, so a change
elsewhere in the module does not start this job. No Bun: no test file here runs it. It runs
under -race because a read that walks a live document without its lock races the room's
peers, which no ordinary run shows
(`packages/envoy/internal/dispatch/docs/live_read_race_test.go#TestReadsOfALiveDocumentRunBesideItsPeers`,
LEGION-499).

The same run is the package's run under Go's cleanup detector: GODEBUG=checkfinalizers=1 makes
the runtime report a cleanup or a finalizer whose closure or argument reaches the object it is
attached to, a cycle that keeps that object alive for the life of the process, and that is the
defect that held this package's memory (dispatch://INFRA-1085). This is the only package of the
repository that registers a cleanup, so no other job needs it. The detector is the runtime's own
bookkeeping and runs beside the race detector in one process, so no job runs the package again
for it: the job envoy-go-docs-finalizers that ran all of its tests a second time, plain, for this
detector alone (994.286 s, job 137289139624, against 1770.949 s for this run, job 137289139255)
is gone.
The package's TestMain count of the services its tests left alive, which that job ran with -v
to print, prints here too, since -json streams the binary's own output (`docs: 1286 services
built, 0 still alive` in job 137289139255), and fails the run as it did there. What the race
build cannot run or runs shrunk runs plain, under the cleanup detector too: the room-memory bounds,
the upload past the decode cap, the settlement that stamps more blocks than ygo's default queue
and the full-size render-reuse storms in envoy-go-race-impossible's step "Test what the race build
cannot run at all or at full size", and the xid window tests, whose gap bound only a plain build
judges, in envoy-go-alone's step "Test the xid window rows, the API's issue-list
bound and the auth service's storm, alone", on a runner nothing else loads.

## The real-process memory tests, and why they are a job of their own

The real-process memory tests (packages/envoy/cmd/dispatch, LEGION-481) start Dispatch processes,
drive them over HTTP or the document websocket and measure resident memory from /proc or live
heap from the collector's trace. The suite once took envoy-go red at go test's default ten-minute
deadline (run 37116639565). The tests build only under the `memory` tag, so envoy-go's unit
run leaves them out and this job runs them with a deadline of its own. It runs
only the tests the tag adds: `-tags memory ./cmd/dispatch` would run the package's untagged
tests a second time, envoy-go's unit step having run them already, so the -run comes from
.github/scripts/go-tagged-tests.sh, which reads the names off the source at run time. The
assignment is a line of its own: under bash -e it carries the script's exit status, so an
empty or refused list fails the step instead of running -run "", which matches every test.

The called file's second job, dispatch-memory-cistore, runs the CI store's memory test the same
way, under the same tag and with its -run from the same script. The test, in
packages/envoy/internal/cistore/heap_bound_test.go, fills a CI bucket of 53,232 and then 106,464
records of 116 check runs each, 3.3 GB on disk, on a NATS server it runs in a child process, and
reads the store's live heap and the test process's resident memory at each count. Its bucket
would hold up envoy-go's unit leg, which runs the package's untagged tests in about 25 s, for
minutes. Its fill fits ubuntu-24.04-arm, with 4 CPUs, 16 GB of memory and 14 GB of disk for a
public repository, so the job runs on that runner, as dispatch-memory does, with no Postgres
service, which the test does not use. It runs beside the server's memory tests rather than after
them: run one after the other in one job, the two steps took dispatch-memory to a median of 10.1
to 10.4 minutes in merge groups, over the 10-minute aim, and the CI store's step took 94 s of
that (dispatch://INFRA-7847).

## The Dispatch server's two-process tests

The two-process tests (packages/envoy/cmd/dispatch/multiprocess_test.go, INFRA-66): each row
starts two real envoy-dispatch processes against one Postgres and one NATS - which is what
production runs - and drives them over HTTP, their own logs and NATS's own consumer and
stream reads. They build only under the `multiprocess` tag, so envoy-go's unit run leaves
them out, and they are a job of their own for the reason dispatch-memory is: envoy-go's unit
step runs under go test's default ten-minute package deadline, which the memory tests
already took red at 600 s (run 37116639565), and one row here waits out a durable hand-over
or a maintenance loop's tick, tens of seconds each. Each row's NATS runs in its own test
process (internal/testnats), so the job needs no container runtime of its own. It runs only
the tests the tag adds: `-tags multiprocess ./cmd/dispatch` would run the package's untagged
tests a second time, envoy-go's unit step having run them already, so the -run comes from
.github/scripts/go-tagged-tests.sh, which reads the names off the source at run time. The
assignment is a line of its own: under bash -e it carries the script's exit status, so an
empty or refused list fails the step instead of running -run "", which matches every test.
The rows run beside each other, up to the package's eight process slots at once
(cmd/dispatch/process_slots_test.go): run one after another they took 13 minutes, nearly all
of it waiting, with the runner's four cores 91% idle.

## The two-build tests (packages/envoy/cmd/dispatch/twobuild_*_test.go): each row starts

The two-build tests (packages/envoy/cmd/dispatch/twobuild_*_test.go): each row starts
an envoy-dispatch of an earlier build and one of this tree against one Postgres and one NATS,
which is what a rolling release runs, and drives each build's CLI, stored documents, document
socket and bus traffic against the other (cmd/dispatch/README.md, "Two builds at once"). They
build only under the `twobuild` tag and are a job of their own for the reason
dispatch-multiprocess is: a row waits out durable hand-overs and settings polls, tens of seconds
each, and the earlier builds are built here first. Most rows run the previous build, the newest
legion-envoy-v* release in the history of origin/main, or the commit a dispatch names
(#a-dispatch-that-names-a-previous-build-runs-the-two-build-job-alone); build-dispatch-build.sh resolves it,
which needs main's history and the release tags, and builds it from `git archive`. The job checks
out its own commit alone and then fetches main and the release tags with their history but none
of their files (`--filter=blob:none`), which `git archive` fetches for a commit when it builds it:
the whole repository, 3,242 branches and 3,710 tags on 2026-11-23, took the checkout to its
2-minute budget in three merge groups that day (the workflow's comment has the numbers).
The first-rollout row runs the first-rollout build instead, the newest release before the first
that registers its schema numbers: the job pins it by its commit (FIRST_ROLLOUT_COMMIT), the
resolve step fails when its tag, legion-envoy-v30.20.2, names another commit, and the job builds
it the same way.
Each build is cached by its commit and the hash of the script that built it. The script removes
the archive it built in (src/) once it has copied the parts out, since the test reads only those
parts, so the entry holds the build alone. The `!<dir>/src` line the cache steps' path lists
carried before left nothing out: actions/cache resolves its list with @actions/glob and
`implicitDescendants: false`, so `<dir>` yields that one directory and tar archives it whole (a
round trip of a `!` line under a listed directory kept every file it named: run 45722872215, job
139585272669). The job restores each and
saves neither: .github/workflows/ci-caches.yaml's dispatch-builds job builds both on a push to
main, and again when release-envoy-listener.yaml has tagged a release (it dispatches
ci-caches.yaml with `only: dispatch-builds`), and saves them in main's scope, which every pull
request and merge group reads; its dispatch-builds-superseded job then deletes main's older
entries of each build and every entry of it on any other ref. The job saved them itself before,
in the scope of its run's own ref, where a merge group's entry is read by no later run and a pull
request's by that pull request alone: on 2026-11-23 25 such entries held 12.2 GB of the
repository's 25 GB cache and main held none, and on 2026-11-22 308 of 351 successful jobs built
the previous release again (107 s at the median, against 11 s to restore it). A run that resolves
a release main holds no entry of (one tagged minutes ago, or an older one a pull request's merge
base still names) builds it. Each row's NATS runs in its own test process (internal/testnats), so the job
needs no container runtime of its own. Then the browser half
(packages/dispatch/e2e/cross-build.multiprocess.e2e.ts), which runs twice: the browser suite's
two-process mode with Dispatch B run from the previous build's envoy-dispatch and web dist, then
from the first-rollout build's, and each direction's page served by one build against the other
build's server. Playwright installs as it does for dispatch-browser-multiprocess, and the rows
get a database of their own, since they truncate it. The called file's dispatch-two-builds-same
job also runs the Go suite with this tree's own build as the previous build, beside this job and
not after it, on the runs its own `if:` admits (that job's comment says why).

## Why the two-builds jobs restore go-envoy-test

Both jobs of ci-job-dispatch-two-builds.yaml restore go-envoy-test and save nothing, as
envoy-go-claim-model and dispatch-browser.yaml's multiprocess job do. setup-go's own cache is off,
so without a restore their Go steps start on an empty module cache and an empty build cache.
When the two earlier builds come out of their own cache entries, the ceiling step's
`go run ./internal/dispatch/store/cmd/connections` and the twobuild test step are the first
go commands of the job, and they download and compile the set from nothing. In the 10 green
merge groups after 2026-11-24T08:40Z, the ceiling step (then called the sizing step, which
also restarted the service) took 27 s, against 2 s before, when
the previous build's compile had filled the caches first. In the dispatch-two-builds job of run
45360231949, the two steps printed 16 and 67 `go: downloading` lines. Each push to main fills
go-envoy-test with `go test -count=1 -run '^$' ./...` over the envoy module, which builds the
test binary of every package and runs no test, so it holds what both steps build. Measured with
`go list -deps -test -tags twobuild ./cmd/dispatch ./internal/dispatch/store/cmd/connections`
at main 1b636f3193e, the steps need 626 packages of 80 modules, and `go list -deps -test ./...`
holds every one. go-envoy's build of the listener and natsd lacks 485 of the packages and 53
of the modules, so a restore of go-envoy would still download and compile most of the set. The
restore is a read of an entry that already exists: it adds no bytes to the repository's cache.
dispatch-two-builds-same's "Build this tree as the previous build" reads the same caches: the
modules and the compiled dependencies match, while the tree's own packages, built from the
script's `git archive` directory, compile again, since without -trimpath Go keys a package
outside the module cache on its directory.

## Why the envoy lanes with a database restore go-envoy-test

dispatch-memory and dispatch-multiprocess restore go-envoy-test and save nothing, as the
two-builds jobs and envoy-go-claim-model do; envoy-go-race and envoy-go-race-api restored it too
until go-envoy-race, which holds the same modules, the ceiling program's objects and their race
objects, took its place for them (.github/ci-notes/ci-caches.md#the-envoy-race-lanes-family). Until they did, they
restored no cache at all, so their first go command, the ceiling step's
`go run ./internal/dispatch/store/cmd/connections`, downloaded 17 modules and compiled the store
from nothing: a median of 19 to 20 s of the step in each (16 to 23 s), against 1 s in envoy-go,
which restores the entry (20 green merge groups of 2026-11-25, 18:43Z to 22:37Z). The tests
after it downloaded more: 66 modules in dispatch-memory's memory step, which then compiled for
44 s before its first test ran (job 139546656768), and 101 in envoy-go-race's race step (job
139546656393). Each push to main fills the entry with the test binary of every package of the
envoy module, so it holds every module those steps download and the plain objects of every
package they build. The two plain jobs build cmd/dispatch's tests under `-tags memory` and
`-tags multiprocess`, so they reuse the entry's modules and the objects of the packages the tag
leaves as they are; the two race jobs reused its modules, and the ceiling step's plain `go run`,
since a `-race` build compiles every package again, which go-envoy-race now gives them. The
restore costs the entry's download: 17 to 21 s in envoy-go on the same arm64 runner (12 jobs of
that window, before #5600 took the module zips out of the entry, 676 MiB at 2026-11-26T02:56Z).
dispatch-memory-cistore, which has no database, restores the same entry for the same reason: its
CI store test compiles internal/cistore and nats-server under `-tags memory`, which the entry's
modules and plain objects hold.
envoy-session-stall restores go-envoy, 192 MiB in 1 to 4 s, after which its ceiling step
downloaded 9 modules and its tests 2 and none, fewer seconds than go-envoy-test's larger download
would add, so it keeps go-envoy; envoy-go-race-docs, which kept go-envoy for the same reason,
restores go-envoy-race now.

## The server-change soak

The server-change soak (packages/envoy/cmd/listener/server_change_test.go, INFRA-547): it
drives two real envoy-listener binaries over a three-server NATS cluster, with a session
stand-in moved between the servers by lame-duck shutdowns and forced kills and three senders
publishing through the listener, and holds every message to reaching its session or failing
its sender. It builds only under the `serverchange` tag, so no untagged run of the package
builds it, and it is a job of its own because it is slow and serial: it sends for at least a
minute and waits out each server's restart and the JetStream catch-up after it, which, beside
the listener's other tests, would hold up the job that runs them - envoy-go-race, which runs
cmd/listener under the race detector, where it would be slower still. It runs only the tests
the serverchange tag adds, since envoy-go-race runs the package's untagged tests already
(envoy-go's unit legs leave cmd/listener out, .github/go-legs.yaml putting it in race legs 1 and
2 for the lane to run under the detector): the
-run comes from .github/scripts/go-tagged-tests.sh, which reads the names off the source at
run time, so a second serverchange test added later runs here instead of being left out of a
hand-written list. The assignment is a line of its own: under bash -e it carries the script's
exit status, so an empty or refused list fails the step instead of running -run "", which
matches every test. The cluster runs in the test process (internal/testnats), so the job needs
no container runtime and no database.

## The secrets broker's two-process tests

The two-process tests of the secrets broker (packages/envoy/cmd/cipherd/multiprocess_test.go,
INFRA-236): each row starts real cmd/cipherd binaries against one Postgres - which is what the
broker's Deployment runs once it carries more than one replica - and drives them over real
HTTP and their own logs. They race one refresh token and one device code against both
processes, migrate one empty database with both at once, prove a retag read by one process is
enforced by the other through the reread fan-out, and signal a process to watch it fail
readiness while it serves a request out past the old shutdown budget.

They build only under the `multiprocess` tag, so envoy-go's unit run leaves them out, and
they could not run there in any case: that step runs under go test's default ten-minute
package deadline, which the memory tests already took red at 600 s (run 37116639565), and the
rows here wait out a migration race, a ten-second fan-out window and a twelve-second drain,
tens of seconds each. A job of their own rather than a step in dispatch-multiprocess, whose
Postgres service and shape this copies, so that each runs only on what it reads: the broker's
closure (broker_multiprocess) shares little with the Dispatch server's
(dispatch_multiprocess). They need no NATS and no test-container pull - the broker starts
nothing in a container - so neither step is here. The step runs only the tests the tag adds:
`-tags multiprocess ./cmd/cipherd` would run the package's untagged tests a second time,
envoy-go's unit step having run them already, so the -run comes from
.github/scripts/go-tagged-tests.sh, which reads the names off the source at run time. The
assignment is a line of its own: under bash -e it carries the script's exit status, so an
empty or refused list fails the step instead of running -run "", which matches every test.

## What formal-models runs

The select job builds the Go command, validates the manifest, runs the fixed-seed fixture
simulation once with the pod's arguments, and prints the selected matrix. The tools module's
unit tests run in text-checks, not here. Model selection compares paths with
[the router's base](#the-commit-a-change-is-measured-against), uses the dispatch's model
IDs, or selects every model. A change to a Go comparison's package or import selects the
model too. When `go list` cannot resolve a comparison's packages, select includes that model
and prints why. An empty matrix skips the legs. Like every job ci.yaml calls, the select job ends
with its ci-ok report.

Each entry of the selected matrix runs in a leg of its own.
A model has one entry, or, where its depth has `legs`, one entry for each leg, which runs with `--leg <name>`.
The `ci` legs use the bounds and seeds in the manifest and time out after 25 minutes with setup included.
Deep legs time out after 350 minutes;
the simulator draws and reports a fresh seed and deep input families use `GITHUB_RUN_NUMBER`
to choose a shard. One leg's failure does not stop the others.

The leg passes `--enforce-limit` at both depths. If a model reaches its limit for that
depth, the command stops its runs, reports the limit, and fails the leg. A run in a pod
or on a person's machine omits the flag, runs each check to its end, and reports each
model's time against its limit.

Quint legs run simulation and exhaustive TLC where the manifest calls for them. Only a
leg that needs Java installs the pinned JRE and Apalache. Lean legs restore elan and
check their proofs and axioms. The matrix starts PostgreSQL only for Go tests that need it
and installs Bun only for a generator that needs it. The command prints its summary to the
log and to the Actions step summary, and uploads the Go test events on failure as well as
on success.

All jobs run on the standard `ubuntu-24.04-arm` runner. The limit is 25 minutes for the
select job and 25 minutes per selected model's leg at `ci` or 350 minutes at `deep`.
Standard runners in this public repository cost $0 in runner charges.

## The Lean model of the airlock, and why its fuzz run is two minutes

The Lean model of the airlock and the Go code it covers: the model is built, the axioms the
theorems Axioms.lean names rest on are printed and held to the three Lean's own kernel admits, and
FuzzAirlock drives Validate, Decide and Rewrite against the model's program, so a change made
on one side and not on the other fails here rather than in production.

The `ci` depth fuzzes for two minutes because that time counts against the model's five-minute
limit, which the required CI leg enforces with `--enforce-limit`. The deep run fuzzes for 1,800 seconds.
The leg restores the Go fuzz corpus at both depths and saves it only at deep depth on main.
Nothing prunes older corpora:
[the two fuzz corpus families](ci-caches.md#the-two-fuzz-corpus-families) says how GitHub evicts them.

## Why the container smoke test is a job of its own

The container smoke test, the envoy-infra plugin's live tests, and the image both run. Its own
job, gated on envoy_smoke: the image is built from the Dispatch SPA and the Bun workspace as
well as the Go sources, so a Dispatch-only change changes the image and must smoke it, without
running envoy-go's whole Go suite. When the smoke lived in envoy-go, PR #1562 (packages/dispatch
only) skipped envoy-go and never smoked the image it changed (run 36494702052).
.github/scripts/check-image-trigger-paths.sh fails the build when envoy_smoke misses a file the
build reads.

## What the local end-to-end job runs

packages/envoy/scripts/e2e-local.sh: signed GitHub fixtures and a direct message through a real
listener and NATS, every frame rendered by both inbound renderers (renderInbound and Go's
Deliverer.Text) and checked against the acceptance contract.

## The session stall suites, the session state rig and the live Dispatch stack

The session stall suites (INFRA-548): each freezes a session's NATS path behind
envoy-client's stall proxy (test/stall-proxy.ts) on a real natsd and listener, which
test/envoy-stack.ts starts (this job links both once, below), and holds the client to a
reconnect within 60 s: envoy-client's shared connection options on their own, then the real
pi-envoy extension and the real claude-envoy channel server on consumer delivery, each
subscribing its relay subject again on the new connection, registering a new epoch, and showing
the message sent while it was cut off once. They run only with LEGION_E2E_ENVOY_STACK=1,
which only this job sets, so the envoy-client, pi-envoy and claude-envoy jobs, which set up no
Go, skip them.

The session state rig (dispatch://INFRA-392) runs on the same stack and needs no agent: it
SIGSTOPs a child process carrying envoy-client's own registration and heartbeat and holds the
listener to `unresponsive` — the role claim kept, the send stored — until the gone horizon.
Its longest property waits out that horizon and one reaper pass: the role claim reaper runs
at ENVOY_ROLE_CLAIM_REAP_INTERVAL, which the rig sets to two seconds, so the suite costs the
horizon rather than the five minutes that reaper's own default would cost it.
The live Dispatch-stack suite rides this job too (dispatch://INFRA-1727). It builds
packages/envoy's ./cmd/dispatch, makes a database of its own on DISPATCH_TEST_DATABASE_URL and
runs the real `dispatch` CLI against that server (packages/envoy-client/test/dispatch-stack.ts),
so it needs a PostgreSQL and a Go, which this job is the only envoy-client lane to have: the
envoy-client job sets up neither, so a suite gated on LEGION_E2E_DISPATCH_STACK would skip
there for ever. The filter envoy_session_stall already selects packages/envoy/** and
packages/envoy-client/**, so the suite brings no new path into this job's closure.

Each of these suites, the role topics and CI-result suites and the role takeover smoke beside
them starts a stack of its own (test/envoy-stack.ts, test/dispatch-stack.ts,
test/ci-results-stack.ts, packages/pi-envoy/scripts/smoke-role-takeover.sh): its binaries built
into a scratch directory of its own that also keeps its servers' state (natsd and the listener
for the Envoy stacks and the role takeover smoke aside, below), its servers on ports the kernel
chose for them, and each Dispatch server and the CI-result stack's brokers on a database of
their own. They share the checkout, the Postgres service and the Go module and build caches.
Most of each suite's time is a real window or timer it is about (nats.js's ping and dial timers,
the listener's live window, gone horizon and reap interval): as one step after another the
thirteen were 628 s of the job's 673 s median (31 green merge-group jobs, runs 46065919629 to
46103162044, 2026-11-27 and 28), and over the ten of them that ran on 2026-11-27 the runner's
four cores were 9.6 to 10.5 % busy (vmstat every 5 s, four jobs of probe run 46024057392). So
the job queues them through the harness pool (#the-harness-pool), and its wait step is their
verdict.

The go-envoy entry holds no objects of ./cmd/dispatch, of the NATS auth service or of the four
commands the CI-result stack builds (./cmd/cipherd, ./cmd/dev-oidc-issuer, ./cmd/dev-proxy-stands
and ./cmd/cipher), and each suite that runs one builds its own, so the first build of each in a
run compiles it. One step after another, only the first suite that built each paid that compile:
22.6 s to the first Dispatch suite's first row against 5.9 s for the next (job 140522567454), and
49.5 s to the first CI-result suite's first row against 11.3 s for the second (job 140850240061).
Queued in the pool, the four Dispatch suites of 2026-11-27 started within 16 s of each other and
each compiled ./cmd/dispatch again (66.8, 31.2, 16.3 and 16.6 s of CPU, job 140590752284), and a
compile beside the suites shares the processors with rows that read real clocks. So the job
compiles each command once, before the pool starts any suite, ./cmd/ci-report and ./cmd/spec-check
among them, which the fixture CI job's suite builds beside the CI-result stack's four.

natsd and the listener are linked once as well: the step "Build natsd and the listener the
Envoy stacks start" links both into the directory LEGION_ENVOY_STACK_BIN names. The steps for the
four stall suites, the newer-subject delivery suite and the role topics (test/envoy-stack.ts) and
the step "Role takeover smoke" name the same directory, so each starts the two binaries and builds
nothing. A link in each suite would share the processors with rows that read real clocks, as a
compile does.

The suites are queued longest first by each suite's wall in the pool after that build, so that
the shorter ones fill the other cores around the longest. For ten of them that wall is the
median of six jobs of probe run 46030395172: the smoke 117 s, envoy-client's NATS stall 107 s,
the session state rig 88 s, claude-envoy's stall 77 s, the broker credential tests 30 s (27.5 to
49.9 s, queued ahead of pi-envoy for that longest reading), pi-envoy's stall 32 s, the comment
mention 17 s, the design-gate advice 9 s, the keyed resend 8 s and the moved-approval advice 7 s.
The three that joined the job after that probe are placed by their walls in job 140859710731:
the CI-result suite 56.3 s, queued after claude-envoy's stall, and the role topics 16.4 s and the
refused result 17.0 s, queued after the comment mention. The result-role suite joined the job
after that job and has no wall measured in the pool yet; it is queued last, after the
moved-approval advice, the suite whose rows it is built like. The fixture CI job's suite
(ci-report.live.test.ts and ci-report-long-output.live.test.ts in one bun test) took 30 s as a
step after the CI-result suite in run 46101801634, and is queued after the broker credential
tests.

## What the refill live proof shows

packages/envoy/scripts/e2e-refill.sh, the refill live proof (INFRA-261): on a real listener
and a NATS server of its own, the listener keeps its copy of a bucket while it reads the
bucket again, and refuses its two list routes, with no active-sessions sample, while it cannot
stand behind that copy. The job runs every scenario of the script: reread, interrupt (stop
and restart), recreate-live (both shapes) and refuse.

## What the ci-filters job holds every filter and every workflow file to

Holds the table every filter is computed from to ci.yaml - every gate a filter the changes job
hands on to a real job, every go command a job runs claimed, every pin and citation still found -
and computes every filter the way the changes job does, recomputing each Go job's closure with go
list (.github/scripts/check-ci-filters.sh). When the changes job's computation fell open for a
cause of the engine's own (a go command, a gate file, a //ci: line), every filter selects this job
and it fails for the same cause; a fall-open from the Bun install or the TypeScript listing, which
this job does not run, leaves it green, and the lint job's readers are what turn the run red. go
list runs with GOPROXY=off over an empty module cache, so that check needs Go but downloads no
module. The tag sets of the darwin vet steps come from .github/scripts/go_build_tags.py, whose go
list runs with GOPROXY=off too, over the job's own module cache. A run fails naming each file of
the tree it changes, a checksum a go command writes into a committed go.work.sum among them, but
those its mode writes: each workflow ci_job_reads.py's PUSH_WORKFLOWS names for `write`, and the
filters and the .inputs file beside them for `generate`. The job's next step,
.github/scripts/testcontainers_links.py, lists the commands and self-starting test binaries of the
daemon and envoy modules with their third-party packages, so it downloads the modules they need
into the runner's empty cache: 236 modules, 368 MB of zips and 17 s on a devbox. The job restores
no cache. It also holds every workflow file to 64,000 bytes and to what GitHub's own parser reads
(.github/scripts/check-workflow-files.sh), which .github/workflows/workflow-files.yaml runs a second
time, in a file small enough to start when this one is too large to.

It also holds every step a filter gates that names a declared script to a Run that cites it: rule
4's script half in .github/scripts/check-ci-filters.sh's header says how a step names a script.

## What the proof editor's offline proof shows

The proof that no install of this repository fetches the proof editor's upstream sources over
the network: a frozen install runs behind a proxy that answers HTTP 504 for the hosts of the
old `github:sjawhar/proof-sdk` route, pinned to a commit, and the job fails when the proxy's log holds a
single refusal. The steps, and why those hosts, are in the called file.

## Why the worker-image job grants every scope the called workflow declares

GitHub refuses a run whose calling job grants less than the called workflow's jobs declare,
whatever their `if:`
(.github/ci-notes/release.md#why-the-worker-image-call-declares-every-scope-worker-imageyaml-names
says the same): its workflow-level block
(the build's packages: write, and the actions: read and checks: write of its ci-ok-report
step) and its `attest` job's id-token and attestations: write. A merge-group run skips `attest`,
whose `if:` requires `github.event_name != 'merge_group'`
(.github/ci-notes/ci-job-worker-image.md#why-a-merge-group-pushes-and-attests-nothing), and,
passing no `attest_digest`, leaves it empty, so the build job runs.

## Why the browser image's build runs on a merge group too

The browser image's build: ci-image-build.yaml builds .github/docker/browser.Dockerfile and
pushes it when the package does not already hold an image built from it. Unlike the worker-image
job, which runs on a merge group alone
(.github/ci-notes/ci-job-worker-image.md#why-the-job-runs-on-merge-groups-only), this job has no
event term: it runs on a merge group too, so the image a
merged head's `container:` jobs pin — the shard and alone jobs of
.github/workflows/dispatch-browser.yaml — is built from that head.

## Why the browser-image job grants every scope the called workflow declares

GitHub refuses a run whose calling job grants less than the called workflow declares,
even if a job that needs the scope would skip.
The browser-image and pgvector-textsearch-image callers grant `contents: read` for checkout
and `packages: write` for the build and publish jobs.
The `prepare`, `build` and `publish` jobs need `actions: read` and `checks: write` for the ci-ok
report step that ends each job.
The `attest` job needs `id-token: write` and `attestations: write`.
It runs after a successful publish even on a pull request, because a later push pins the digest
from that run in .github/ci-images.yaml.

## Why the pgvector-textsearch image build has its own filter

.github/ci-gates/pgvector-textsearch-image.py selects this build on pull requests and merge
groups. Its context is separate from .github/docker so its files do not change the browser
image's recipe hash. The filter covers the context, the workflow, the router, the filter
itself and .github/scripts/ci_images.py, which supplies the registered platforms and the recipe
hash every build leg writes as a label.
The `prepare` job reads the row once and compares the amd64 image config's label with that hash.
A row-only change does not prompt a build. The ci-images job checks that the row's digest
exists and that each registered platform carries the correct recipe hash.

Both image jobs call the same workflow to stay inside the reusable-workflow limit.
Each call passes its own Dockerfile, context and job ID. The concurrency key includes
the Dockerfile so one call cannot cancel the other.

## Why the CI images build on native runners

Each pgvector-textsearch build leg uses a runner of its own architecture: `ubuntu-24.04` for
`linux/amd64` and `ubuntu-24.04-arm` for `linux/arm64`.
Each leg pushes its manifest by digest and uploads the digest as an artifact.
The publish job reads both artifacts and creates one index. It reads the index digest from
Buildx's metadata, not from the mutable staging tag. It gives that digest the row's tag and
reports it for the next push to record. The attestation covers that index digest.

The browser build still uses one amd64 runner. Its row keeps the manifest digest, with no
index. Jobs that run the browser image all use amd64 today, while some jobs that run the
pgvector-textsearch service use arm64.
Standard hosted runners are not billed for this public repository.

## The merge window worker's image is built on every change to what it builds from

The merge-window-image job builds packages/envoy/docker/merge-window.Dockerfile, the image of the
merge window's conflict worker, into the runner's Docker and pushes nothing; the release builds
and publishes the same file (release-envoy-listener.yaml). The build runs the image's git probe,
so a git without `merge-tree --merge-base` or `--strategy-option`, which the worker's conflict
method runs, fails the pull request rather than the release. The job runs on a pull request and
on a merge group, with no lane label, whenever a file the build reads changes: its filter,
.github/ci-gates/merge-window-image.py, names those files by hand, and
.github/scripts/check-image-trigger-paths.sh proves it covers every COPY of the Dockerfile. That
check reads every COPY of a Dockerfile whatever stage a build stops at, which is why the worker
has a Dockerfile of its own: as a stage of packages/envoy/docker/Dockerfile, its build would owe
the Envoy image's whole input set, the web stage's among them. It runs on a standard runner,
which a public repository is not billed for.

## The pr-title job: what it checks, and why it posts nothing

pr-title, another check main's ruleset requires of this router, and with `ci-ok` and
`private-names` one of the jobs of this file named for a required check. A pull request's title, body and commit
messages reach main's squash commit, the generated release notes and GitHub's pages, and its
comments and reviews are public on its page, so this job checks them, and that the title is a
conventional commit subject, at every push to a pull request that is not a draft, when a
draft is marked ready, and on the merge queue's group. It holds no secret, so it checks the
rules check-private-names.sh spells; .github/workflows/private-names.yaml checks the same text
and the head's files with the deployment's own list, and reports `private-names` on each pull
request's head (.github/ci-notes/private-names.md).

It posts nothing: pr-title is this job's own check run, which GitHub puts in this run's own
check suite, where a check run created with POST /repos/.../check-runs under GITHUB_TOKEN
joins the Actions App's first suite at that commit instead, which has left a required check
green in another workflow's suite and the merge queue refusing to enqueue
(.github/scripts/post-check-run.sh's header holds those measurements). So no step here calls
that script, and the job holds no `checks: write`.

A merge group carries no pull request, only the queue branch it runs on, so find-pr-payload.sh
reads every pull request the group lands, the squash commits from main's commit under the group to
its head (#the-commit-a-change-is-measured-against), which .github/scripts/merge-group-entries.sh
lists: the one that branch names and each entry ahead of it, which the queue lands with the group.
It writes each in the shape check-pr-text.sh wants;
the check step's .github/scripts/pr-title-check.sh runs check-pr-text.sh over each, names each
whose text fails, and fails when any fails, so a group behind an entry whose title is no
conventional commit subject fails too. pr-title.yaml runs on an
edit alone, whose payload carries the pull
request, so a pull request that is opened, reopened or pushed to gets its
pr-title from this job, and a fork's head gets one too: a job's check run costs no token
scope, where a POST needs `checks: write`, which a fork's run's read-only GITHUB_TOKEN does
not carry. A dispatched run and a scheduled run carry
neither a pull request nor a group and have no text to check, so there the checkout and the check
are skipped and the job does nothing: it runs on them only so that GitHub evaluates its name,
`pr-title (dispatch)` or `pr-title (schedule)`, which no ruleset reads. Its `if:` is the draft
term alone, since the job runs on every event this workflow runs on. A job GitHub skips still posts
a check run, and a skipped one is a pass; GitHub does not evaluate the name of a job it skips,
so on a draft's run, which skips this one, the check run carries its `name:` expression's own
text and not `pr-title`
(.github/ci-notes/ci.md#why-a-dispatched-run-off-main-reports-under-names-of-its-own).

## What the pr-title job's scopes are for

What the two scripts this job runs, find-pr-payload.sh and check-pr-text.sh, read through gh, and nothing else, through
GitHub's GraphQL API, whose budget is apart from the REST one the rest of CI spends: the
pull request's commits, from GitHub's comparison of its base branch with its head, and the
commits of its base branch that touch .github/issue-key-cutoff (`contents: read`; the REST
compare route reads the commits instead when that comparison is short, as it is past 1000
commits), the pull request itself, its reviews and its review comments (`pull-requests: read`,
which find-pr-payload.sh's read of each pull request a merge group lands needs too), and its
issue comments (`issues: read`). The issue-key rule's releases and diffs are REST reads, made
only once that rule is active (`contents: read`, and `pull-requests: read` for the pull request's
files). No
`checks: write`, since this job posts no check run, and no `actions: read`, since it carries
no ci-ok-report step: CI_OK_EXEMPT holds it outside ci-ok's accounting (this file's env says
why).

## Why pr-title refuses a re-run attempt in a step of its own

A merge group is tested once: the queue builds a new group rather than re-running one, so
an attempt above the first checks a tree the queue is no longer waiting on. This job
therefore carries no `github.run_attempt == '1'` term, unlike every job of this file but
the verdict, and refuses such an attempt in a step instead. `ci-ok` carries that same step
for the same reason, and the two share the rule because they are the two jobs named for a
check main's ruleset requires: an `if:` can only take the job away, a skipped job's check
run is a passing required check, and a dead group must get a real failure rather than the
check concluded by nothing. It comes before the checkout because no step after it runs
once it has failed.

## What the pr-title job checks out

The job reads nothing of the tree but pr-title-check.sh, the find-pr-payload.sh and
check-pr-text.sh it runs, the gh-read.sh both of those source, the check-private-names.sh that
check-pr-text.sh runs, and, on a merge group, the merge-group-entries.sh that find-pr-payload.sh
runs, with the edited-migrations-base.sh that one runs and its fetch helper, so the .github cone
is the whole checkout it needs.

## What the pr-title check step maps, and how it runs its scripts

The step maps no secret: a merge group and a pull request's own events run that pull request's
workflow files, which could print one. PRIVATE_NAME_PUBLIC_ONLY=yes runs check-private-names.sh's
rules that the script spells, on every event, and refuses a term list it is handed (that script's
header). The deployment's own list is checked on each pull request's head and text by
.github/workflows/private-names.yaml, from main's copy of both scripts, under the check name
`private-names` (.github/ci-notes/private-names.md). The step runs pr-title-check.sh by the
checkout's own path, which runs the other two from its own directory, and check-pr-text.sh runs
check-private-names.sh from its own directory.

## The merge queue's cancel act. Main's queue builds each group on top

The merge queue's cancel act. Main's queue builds each group on top of the group below it,
so when a group fails, every group built on it can no longer merge: the queue takes that
pull request out and rebuilds the groups above it. That removal deletes the group's branch, so
.github/workflows/merge-group-removed.yaml force-cancels the removed group's own run, and the groups
built on the failed one keep their runners until the queue rebuilds them.

`cancel-started` runs at the start of every merge-group run, with no `needs:` so that it
starts at once, and it has one act: it cancels the groups of the same pull request the
queue has replaced, which test a tree that will not land. Its own queue branch names that
pull request (`gh-readonly-queue/<base>/pr-<n>-<parent sha>`), and
.github/scripts/merge-group-cancels.sh decides from it and the run list which runs those
are: the script makes no GitHub call and prints one `cancel <run id>` line per run to
force-cancel, in the order to act on them; its header says what it reads and why.

Each cancel is `POST /repos/{owner}/{repo}/actions/runs/{id}/force-cancel`, acted on in that
order. A force-cancel bypasses `if: always()` — the step of a running job is left skipped,
not run, measured on a probe run of this repository — so a force-cancelled run posts no
ci-ok, and its ci-ok job, which waits for every job of the run, is left unstarted or
cancelled rather than concluding one. That is what this act wants: a failing ci-ok on a
group the queue still holds could
take an innocent pull request out of the queue. The run of the front group, whose base is the
tip of main, posts that group's failing ci-ok from the job that failed, through the merge-group
branch of .github/scripts/ci-ok-report.sh, so the queue reads the verdict and rebuilds the
groups above it without waiting for the rest of that run. A group behind the front posts
nothing early: the queue takes its pull request out only once the groups in front of it have
ended, and a failing ci-ok makes the queue count the group as no longer building and build
another on it, which built 41 groups in 28 minutes behind one broken entry on 2026-11-22
(.github/scripts/ci-ok-report.sh's header). Its run's ci-ok job reaches its verdict at the end of
the run and holds a failing one until the group is the front, for the same reason
(.github/scripts/ci-ok-hold.sh). The cost: when the group becomes the front before that run
ends, the entry leaves at the run's end, or when a later job of the run fails once the group is
the front, rather than the moment the groups in front end.

The job follows these rules:
  * it runs only on `merge_group` and only on attempt 1
    (.github/ci-notes/ci.md#what-the-changes-job-selects-and-the-two-terms-every-job-carries
    says why a re-run attempt does nothing);
  * `permissions:` is `actions: write` and nothing else. `gh run list` and the force-cancel
    need it (a scope granted `write` grants its read); the checkout needs no
    `contents: read`, because this repository is public and GitHub serves a public
    repository's git data to any valid token — measured here with `git ls-remote` over https
    against a public repository the token holds no grant on at all, which succeeded;
  * it carries no ci-ok-report step and reports nothing to ci-ok, so its id is in
    CI_OK_EXEMPT in this file's env, outside ci-ok's accounting;
  * it runs this repository's own .github/scripts/cancel-started-act.sh, and the
    merge-group-cancels.sh that script runs, out of the run's own checkout and nothing else:
    no bun, no go, no node, no installed dependency, no npm or
    bunx tool. A merge-group run checks out the queued tree, so the script it runs is the
    queued change's copy, which that change's review has read;
  * its step's token is ${{ github.token }}, and its time limit is short: the act is a
    handful of API calls.

A force-cancel that fails leaves a warning rather than a red job: the run it names may have
completed between the list and the call, and an act that reclaims nothing is no failure of
the run it runs in.

The act reads its run list through .github/scripts/gh-read.sh's gh_read, three attempts, so a
refusal GitHub lifts by itself is read again: merge-group run 45467602844 (pull request #5331's
second group) went red whole when that list answered HTTP 500 once, in job 138706588845. A list
still refused after the three attempts fails the job as before. That is the whole of the
protection, on purpose: from 2026-11-24T22:00Z to 2026-11-27, 1,212 merge-group runs ran, 90
failed, and cancel-started succeeded in all 90, so the act's refusals are not told apart by
status. The removal act of .github/workflows/merge-group-removed.yaml reads through the same
ladder, and a read still refused there ends its job red with nothing cancelled.

## What the cancel-started job checks out

The job reads nothing of the tree but .github/scripts/cancel-started-act.sh and the
merge-group-cancels.sh it runs, so the .github cone is the whole checkout it needs.

## The verdict, one of the checks main's ruleset requires of this router

The verdict, one of the checks main's ruleset requires of this router. It needs every
job of this file but the jobs outside its accounting
(.github/ci-notes/ci.md#the-jobs-outside-ci-oks-accounting), runs under `always()` so that a failed,
skipped or cancelled job still reaches a verdict, and fails when .github/scripts/ci-ok.sh's
verdict over `toJSON(needs)` is failure. ci-ok is therefore this job's own check run, which
GitHub puts in this run's own check suite, where a check run created with POST
/repos/.../check-runs under GITHUB_TOKEN joins the Actions App's first suite at that commit
instead, which is another workflow's as often as not (.github/scripts/post-check-run.sh's header
holds that measurement).

A job of its own waits for a runner, and that wait is the cost of this shape: it is created
with the run but starts only once the last of its needs has ended, when the pool is busiest
with the next wave. docs/solutions/github/join-a-job-to-the-ci-router.md holds every reading
of it. This job runs on ubuntu-24.04-arm because it needs nothing of an x86_64 machine, and
that pool queues apart from the x86_64 one and is idle by the time the last need ends: on the
run the "Runners" paragraph of .github/ci-notes/ci.md#the-router-every-check-a-pull-request-or-the-merge-queue-runs measures, it started 14 s after it was created. The shape
is kept because a late verdict is right while one in another workflow's
suite blocks the head until a person re-runs it. What this job cannot do, and the
ci-ok-report step every other job ends with still does, is post the failing ci-ok of a
merge-group run one job's result has already decided: this job waits for every job of the
run, and a group that can no longer merge should leave the queue at the first failure rather
than at the last job's end. What this job does do, when its verdict fails on a merge-group run,
is hold that failure until the group is the front of the queue: a failing ci-ok on a group
behind the front makes the queue build on the failed entry, and decides nothing sooner (the
"Hold a failing verdict until this group is the front of the queue" step says why).

This job's `if:` is `always()` and nothing else. On a draft, `changes` and the jobs that use its
outputs skip, as do the jobs with their own draft condition. The advisory `changelog-fragments`
job runs independently of the verdict.
Every job but `pr-title` and this one is skipped on a re-run attempt of a merge-group run by
`github.run_attempt == '1'`
(.github/ci-notes/ci.md#what-the-changes-job-selects-and-the-two-terms-every-job-carries says
what both terms do for them); this
job carries neither. A job an `if:` holds back is skipped, and a skipped job's check run is a
passing required check, so either term would leave the head a ci-ok nothing judged: a merge
group would merge on it, and a draft would carry it as a pass. An `if:` can only take the job
away, while what both cases must get is a verdict, so the job runs on both and a step of it
concludes the failure: the two refusal steps, "Refuse a draft pull request" and "Refuse a re-run attempt of a merge-group run", one for a draft pull request and one for an
attempt above the first. `pr-title`, another job named for a check that ruleset requires,
holds no attempt term for the same reason and refuses such an attempt in a step of its own too;
`private-names` runs on a merge group's first attempt and on the daily run alone, under a name
that is `private-names` on that attempt alone, so a skipped run of it posts no check of that name
(#the-private-names-job-on-a-merge-group).

On a draft, the required test jobs skip. The draft-refusal step fails so the draft does not
carry a passing ci-ok. Marking the pull request ready for review starts a run that selects tests
by the same diff and gives a verdict.

`checks: write` and `actions: read`: the verdict step reads this run's check runs and their
annotations, to tell a job a runner shutdown killed from one the change broke (ci-ok.sh's
call of runner_shutdown_kills, runner-shutdown.sh), which `checks: read` covers and the
`checks: write` here carries, and
the reconcile step reads this head's ci-ok check runs and PATCHes them with that scope.
`actions: read` is the hold step's one read of this run's creation time. The checkout needs no
`contents: read`, as `cancel-started`'s does not — this repository is public, and GitHub serves
a public repository's git data to any valid token — and the hold step's `git ls-remote` of the
queue's refs needs no token at all.

## The job reads nothing of the tree but ci-ok.sh, ci-ok.jq, ci-ok-classes.sh and

The job reads nothing of the tree but ci-ok.sh, ci-ok.jq, ci-ok-classes.sh, ci-ok-classes.jq,
ci-ok-hold.sh, ci-ok-reconcile.sh, ci.yaml (whose jobs' `if:`s the classes are read off), and
the gh-read.sh and runner-shutdown.sh they source, so the .github cone is the whole checkout
it needs.

## Why a draft pull request is refused in a step

A draft pull request skips the jobs `ci-ok` judges, through the draft term in `changes` or in
each job's own condition. The advisory `changelog-fragments` job still runs, but `ci-ok` does not
judge it. The refusal is a step and not a term of this job's
`if:`, as .github/ci-notes/ci.md#the-verdict-one-of-the-checks-mains-ruleset-requires-of-this-router
says: the `if:` would skip the job, and a skipped
job's check run is a passing required check, so the draft would carry a green ci-ok
nothing judged.

It comes before the merge-group refusal, the order a change meets the two cases in, and
the order decides nothing anyway: no run meets both. A merge_group event carries no
`github.event.pull_request`, so this term is false on the queue's runs, and a draft
cannot be queued.

## Why a re-run attempt of a merge-group run is refused in a step

A merge group is tested once: the queue builds a new group rather than re-running one, so
an attempt above the first judges a tree the queue is no longer waiting on, and the
verdict over it is failure whatever the jobs of the run did. Every other job of the file
is held back on such an attempt by a term of its own `if:`, so what this job would read
there is a run of skips; this step refuses it before the verdict step reads them.

The refusal is a step and not a term of this job's `if:` because a job an `if:` holds
back is skipped, and a skipped job's check run is a passing required check: the group
would read a ci-ok nothing judged and merge on it. An `if:` can only take the job away,
and what a dead group must get is a verdict, so the job runs and a step of it fails.
It comes after the checkout because the reconciliation step, "Set every other ci-ok on this head to this job's conclusion", runs under `always()`
and reads ci-ok-reconcile.sh out of the tree.

## NEEDS is `toJSON(needs)`: `changes`' result and outputs with every other job's result

NEEDS is `toJSON(needs)`: `changes`' result and outputs with every other job's result,
which is the shape ci-ok.sh takes. A failure here fails the job, and the job's check run
is the verdict. GH_TOKEN and HEAD_SHA are what that script asks GitHub with: a job of
this run that ended `failure` is read against the check runs on this head, where the
runner's shutdown annotation tells a job the platform killed from one the change broke
(runner-shutdown.sh). That read is this job's `checks: write`, which carries the
`checks: read` it needs; the reconcile step, "Set every other ci-ok on this head to this job's conclusion", reads the same route with the same
token. GITHUB_REPOSITORY and GITHUB_RUN_ID, the rest of what it reads, are Actions' own.

## Why a failing verdict of a group behind the front waits for the front

On attempt 1 of a merge-group run whose verdict step failed, this step, right after the
verdict, keeps the job open until the group is the front of the queue: until the queue's
branch is at `github.event.merge_group.base_sha`, the group's parent commit. The job's own check
run is the ci-ok the queue reads, and it stays in progress while the step waits, so the queue
still counts the group as building. A failing ci-ok on a group behind the front decides nothing
sooner — the queue takes a failed entry out only once every group in front of it has ended —
and makes the queue build the next entry at once, on top of the failed one, a group the rebuild
then throws away. .github/scripts/ci-ok-hold.sh's header holds the measurement and says when the
step stops sooner: once the queue no longer holds the group (its gh-readonly-queue branch is
gone or moved), on a read GitHub refuses, which prefers the failing verdict as every refusal of
the ci-ok steps does, and when the group is CI_OK_HOLD_AGE_SECONDS, 170 minutes, old, counted
from its run's creation, so the job concludes inside the queue's own 180-minute check timeout.
It reads both refs with `git ls-remote` every 30 seconds, which spends none of the
installation's REST API budget; its one REST read, the run's creation time, waits for no
budget reset.

The step's env carries that reasoning in two numbers, and this is where they are derived.
`CI_OK_HOLD_AGE_SECONDS` is 10,200 seconds, 170 minutes from the run's creation. The
merge_queue rule of main assumes a check failed 180 minutes into the group. The last pause, the
last read's ladder and the job's end fit in the 10 minutes left. `CI_OK_HOLD_RUN_SECONDS` is
3,330 seconds, the longest merge-group run of 2026-11-22, 55.5 minutes (run 44966798236). It is
taken off the age when the run's creation cannot be read and the hold counts from its own start.

It keys on the verdict step's own outcome (`steps.verdict.outcome`), not on `failure()`, so a
passing verdict never waits whatever a later step does; `!cancelled()` lets it run after that
failed step. The refusal of a re-run attempt is the verdict of a tree the queue no longer waits
on, so the step skips any attempt above the first. The reconcile step after it is skipped in
exactly the case it runs, so it is the job's last step there and the job's check run concludes
the moment it ends; that reconcile would only set a posted ci-ok of this head to failure, which
every ci-ok a report step posts already is. Its own timeout-minutes, 175, lets a run created
moments before it hold for nearly the whole age, 170 minutes, and for its last pause and read, whose
ladder is 30 s, then three attempts and their pauses, two minutes; the verdict and reconcile steps
carry 10 each, the whole job's limit before this step, so their wait for a spent API budget is
as long as it was.

## Why every other ci-ok on this head is set to this job's conclusion

A ci-ok the ci-ok-report step posted stays on the head as it was: no re-run updates a
check run a job created with POST, and it can sit in another workflow's check suite, so a
run that failed and was re-run green would stay blocked by it. This step sets every ci-ok
check run on the head but this job's own to what this job concluded, so one verdict stands
at the end of every attempt (ci-ok-reconcile.sh says what it passes over and why a refusal
only warns). `job.status` is this job's conclusion, and `always()` is what runs the step
after the verdict, the "Judge every job of this run" step, failed. On a dispatch of any ref but
exactly refs/heads/main the step is skipped: that run's verdict is not the head's ci-ok, so it
sets no ci-ok of the head either (the next section says why). On a merge group's first attempt
whose verdict failed it is skipped too: the hold step ends that job, and every ci-ok posted on
that head is failure already.

## Why a dispatched run off main reports under names of its own

A workflow_dispatch run of a ref other than main tests that ref's own tree, while a pull
request's run tests the merge of the branch with its base. Both put their check runs on the
same commit, the branch's head, which is the pull request's head, so under the plain names that
commit carried two ci-ok check runs with two verdicts over two trees, and a pr-title that the
dispatched run skips. Pull request #3513 at a368687e is the case, read on 2026-11-21: its
pull_request run 44860489650, over the merge with main, failed in dispatch-browser / binaries,
dispatch-ui and docs / build, and its ci-ok check run 136722779787 concluded failure at
03:58:53Z; workflow_dispatch run 44860519340 of the branch passed, and its ci-ok check run
136723497213 concluded success at 04:02:35Z; the same run posted pr-title check run
136712596880, skipped. GitHub's own reading of the pull request did not take the dispatched
run's: the commit's statusCheckRollup held 74 contexts, 73 check runs of pull_request runs and
one of CodeQL, and no check run of the dispatched run, ci-ok failure among them. That is
GitHub's documented rule (docs.github.com, "Troubleshooting
required status checks", "Checks from some workflow jobs are not evaluated": the checks of a
workflow_dispatch run's jobs do not appear in a pull request's checks and satisfy no required
check). A reader that takes the commit's check runs by name did:
`commits/<sha>/check-runs?check_name=ci-ok` lists both, the dispatched run's first, and a
record that keeps one check run per name and lets the higher id replace the lower, as
packages/envoy/internal/cistore's does (cistore.go's check-run update), would hold the
dispatched run's success as the head's ci-ok, and its skipped pr-title as the head's pr-title.

An off-main dispatch or a dispatch at deep depth names the `ci-ok` job `ci-ok (dispatch)`.
It skips "Set every other ci-ok on this head to this job's conclusion" so a limited verdict
cannot overwrite the pull request's or merge queue's checks.
GitHub evaluates a job's name only when the job runs. ci-ok runs on every event and is named
`ci-ok` on every other run; GitHub evaluates its name when the job is queued, after its needs:
on scratch run 44872165102 the queued check run 136750697832 was already named ci-ok. pr-title runs
on every run but a draft's. It is named `pr-title (dispatch)` on a dispatch, main's included,
`pr-title (schedule)` on a scheduled run (#the-daily-run-every-job-a-merge-group-can-run-at-mains-tip),
and pr-title on every other run. A draft's run
skips it, leaves its name unevaluated, and its check run carries the text of the expression,
`github.event_name == 'workflow_dispatch' && … || 'pr-title'`, with the conclusion skipped:
check run 136755360755 of draft scratch run 44874260916, whose own ci-ok, 136755360774,
concluded failure (read 2026-11-21). A dispatch skipped it too until #5231 (check run
136745386648 of scratch dispatch run 44871030917, and the dispatch run of #5231's head 1bca361a),
and a check run named by an expression's literal text reads as a defect on the head, so the job's
`if:` admits workflow_dispatch and its steps check nothing there. Either way it is not named
pr-title, so a draft's head carries no pr-title from this file, and
marking the pull request ready starts the run that checks it. (pr-title.yaml, which runs on an
edit of a pull request, draft or not, still posts its own.) pr-title needs no job, so its name
can read nothing but the event, and what keeps a skipped pr-title from posting a pass named
pr-title is that its name is an expression at all. check-ci-filters.sh holds the job to that one
`if:` (ci_filter_coverage.py's PR_TITLE_IF).

Which dispatch is of main is read by a shell test, not by an expression. GitHub's expression
`==` and `!=` ignore case, so `github.ref != 'refs/heads/main'` is false for the branches
refs/heads/Main and refs/heads/MAIN, which git accepts (`git check-ref-format` passes both),
and `github.ref_name != 'main'` is false for those and for a tag named main too: a dispatch of
any of them would report ci-ok and run the reconcile step. The changes job's step "Read whether
this run's ref is exactly refs/heads/main" runs `[ "$GITHUB_REF" = refs/heads/main ]`, whose `=`
is case-sensitive, and writes is_main=true for exactly that ref and is_main=false for every
other. The job hands it on as `ref_is_main`. The name and the reconcile step share one condition:
`github.event_name == 'workflow_dispatch' && (inputs.formal-models-deep || needs.changes.outputs.ref_is_main != 'true')`.
The name uses the dispatch label when that condition is true. The reconcile step skips when
the condition is true or the hold step runs. The string comparisons are on fixed event names
and on the output of the shell step. A dispatch
whose changes job failed or was cancelled wrote no output, and reads as a dispatch of another
ref: it is named `ci-ok (dispatch)` and skips the reconcile step, main's included. Evaluated with
GitHub's expression library (@actions/expressions 0.3.61) and the step run by bash for each ref
(2026-11-21): the expression form read Main, MAIN and Main with changes failed as main, and the
shell form reads only exactly refs/heads/main as main.

The dispatched run still reaches its verdict and shows it on the head under its own name, so a
reader by name finds one ci-ok and one pr-title on a pull request's head, and they are the pull
request's own. A pull request's run, a merge group's run and the daily run or the bypass check's
dispatch on main report ci-ok. Only the first two report pr-title: they are the runs the ruleset
and queue read. Runs on main post their verdict on main's tip, which is no pull request's head.
No job reads whether another run exists to decide these names. check-ci-filters.sh holds the
jobs to their names (`.github/scripts/ci_filter_coverage.py#dispatch_name`) and the reconcile step
to its condition (`.github/scripts/ci_filter_coverage.py#reconcile_condition`). It also holds the
changes job to its output and exact step (REF_OUTPUT, REF_STEP_RUN). Other jobs cannot use either
required check name.

## A cache restore comes before every step that can write a path it names

In a job that restores a cache entry (actions/cache/restore, or the restore half of actions/cache),
the restore runs before every step that can write a path the restore names. For the Go module
cache, `~/go/pkg/mod`, that is every step that can run a go command: a `go` line of the step's own,
a script that runs one, or a test that starts one. A lookup (`lookup-only: true`) extracts nothing
and is not held to it. The step that broke this was a test: lint's "Check every NATS server a
script starts or installs is one the floor takes" runs `bun test scripts/e2e/lib/nats-image.test.ts`,
and that file runs `go build ./natsversion/cmd/natsfloor` when it loads.

Each restore step carries a `# why:` line naming this section: those of ci.yaml's job workflows,
ci-caches.yaml, codeql.yaml, dispatch-browser.yaml, docs-site.yaml, dispatch-browser-nightly.yaml
and release.yaml, and those of the architecture-note and spec-file actions. The restores of
release-envoy-infra.yaml and release-envoy-listener.yaml (one restore step and three setup-go
caches) follow the rule and carry no line, since each of those files names itself in its
`on.push.paths`, so an edit of either starts that release workflow on main.

Go leaves a module it extracts read-only: its files 0444, its directories 0555. The restore's tar
(`/usr/bin/tar -xf <entry> -P -C $GITHUB_WORKSPACE --use-compress-program unzstd`, GNU tar 1.35)
can neither replace nor add a file in such a directory. It logs `Cannot open: File exists` for each
file the earlier step left, extracts every other file of the entry, and exits 2, and
actions/cache/restore v6.1.0 then reports the whole restore as failed (`Failed to restore:
"/usr/bin/tar" failed with error: The process '/usr/bin/tar' failed with exit code 2`) and as a miss
(`Cache not found for input keys`). Lint's job 138186405808 (run 45317043698, a dispatch of
72001eaa368, with the restore after that test) logged 1,139 such lines, 744 of them as `##[error]`
lines, over the five modules the test's build had extracted: github.com/klauspost/compress@v1.20.1
471, golang.org/x/crypto@v0.58.0 388, github.com/nats-io/nats.go@v1.55.0 241, nkeys@v0.4.16 30 and
nuid@v1.0.1 9. The rest of the entry did land, so the notices step after it was not cold: 92 s
there, against 102 s on a clean restore with the restore first (job 138246432797, run
45335461923) and 105 s for the same script in ci-caches.yaml's notices job (job 138205905737).
What the order cost was a restore that read as a miss, a log of errors that were no fault, and the
earlier build, which compiled with no cache at all: the floor test took 12.02 s in the first job and
8.02 s in the second. `~/.cache/go-build` is writable, so tar replaces what an earlier step wrote
there without a line in the log: that order is a cost to the earlier step only, and nothing shows
it.

So the instrument is the restore's own log: a `Cannot open: File exists` line in a job's restore
means a step before it wrote the module cache. Read on 2026-11-24 over the 22 jobs with a restore of
run 45317043698 (ci.yaml dispatched, every job selected) and the jobs of ci-caches.yaml run
45323050174, lint's go-notices restore was the only one with such a line. A reading of every step
before every restore of every workflow file, and of the scripts, actions and test files those steps
run, found one other step that writes a path its restore names, in the envoy fill below. Two
earlier go commands write elsewhere: envoy-go-build runs the architecture-note and spec-file
actions before its restore of the module cache, and their builds keep module and build caches of
their own under `$RUNNER_TEMP` (.github/scripts/build-envoy-command.sh). No job restores
`~/.bun/install/cache` or `node_modules`, and no manifest of the workspace has an install script,
so a `bun install` writes no restored path.

No check of the workflow text holds this rule. The go command lint's restore met was inside a test
file a `bun test` step loads, which no reading of the step's `run:` sees. A rule that refuses a
`go` line before a restore of the module cache passes that case and refused the envoy fill below;
one that also refuses `bun install` and `bun test` steps refuses six steps that write no restored
path. A check at run time is exact: right before an extracting restore, fail when a path it names
already holds anything, and when it cannot read one. That is the next step if a job breaks this
rule again; until then the rule is this note and the line above each restore.

The envoy fill had the second instance: ci-caches.yaml's envoy job filled go-envoy and
go-envoy-test in one job, so the go-envoy-test restore unpacked over the go-envoy restore and
build, and a step before it made the module cache writable (`chmod -R u+w ~/go/pkg/mod`) so tar
could replace those files (no such line in job 138205905583, run 45323050174). go-envoy-test now
fills in a job of its own, envoy-test, which restores first and then builds the listener and
natsd as the envoy job does and the test binaries, so its entry still holds go-envoy's objects,
built on its own entry, and the chmod step is gone. A run-time check would pass both jobs.

## Why the CI results workflows are a pair, and why their jobs hold no private input

.github/workflows/ci-results.yaml runs the program checks of .dispatch/spec that name one of its
jobs, and each job uploads its report as one artifact of the run, named
spec-report--<job id>--${{ github.run_attempt }} and kept 7 days. GitHub lists a run's artifacts
for the run, not for an attempt, so naming the artifact for the attempt keeps a rerun that uploads
nothing from leaving an earlier attempt's report to be read for it. Dispatch reads the run and the
attempt's artifact by that name with its own GitHub App and writes each result itself: when the
run completes, and, for a run the event missed, in its reconcile pass within those 7 days. It
takes a run only of main's copy of the workflow: a push run of
.github/workflows/ci-results-push.yaml whose referenced workflows name ci-results.yaml at
refs/heads/main, or a scheduled run of ci-results.yaml on refs/heads/main. A branch's own copy is
a file anyone who can push the branch can edit, so a run of it gives no result. That is why a push
has a caller of its own: its one job calls
cybermonklabs/legion/.github/workflows/ci-results.yaml@main, so the steps that run the tests and
upload the report are main's, run on the pushed commit. A local path would run the branch's own
copy, and a call pinned to a commit SHA would name that SHA and not main. A pusher can still edit
the caller on the branch, so Dispatch reads the caller at the run's commit and takes the run only
where its one job has the permission contents: read, the call and at most `with: {depth: ci |
deep}`, with no secrets:, name:, if: or other key. Rule 27 (p) of
.github/scripts/check-ci-filters.sh holds main's own caller to that shape with no with:, so main's
caller runs at the depth ci, and a branch's caller can ask for the depth deep. ci-results.yaml
has no push trigger of its own, since a push run of it would run the branch's copy, and its
schedule runs main's newest commit once a day.

ci-results.yaml's job formal-models runs the checks of model properties: the model each program
check that names it gives as the first word of its selector, run with the models command
(tools/models/cmd/models) and --enforce-limit at the run's depth, ci on a push and deep on the
daily schedule, so the schedule runs it at deep. It runs on ubuntu-24.04-arm, the runner
ci-caches.yaml fills the elan home for and the runner
[ci.yaml's formal-models job](#what-formal-models-runs) (ci-job-formal-models.yaml) runs the same
checks on, where each model's limit was measured. Its select step asks the models command for
the legs of those models before step checks, since rule 27 (j) puts no step between checks,
tests and upload, and the job installs what a leg needs from that answer: the elan home for a
Lean model, restored and then installed by .github/actions/install-elan, and Java, which the
models command installs with Apalache when MODELS_JAVA is 1. It refuses a model that needs
Postgres or Bun, naming it: the job holds no Postgres service, and .github/actions/setup-bun
saves Bun to the Actions cache on a run of main, while rule 27 (c) admits one save in the file,
the fuzz corpus. It refuses too a check that names it with a runner other than models, naming the
check and its runner, since such a check gives it no model to run. The job restores the newest
Go fuzz corpus of the family models-fuzz-corpus- at both depths, where a model fuzzes, and saves
it once, at the depth deep, after the report is uploaded: the schedule's save is main's, and a
branch's deep call saves to that branch's cache scope, which no run of main reads. No job deletes
an entry: each goes after 7 days unread, by GitHub's eviction. Each attempt of a deep run saves
at most one entry: the deep probe's run saved one entry of 53,399 bytes.
Its timeout is one number per depth, twice the time the job took on a probe run of the workflow's
own copy, rounded up to the next 10 minutes and at most 360 minutes, GitHub's cap: 70 minutes
at deep (32 min 21 s) and 10 at ci (4 min 5 s), the
runs named in the comment above it. The last line of its step summary names the minutes and
seconds the job had run, its timeout and the depth, so each run shows how near its limit it came.

No job of the pair holds a private input.
The first form of the workflow wrote each result from the job, through the secrets broker: it read the private values that path needs (the tailnet identities, the broker's and Dispatch's addresses, the project) from one repository secret, masked each part of each value in the log before any step read one, joined the tailnet, and traded the job's GitHub ID token at the broker for a grant to write results.
Its reasons held for that form: a push run runs the pushed branch's workflow files and code, and the log of a run of this public repository is public, so every value had to be masked, and rule 27 held each place a value could reach.
With Dispatch reading the run, the private input stays on Dispatch's side, where no branch's code reaches, and the jobs need no secret, no ID token, no tailnet and no broker, so those reasons no longer apply.
The mask and the steps that joined the tailnet and wrote the results are gone.
Rule 27 (q) refuses in either file a read of the secrets context, a grant of id-token: write, and a step of the Tailscale action or of the results action.

What stays the same: a branch's test code still runs in the job that writes the report, and can
still print a false verdict, as it could when the job wrote its results through the broker. The
commit, the job and the check of each result are read from GitHub's record of the run and from
the files at its commit, never from the job.
