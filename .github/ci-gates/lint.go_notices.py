# The go_notices filter's gate: what job lint reads.
#
# The lint job's quality report builds tools/quality/cmd/quality in its step QUALITY_BUILD_STEP, which
# runs on every pull-request run and which no filter gates. Rule 4 of check-ci-filters.sh needs a Run
# of a gate on job lint to claim that go command, and this file holds one of the job's two gates, so
# the Run is here: the go_notices filter gains the command's own closure, and a change to it also runs
# the notices step. The tools module's tests run in the text-checks job (text-checks.py).
#
# The lint job's boundary step BOUNDARY_STEP runs under the notices step's condition, so its gate is
# this filter too, and its go commands are claimed here: an exact entry, since its version read,
# install and run are outside the simple form. Its Runs stand for the dispatch-modules command, a
# build of cmd/dispatch-modules, and for what golangci-lint loads, a build of the packages of
# lint-packages.txt without their tests, which run.tests false leaves out, nothing run. The gate
# reads every input of the step's commands that can change a refusal: the configuration, the pin
# file, the module notes, the list, cmd/dispatch-modules with its baseline, the mode script,
# fetch-depth-if-shallow.sh, which the mode script runs, and every non-test Go file, so a change to
# any selects it. The build Run of cmd/dispatch-modules reads the files beside the source of each
# package it builds, so it reads internal/dispatch/tables, the module reader that check and prove
# use; a read of that directory's tree would add only its tests and their testdata, no input of the
# step. It reads no move map under tools/moves/registry: a map changes no refusal, and the
# mode script reads it only to choose check over check --exact for a change to an output, which this
# gate reads, while a move's Go files are reads of `**/*.go`
# (.github/ci-notes/ci.md#dispatch-reaches-envoy-through-public-packages).
GATE = gate("go_notices", "lint", step=NOTICES_STEP, runs=go_notices_runs() + [
    step_run("lint", QUALITY_BUILD_STEP, "go -C tools/quality/cmd/quality build .", "tools/quality/cmd/quality", ["."], mode="build"),
], exact=[
    pinned_step("lint", BOUNDARY_STEP, ENVOY, BOUNDARY_SCRIPT, [
        (ENVOY, ["./cmd/dispatch-modules"],
         "go run builds dispatch-modules, which runs check or check --exact, prove and patterns", {"mode": "build"}),
        (ENVOY, BOUNDARY_PACKAGES,
         f"golangci-lint run over the patterns of {ENVOY}/{BOUNDARY_PACKAGE_FILE}, which loads and type-checks "
         f"those packages and everything they import, their tests aside ({BOUNDARY_CONFIG} sets run.tests to false)",
         {"mode": "build"}),
    ]),
], reads=reads(
    (NOTICES_LOOPS, f"{at('lint', NOTICES_STEP)} runs it; it holds the loops"),
    (NOTICES, f"{NOTICES_LOOPS} runs it once per release target"),
    (f"{SCRIPTS}/release-push.sh", f"{NOTICES_LOOPS} runs its legion-targets for the legion loop"),
    (GO_TARGETS, f"{NOTICES_LOOPS}: jq reads its envoy list, and release-push.sh's legion-targets its legion list"),
    (RELEASE_BUILD_LEGION, f"{NOTICES_LOOPS} runs its link mode for each legion target"),
    (CLIENT_TARGETS, f"{NOTICES_LOOPS}: jq reads it"),
    (INFRA_TARGETS, f"{NOTICES_LOOPS}: jq reads it"),
    (BOUNDARY_CONFIG, f"{at('lint', BOUNDARY_STEP)} runs golangci-lint with it, and dispatch-modules' check and prove read its generated sections"),
    (GOLANGCI_PIN, f"{at('lint', BOUNDARY_STEP)} reads golangci-lint's version from its GolangciVersion line, and dispatch-modules' prove refuses a golangci-lint of another release"),
    (".dispatch/architecture/**", f"{at('lint', BOUNDARY_STEP)}: dispatch-modules' check and prove read the module notes"),
    (f"{ENVOY}/{BOUNDARY_PACKAGE_FILE}", f"{at('lint', BOUNDARY_STEP)}: dispatch-modules' check holds it to the notes and its patterns print the lint's packages"),
    (f"{ENVOY}/cmd/dispatch-modules/**", f"{at('lint', BOUNDARY_STEP)} runs dispatch-modules, and its check and prove read baseline.txt"),
    (DISPATCH_MODULES_MODE, f"{at('lint', BOUNDARY_STEP)} runs it first to choose check or check --exact"),
    (f"{SCRIPTS}/fetch-depth-if-shallow.sh", f"{DISPATCH_MODULES_MODE} runs it to fetch the first parent"),
))
GATE = with_reads(GATE, [
    Read('**/*.go', "filter go_notices held **/*.go by hand before the filters were computed: it selected 945 file(s) no other read of this gate declares", but=('**/*_test.go', 'tools/**')),
    Read('**/go.mod', "filter go_notices held **/go.mod by hand before the filters were computed: it selected 1 file(s) no other read of this gate declares", but=('tools/**',)),
    Read('**/go.sum', "filter go_notices held **/go.sum by hand before the filters were computed: it selected 1 file(s) no other read of this gate declares", but=('tools/**',)),
    Read('packages/daemon/internal/daemon/**', "filter go_notices held packages/daemon/internal/daemon/** by hand before the filters were computed: it selected 7 file(s) no other read of this gate declares", but=('**/*_test.go',)),
    Read('packages/envoy/internal/dispatch/pmdoc/**', "filter go_notices held packages/envoy/internal/dispatch/pmdoc/** by hand before the filters were computed: it selected 24 file(s) no other read of this gate declares", but=('**/*_test.go', 'packages/envoy/internal/**/*.md')),
    Read('packages/envoy/infra/aws/**', "filter go_notices held packages/envoy/infra/aws/** by hand before the filters were computed: it selected 5 file(s) no other read of this gate declares", but=('**/*_test.go',)),
])
