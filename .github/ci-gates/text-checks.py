# The text-check job: one `go test` of each module's text checks, in that module's own
# directory, the Dispatch API's source guards by name, the supervise table's two pure
# pins by name, and the tools module's unit tests. Four workspaces meet here - the root go.work
# binds packages/daemon and packages/envoy, packages/envoy's own binds itself alone,
# packages/envoy/infra's own binds itself and packages/envoy, and tools/go.work binds tools alone -
# so each Run's workspace names the module files it reads. No Bun and no database: nothing here
# starts either, and the tools module's tests that need a real linter skip unless
# QUALITY_REQUIRE_TOOLS=1, which no step sets.
#
# Each of those six steps queues its go test through .github/scripts/harness-pool.sh (pooled), so
# its run: starts with the pool's path and is outside the simple form check-ci-filters.sh reduces:
# each step is pinned whole to its pooled text, and its Run is the go test the pool runs, in the
# step's own directory and environment. The pool's wait step is the verdict on them, so the gate
# reads the pool (harness_pool_reads).

GATE = gate("text_checks", TEXT_CHECK_JOB, exact=[
    # Each module's text checks, one package in the module's own directory.
    *[pinned_step(TEXT_CHECK_JOB, TEXT_CHECK_STEPS[module], module,
                  pooled(module, TEXT_CHECK_ENTRIES[module],
                         f"{gotestsum_prefix(TEXT_CHECK_ENTRIES[module])} -count=1 {TEXT_CHECK_PKG}"), [
        (module, [TEXT_CHECK_PKG], f"go test -count=1 {TEXT_CHECK_PKG}", {}),
    ]) for module in TEXT_CHECK_MODULES],
    # The static tests by name. A -run moves no closure - the whole package compiles whichever
    # tests the run selects - so the Run is the plain go test of the package, which is why this
    # gate reads everything the API's tests read.
    pinned_step(TEXT_CHECK_JOB, GUARD_STEP, ENVOY, pooled(ENVOY, "dispatch-api-source-guards", GUARD_SCRIPT), [
        (ENVOY, [GUARD_PACKAGE], f"go test -run of the API's source-check tests in {GUARD_PACKAGE}", {}),
    ]),
    # The supervise table's two pure pins by name (SUPERVISE_TABLE_TESTS), which the
    # daemon-go plain step skips: its Run is the plain go test of the package, since the step
    # compiles every test file of internal/supervise whichever two the -run then selects.
    pinned_step(TEXT_CHECK_JOB, SUPERVISE_TABLE_STEP, DAEMON, pooled(DAEMON, "supervise-table", SUPERVISE_TABLE_SCRIPT), [
        (DAEMON, [f"./{SUPERVISE_TABLE_PACKAGE}/"],
         f"go test -run of the table's two pure pins in {SUPERVISE_TABLE_PACKAGE}", {}),
    ]),
    # The tools module's unit tests, from inside tools/, its own workspace; queued after the step
    # that points origin/main at the commit TestRegistryMoves reads.
    pinned_step(TEXT_CHECK_JOB, TOOLS_TEST_STEP, "tools",
                pooled("tools", "tools", f"{gotestsum_prefix('tools')} -count=1 ./..."), [
        ("tools", ["./..."], "go test -count=1 ./...", {}),
    ]),
], reads=(setup_go(TEXT_CHECK_JOB, f"{ENVOY}/go.mod") + install_gotestsum(TEXT_CHECK_JOB)
          + go_test_events(TEXT_CHECK_JOB) + harness_pool_reads(TEXT_CHECK_JOB)
          + install_jj(TEXT_CHECK_JOB) + reads(
    (EDITED_MIGRATIONS_BASE, f"{at(TEXT_CHECK_JOB, TOOLS_MAIN_STEP)} runs it for the commit TestRegistryMoves reads as origin/main"),
    (".github/scripts/fetch-depth-if-shallow.sh",
     f"{at(TEXT_CHECK_JOB, TOOLS_MAIN_STEP)}: edited-migrations-base.sh fetches that commit through it"),
)))
