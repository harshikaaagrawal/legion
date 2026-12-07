# The dispatch_memory filter's gate: what job dispatch-memory reads. Its called file holds the
# CI store's memory step in a second job, CISTORE_MEMORY_JOB, which runs beside dispatch-memory
# and whose id is not ci.yaml's, so each citation of that job names the file (DISPATCH_MEMORY_FILE).
DISPATCH_MEMORY_FILE = job_file("dispatch-memory")
GATE = gate("dispatch_memory", "dispatch-memory", runs=[ceiling_run("dispatch-memory")], exact=[
    pinned_step("dispatch-memory", MEMORY_STEP, ENVOY, MEMORY_SCRIPT, [
        (ENVOY, ["./cmd/dispatch"], "go test -tags memory ./cmd/dispatch", {"tags": "memory"}),
    ]),
    pinned_step(CISTORE_MEMORY_JOB, CISTORE_MEMORY_STEP, ENVOY, CISTORE_MEMORY_SCRIPT, [
        (ENVOY, ["./internal/cistore"], "go test -tags memory ./internal/cistore", {"tags": "memory"}),
    ], workflow=DISPATCH_MEMORY_FILE),
], reads=reads(
    (TAGGED_TESTS, f"{at('dispatch-memory', MEMORY_STEP)} and "
                   f"{at(CISTORE_MEMORY_JOB, CISTORE_MEMORY_STEP, DISPATCH_MEMORY_FILE)} take their -run from it"),
    (".github/scripts/postgres-service-address.sh",
     at("dispatch-memory", "Read the service's own address") + " runs it, and "
     + at("dispatch-memory", MEMORY_STEP) + " reaches Postgres at the address it prints"),
) + ceiling_reads("dispatch-memory") + service_settings_reads("dispatch-memory") + setup_go("dispatch-memory", f"{ENVOY}/go.mod")
  + install_gotestsum("dispatch-memory") + go_test_events("dispatch-memory")
  + install_gotestsum(CISTORE_MEMORY_JOB, DISPATCH_MEMORY_FILE) + go_test_events(CISTORE_MEMORY_JOB, DISPATCH_MEMORY_FILE))
GATE = with_reads(GATE, [
    Read('packages/envoy/internal/dispatch/**', "filter dispatch_memory held packages/envoy/internal/dispatch/** by hand before the filters were computed: it selected 892 file(s) no other read of this gate declares", but=('**/*_test.go',)),
    Read('packages/envoy/internal/contracts/**', "filter dispatch_memory held packages/envoy/internal/contracts/** by hand before the filters were computed: it selected 3 file(s) no other read of this gate declares", but=('**/*_test.go',)),
])
# The tag steps of this job that pass -run, each paired with the job whose untagged run of the
# package that -run leans on (ci_job_reads.py's docstring says what TAG_RUNS holds).
TAG_RUNS = [
    TagRun("dispatch_memory", "dispatch-memory", MEMORY_STEP, "envoy_go", "envoy-go",
           f"envoy-go's \"{UNIT_TEST_STEP}\" runs ./cmd/dispatch's untagged tests",
           DISPATCH_MEMORY_FILE),
    TagRun("dispatch_memory", CISTORE_MEMORY_JOB, CISTORE_MEMORY_STEP, "envoy_go", "envoy-go",
           f"envoy-go's \"{UNIT_TEST_STEP}\" runs ./internal/cistore's untagged tests in a unit leg",
           DISPATCH_MEMORY_FILE),
]
