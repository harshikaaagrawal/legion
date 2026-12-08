# This check itself: it lists every module's packages (vet mode: each package directory, its
# dependencies' and the test files, without the files tests read), reads the target lists
# the runs above expand, reads every workflow of .github/workflows, and is its own script,
# engine, data, rules and path model. The job runs the workflow-file size check beside it,
# which reads that same directory and is a script of its own.
GATE = gate("ci_filters", "ci-filters", runs=[
    run(DAEMON, ["./..."], f"{at('ci-filters', CHECK_STEP)}: go list over the daemon module", mode="vet", step=CHECK_STEP,
        text=".github/scripts/check-ci-filters.sh"),
    run(ENVOY, ["./..."], f"{at('ci-filters', CHECK_STEP)}: go list over the envoy module", mode="vet", step=CHECK_STEP,
        text=".github/scripts/check-ci-filters.sh"),
    run(INFRA, ["./..."], f"{at('ci-filters', CHECK_STEP)}: go list over the envoy-infra module", mode="vet", step=CHECK_STEP,
        text=".github/scripts/check-ci-filters.sh"),
], reads=reads(
    ("packages/pi-legion/scripts/skill-scenarios/daemon-pane.go", "the pi_legion gate's go run -overlay and go test -c -overlay compile it"),
    ("packages/pi-legion/scripts/skill-scenarios/daemon-pane_test.go", "the pi_legion gate's go test -c -overlay compiles it"),
    (".github/scripts/check-ci-filters.sh", at("ci-filters", CHECK_STEP)),
    # Its go list closures, every command's and every self-starting test binary's of the
    # daemon and envoy modules, are inside the daemon and envoy runs above.
    (".github/scripts/testcontainers_links.py", at("ci-filters", TC_LINKS_STEP)),
    (".github/ci-gates/**", f"{at('ci-filters', CHECK_STEP)} reads every gate from them, which every filter is "
                            f"computed from"),
    (".github/scripts/ci_filter_sources.py", "ci_job_reads.py reads the gate files and the //ci: lines through it"),
    (".github/scripts/check-workflow-files.sh",
     at("ci-filters", "Check every workflow file GitHub can read and its size")),
    (".github/scripts/postgres-service-settings.sh", "postgres_service_steps.py runs its --command for rule 7, "
                                                     "the command line every Postgres service must carry"),
    (".github/scripts/postgres_service_steps.py", "check-workflow-files.sh imports its rule 7 from it"),
    (".github/scripts/bun_test_steps.py", "check-workflow-files.sh imports its rule 10 from it"),
    (".github/scripts/bun_test_record.py", "bun_test_steps.py imports the record's names from it, and ci_job_reads.py "
                                           "imports the wrapper's path and the action"),
    (".github/actionlint.yaml", f"{at('ci-filters', ACTIONLINT_STEP)}: actionlint reads its configuration "
                                "from the project it runs in"),
    (".github/actions/**", f"{at('ci-filters', ACTIONLINT_STEP)}: actionlint reads the action.yml of every "
                           "local action a step's `uses:` names, for the inputs it checks. Rule 10 of "
                           "check-workflow-files.sh reads bun-test-reports-upload/action.yml, and its rule 11 "
                           "reads every action file under the directory"),
    (".github/scripts/ci_filter_coverage.py", "check-ci-filters.sh's engine"),
    (".github/scripts/ci_ok_classes.py", "`.github/scripts/ci_filter_coverage.py#import ci_ok_classes` reads ci-ok's "
                                         "classes through it for rule 7"),
    (".github/scripts/ci-ok-classes.jq", "`.github/scripts/ci_filter_coverage.py#CLASSES_PROGRAM` names the program "
                                         "rule 7 holds to ci.yaml's if:s"),
    (".github/scripts/audited_scripts.py", "the readings of the scripts a step runs, which check-ci-filters.sh's engine reads a step through"),
    (".github/scripts/audited-scripts/*.json", "the script audit records read by check-ci-filters.sh"),
    (".github/scripts/ci_job_reads.py", "check-ci-filters.sh's data"),
    (".github/scripts/ci_workflow_rules.py", "check-ci-filters.sh's rules about ci.yaml's conditions and the "
                                             "cache fill workflows, which ci_filter_coverage.main() runs"),
    (".github/scripts/ci_report_rule.py", "check-ci-filters.sh's report rule, rule 26, which "
                                          "ci_filter_coverage.main() runs"),
    (".github/scripts/workflow_paths.py", "ci_filter_coverage.py reads filters through it, and "
                                          "check-workflow-files.sh imports its repeated-key test, its node "
                                          "readers and REQUIRED_CHECKS"),
    (BUILD_TAGS, "ci_job_reads.py runs it for each darwin vet's tag sets, and ci_filter_coverage.py imports "
                 "its directory walk, its constraint-name reader, is_tag, platforms and its go list "
                 "stream decoder"),
    ("package.json", "ci_job_reads.py reads the workspace list from the root manifest"),
    ("tests/models/reads.txt", "ci_job_reads.py's model_validation_reads reads the generated input list"),
    ("tests/models/manifest.json", "the formal-models gate lists the Go tests the manifest references"),
    (GO_TARGETS, "ci_job_reads.py expands the notices and pack runs over it"),
    (CLIENT_TARGETS, "ci_job_reads.py expands the notices runs over it"),
    (INFRA_TARGETS, "ci_job_reads.py expands the notices runs over it"),
    (DOCS_SITE, "ci_filter_coverage.py looks the docs gate's step citations up in it"),
    (BROWSER_SITE, "ci_filter_coverage.py looks the dispatch_browser gate's step citations up in it"),
    (BROWSER_NIGHTLY, "dispatch-browser.yaml's other caller: a change to either must re-run this check, which "
                      "holds the dispatch_browser filter to that gate"),
    (CACHE_WORKFLOW, "ci_workflow_rules.py holds its cache saves, and ci-caches-changes.yaml's, to every "
                     "workflow's restores"),
    (".github/workflows/**", "ci_workflow_rules.py reads every workflow of the directory: "
                             "check_one_merge_group_workflow, which refuses a new one and so has to run on the change "
                             "that adds it, check_cache_round_trip, which holds every restore of a filled family to "
                             "the fill's key, and ci_only_documents, which finds the files only ci.yaml calls; so does "
                             "ci_report_rule.py's check_report_steps, which holds a job of any of them that runs the "
                             "results action to its list of go test lines"),
    # Rule 27 (m) reads the spec files directly in .dispatch/spec, which holds no file on main; the
    # read names .dispatch whole because a read that matches no file is refused, as envoy-go-build's
    # read of the same directory does.
    (".dispatch/**", "ci_workflow_rules.py's check_ci_results_workflow, rule 27 (m), reads each spec file of "
                     ".dispatch/spec and holds the job each program check names to a job of ci-results.yaml that "
                     "reports, so a change to a spec file must run this check"),
    # Every filter is computed from two sets this check reads in every Go file: the //ci: lines
    # of the tests, and the repository's Go test files the `!` patterns keep a filter off. A test
    # file added, deleted or given a //ci: line anywhere changes what the changes job computes, so
    # the change that does it has to start this job.
    ("**/*_test.go", "check-ci-filters.sh reads the //ci: lines of the tests and computes each filter's `!` "
                     "patterns out of the repository's Go test files, so one added, deleted or edited changes "
                     "this check's own answer"),
) + reads(*((path, f"check-ci-filters.sh holds its on.push.paths equal to the {name} filter (PUSH_WORKFLOWS)")
            for name, path in PUSH_WORKFLOWS.items()))
  + setup_go("ci-filters", f"{DAEMON}/go.mod"))
GATE = with_reads(GATE, [
    Read('**/*.go', "filter ci_filters held **/*.go by hand before the filters were computed: it selected 78 file(s) no other read of this gate declares", but=('**/*_test.go',)),
    Read('**/go.mod', "filter ci_filters held **/go.mod by hand before the filters were computed: it selected 1 file(s) no other read of this gate declares"),
    Read('**/go.sum', "filter ci_filters held **/go.sum by hand before the filters were computed: it selected 1 file(s) no other read of this gate declares"),
    # The check asks each workspace a Run names for its workspace file (`go env GOWORK`, `go work
    # edit -json`) and lists the closures through it, so the go.work of any workspace moves what it
    # computes: the one under tools, which binds a module no Run of this gate lists, among them.
    Read('**/go.work', "check-ci-filters.sh reads each workspace's go.work, whose use lines move every closure it lists"),
    Read('packages/daemon/**', "filter ci_filters held packages/daemon/** by hand before the filters were computed: it selected 808 file(s) no other read of this gate declares", but=('**/*_test.go',)),
    Read('packages/envoy/**', "filter ci_filters held packages/envoy/** by hand before the filters were computed: it selected 1536 file(s) no other read of this gate declares", but=('**/*_test.go',)),
])
