# The formal_models filter's gate: what job formal-models reads.
job = "formal-models"
workflow = job_file(job)
legs = "formal-models-legs"
select = at(job, "Select models")
build = 'go -C tools build -o "$RUNNER_TEMP/models" ./models/cmd/models'
GATE = gate("formal_models", job, runs=formal_model_runs(workflow, legs), exact=[
    pinned_step(inner, step, ".", build, [("tools", ["./models/cmd/models"], build, {"mode": "build"})], workflow)
    for inner, step in ((job, "Build the models command for selection"), (legs, "Build the models command"))
], reads=reads(
    ("tests/models/**", at(job, "Validate the model manifest")),
    ("tools/models/**", f"{select} and both depths run the Go command"),
    (".github/scripts/edited-migrations-base.sh", f"{select} finds the base of a pull request or a merge group through it"),
    (".github/scripts/fetch-depth-if-shallow.sh", "the base script fetches the base through it"),
    (".github/actions/install-elan/**", at(legs, "./.github/actions/install-elan", workflow)),
    (".github/ci-tools.yaml", "`.github/actions/install-elan/install.sh#ci_tools_fetch` installs the tarball of the elan row, or "
                              "of elan-aarch64 on an arm64 runner"),
    (".github/scripts/ci-tools.sh", "`.github/actions/install-elan/install.sh#source` sources it, and ci_tools_fetch "
                                    "reads that row's two sources"),
    (f"{ENVOY}/internal/cipher/proxyrules/lean/lean-toolchain",
     f"{at(legs, 'elan-cache', workflow)}: the elan fill and every Lean leg use this one toolchain's hash"),
) + setup_go(job, "tools/go.mod") + setup_bun(legs, workflow)
  + install_model_tools(legs, workflow, "Run the formal models")
  + service_settings_reads(legs, workflow) + go_test_events(legs, workflow))
GATE = with_reads(GATE, model_validation_reads("the generated inputs validated by the models command"))
