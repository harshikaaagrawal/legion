# On a GitHub-hosted runner

[`.github/workflows/e2e.yaml`](../../../.github/workflows/e2e.yaml) runs one proof per job on `ubuntu-24.04`, against a Postgres service.
Every script the `hosted` list of `.github/e2e-scripts.json` names runs there, and the `daemon-go` job of `ci.yaml` also runs `stage1-skeleton.sh`.
A proof whose row sets `omp` gets the Oh My Pi `.omp-pin` names, installed by `.github/actions/install-omp` and named to the script as `LEGION_OMP_PATH`:
`role-prompt-rule.sh`, `late-completion.sh`, `claim-compaction.sh`, `provider-error-retry.sh` and `live-rig-smoke.sh` run their panes on it, each pane answered by a model stand-in of its driver's own, so they need no model route.
None of them needs a secret, and none there may:
No API key goes into this repository, and a smoke test which calls a model runs in the deployment repository on workload identity federation.
The workflow refuses every other script by name with that row's `needs` text.
`.github/e2e-scripts.json` holds both lists, and a script in neither fails the run.

A person or a role starts a proof two ways, and takes no devbox for either:

```sh
gh workflow run e2e.yaml -f script=child-adoption   # one proof, with or without the .sh
gh pr edit <number> --add-label e2e                    # every hosted proof, on that pull request
```

A nightly run makes the whole hosted set on `main`:
GitHub starts a scheduled run from the default branch alone, so it proves main's scripts, never a pull request's.

Read the result, and take the evidence:

```sh
gh run list --workflow e2e.yaml --limit 5
gh run view <run id>        # one job per proof, each named for its script, and which one failed
gh run view --log --job <job id>
gh run download <run id>    # every evidence directory the run uploaded
```

Each job writes its evidence to one directory and uploads it as `e2e-<script>-<run id>-<run attempt>`, on a pass and on a failure.
The job sets the evidence variable of the script it runs, as `.github/e2e-scripts.json` names each, so that script writes its transcript and its logs there:

- `BEHIND_ENTRY_FENCE_EVIDENCE_DIR`

- `CHILD_ADOPTION_EVIDENCE_DIR`

- `CLAIM_COMPACTION_EVIDENCE_DIR`

- `CONFLICT_ACCEPTING_EVIDENCE_DIR`

- `CONFLICT_MERGER_EVIDENCE_DIR`

- `CONFLICT_NO_TAKEOVER_EVIDENCE_DIR`

- `CONFLICT_RETRO_EVIDENCE_DIR`

- `EXPERIMENT_EVIDENCE_DIR`

- `HANDOFF_RECORDS_EVIDENCE_DIR`

- `ISSUE_POD_START_EVIDENCE_DIR`

- `ISSUE_POD_START_SMALL_EVIDENCE_DIR`

- `LATE_COMPLETION_EVIDENCE_DIR`

- `LEFT_SESSION_CLAIMS_EVIDENCE_DIR`

- `LIVE_RIG_SMOKE_EVIDENCE_DIR`

- `LOOK_NAMES_ITS_CHECK_EVIDENCE_DIR`

- `MERGE_WAIT_READABLE_EVIDENCE_DIR`

- `NATS_CALLOUT_SESSIONS_EVIDENCE_DIR`

- `OWNER_STEPS_CLIENT_EVIDENCE_DIR`

- `OWNER_STEPS_EVIDENCE_DIR`

- `PARENT_WAITS_EVIDENCE_DIR`

- `PHASE_ENTRY_CONVERGE_EVIDENCE_DIR`

- `PLAN_GUIDANCE_EVIDENCE_DIR`

- `PLAN_RATINGS_EVIDENCE_DIR`

- `PRODUCTION_CHECK_LOOK_ID_EVIDENCE_DIR`

- `PROVIDER_ERROR_RETRY_EVIDENCE_DIR`

- `REGISTER_GATE_BASIS_EVIDENCE_DIR`

- `RETRO_AFTER_CLOSE_EVIDENCE_DIR`

- `REVIEW_RANGE_EVIDENCE_DIR`

- `ROLE_PROMPT_RULE_EVIDENCE_DIR`

- `SHARED_CLONE_EVIDENCE_DIR`

- `STEP_RECORDS_EVIDENCE_DIR`

- `SUB_ARCHITECT_EVIDENCE_DIR`

- `TAR_PIN_EVIDENCE_DIR`

It also keeps the run's own output as `output.log` in the same directory, which is what `stage1-skeleton.sh`, `dispatch-claimant-delivery.sh`, `dispatch-broker.sh` and `verification-results.sh` leave a reader:
they take no evidence variable, and that output names the path of what each keeps: a work directory of its own, or each test's tables and go test's output under `TMPDIR` for `dispatch-broker.sh`.
