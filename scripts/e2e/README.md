# Live proofs

Each script and shared helper owns one document in [`docs/`](docs/).
A new script or helper gets a document of its own there rather than a section of this index, and its link here goes next to the entry of the script or helper it is most like.

## The layout command

`bun scripts/semantic-line-breaks.ts scripts/e2e/README.md $(find scripts/e2e/docs -type f -name '*.md')` checks the layout of this index and of every document, untracked ones among them, and `--write` fixes it.
The older command that [the overview](docs/overview.md) names, `bun scripts/semantic-line-breaks.ts scripts/e2e/README.md`, checks only this index, now that each document is a file of its own.
`bun test scripts/semantic-line-breaks.guides.test.ts` checks the index and every document as well.

## [Overview](docs/overview.md)

## [On a GitHub-hosted runner](docs/github-hosted-runner.md)

## [stage1-skeleton.sh](docs/stage1-skeleton.md)

### [How it fails](docs/stage1-skeleton.md#how-it-fails)

### [In CI](docs/stage1-skeleton.md#in-ci)

## [leak-guard-image-job.sh](docs/leak-guard-image-job.md)

## [pack-memory-job.sh](docs/pack-memory-job.md)

## [repository-cache-burst-job.sh](docs/repository-cache-burst-job.md)

## [claude-backend-tmux.sh](docs/claude-backend-tmux.md)

## [dispatch-live-stop.sh](docs/dispatch-live-stop.md)

### [Real Claude browser checks](docs/dispatch-live-stop.md#real-claude-browser-checks)

## [envoy-session-states.sh](docs/envoy-session-states.md)

## [clean-session-stop-tmux.sh](docs/clean-session-stop-tmux.md)

## [dispatch-session-settings.sh](docs/dispatch-session-settings.md)

## [multi-repo-acceptance.sh](docs/multi-repo-acceptance.md)

## [burstable-kind.sh](docs/burstable-kind.md)

## [controller-sweep-kind.sh](docs/controller-sweep-kind.md)

## [share-volumes-kind.sh](docs/share-volumes-kind.md)

## [shared-clone-kind.sh](docs/shared-clone-kind.md)

## [cache-remake-kind.sh](docs/cache-remake-kind.md)

## [issue-pod-start-kind.sh](docs/issue-pod-start-kind.md)

### [issue-pod-start-small-kind.sh](docs/issue-pod-start-small-kind.md#issue-pod-start-small-kindsh)

## [tar-pin.sh](docs/tar-pin.md)

## [dispatch-claimant-delivery.sh](docs/dispatch-claimant-delivery.md)

## [dispatch-served-addresses.sh](docs/dispatch-served-addresses.md)

## [dispatch-two-builds.sh](docs/dispatch-two-builds.md)

## [dispatch-search-two-builds.sh](docs/dispatch-search-two-builds.md)

## [hook-prompt-two-builds.sh](docs/hook-prompt-two-builds.md)

## [verification-results.sh](docs/verification-results.md)

## [child-adoption.sh](docs/child-adoption.md)

## [sub-architect.sh](docs/sub-architect.md)

## [retro-after-close.sh](docs/retro-after-close.md)

## [conflict-no-takeover.sh](docs/conflict-no-takeover.md)

## [conflict-accepting.sh and conflict-retro.sh](docs/conflict-accepting.md)

## [conflict-retro.sh](docs/conflict-retro.md)

## [conflict-merger.sh](docs/conflict-merger.md)

## [behind-entry-fence.sh](docs/behind-entry-fence.md)

## [merge-wait-readable.sh](docs/merge-wait-readable.md)

## [phase-entry-converge.sh](docs/phase-entry-converge.md)

## [provider-error-retry.sh](docs/provider-error-retry.md)

## [claim-compaction.sh](docs/claim-compaction.md)

## [role-prompt-rule.sh](docs/role-prompt-rule.md)

## [codegraph-text.sh](docs/codegraph-text.md)

## [late-completion.sh](docs/late-completion.md)

## [role-holders-real-sessions.sh](docs/role-holders-real-sessions.md)

## [busy-relaunch-delivery.sh](docs/busy-relaunch-delivery.md)

## [live-rig-smoke.sh](docs/live-rig-smoke.md)

## [handoff-records.sh](docs/handoff-records.md)

## [left-session-claims.sh](docs/left-session-claims.md)

## [register-gate-basis.sh](docs/register-gate-basis.md)

## [register-gate-basis-across-projects.sh](docs/register-gate-basis-across-projects.md)

## [parent-waits.sh](docs/parent-waits.md)

## [approved-version-news.sh](docs/approved-version-news.md)

### [Part one](docs/approved-version-news.md#part-one)

### [The base and the negative control](docs/approved-version-news.md#the-base-and-the-negative-control)

### [Part two](docs/approved-version-news.md#part-two)

## [merger-queued-conflict.sh](docs/merger-queued-conflict.md)

## [dispatch-broker.sh](docs/dispatch-broker.md)

## [step-records.sh](docs/step-records.md)

## [step-records-read.sh](docs/step-records-read.md)

## [plan-ratings.sh](docs/plan-ratings.md)

### [What each check catches](docs/plan-ratings.md#what-each-check-catches)

### [A control to run by hand](docs/plan-ratings.md#a-control-to-run-by-hand)

## [plan-ratings-read.sh](docs/plan-ratings-read.md)

## [plan-guidance.sh](docs/plan-guidance.md)

## [step-models-check.sh](docs/step-models-check.md)

## [review-range.sh](docs/review-range.md)

## [owner-steps.sh](docs/owner-steps.md)

## [look-names-its-check.sh](docs/look-names-its-check.md)

## [production-check-look-id.sh](docs/production-check-look-id.md)

## [owner-steps-client.sh](docs/owner-steps-client.md)

## [delivery-rank.sh](docs/delivery-rank.md)

## [experiment.sh](docs/experiment.md)

## [plan-pointer-drive.sh](docs/plan-pointer-drive.md)

## [envoy-session-delivery.sh](docs/envoy-session-delivery.md)

## [claude-bridge-stop.sh](docs/claude-bridge-stop.md)

### [Negative controls](docs/claude-bridge-stop.md#negative-controls)

## [with-managed-settings.sh](docs/with-managed-settings.md)

## [nats-callout-sessions.sh](docs/nats-callout-sessions.md)

## [forward-count.sh](docs/forward-count.md)

## [lib/loopback-dsn.py](docs/lib/loopback-dsn.md)

## [lib/loopback-dsn.sh](docs/lib/loopback-dsn.md#libloopback-dsnsh)

## [lib/held-port.py](docs/lib/held-port.md)

## [lib/port-file.sh](docs/lib/port-file.md)

## [lib/built-from.sh](docs/lib/built-from.md)

## [lib/pack-plugin.sh](docs/lib/pack-plugin.md)

## [lib/install-plugin-profile.sh](docs/lib/install-plugin-profile.md)

### [The natives download](docs/lib/install-plugin-profile.md#the-natives-download)

## [lib/model-gateway-url.sh](docs/lib/model-gateway-url.md)

## [lib/install-model-gateway.sh](docs/lib/install-model-gateway.md)

## [lib/install-key-file-model-route.sh](docs/lib/install-key-file-model-route.md)

## [lib/model-endpoint.sh](docs/lib/model-endpoint.md)

## [lib/codex-host.sh](docs/lib/codex-host.md)

## [lib/model-gateway-unserved.sh](docs/lib/model-gateway-unserved.md)

## [lib/transcript.sh](docs/lib/transcript.md)

## [lib/run-verdict.sh](docs/lib/run-verdict.md)

## [lib/go-tests-passed.sh](docs/lib/go-tests-passed.md)

## [lib/rig.sh](docs/lib/rig.md)

## [lib/own-group.ts](docs/lib/own-group.md)

## [lib/row-waits.ts](docs/lib/row-waits.md)

## [lib/arg-max-force.sh](docs/lib/arg-max-force.md)

## [lib/proc-root.ts](docs/lib/proc-root.md)

## [lib/process-tree.sh](docs/lib/process-tree.md)

## [lib/two-builds.sh](docs/lib/two-builds.md)

## [lib/nats-image.sh](docs/lib/nats-image.md)

## [lib/omp-home.sh](docs/lib/omp-home.md)

## [lib/leftovers.sh](docs/lib/leftovers.md)

## [lib/operator-dispatch.sh](docs/lib/operator-dispatch.md)

## [lib/workflow.sh](docs/lib/workflow.md)

## [lib/github-apps.sh](docs/lib/github-apps.md)

## [lib/claude-transcript.sh](docs/lib/claude-transcript.md)

## [lib/kind-sandbox.sh](docs/lib/kind-sandbox.md)

## [lib/live-daemon-proof.sh](docs/lib/live-daemon-proof.md)

## [lib/live-rig.sh](docs/lib/live-rig.md)

## [lib/h2-settings.ts](docs/lib/h2-settings.md)

## [lib/dispatch-live-events.ts](docs/lib/dispatch-live-events.md)

## [lib/dispatch-keyed-comment.ts](docs/lib/dispatch-keyed-comment.md)

## [lib/dispatch-thread-pages.ts](docs/lib/dispatch-thread-pages.md)
