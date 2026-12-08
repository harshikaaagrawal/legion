20261115060739_claim_suspended_by_controller, of cybermonklabs/legion#4065, writes the claims' check `claims_suspended_by_check` again with the source `controller` added, and touches none of the six, so the block holds over it; a rollback to a release before it needs no statement for the check, and the steps of its own section, [Rolling back the release whose controller acts on agents and whose daemon tells a held role of a merge hold](#rolling-back-the-release-whose-controller-acts-on-agents-and-whose-daemon-tells-a-held-role-of-a-merge-hold), hand the suspension of each agent the controller suspended to the operator, so that it stays suspended through the rollback.

# Rolling back the release whose controller acts on agents and whose daemon tells a held role of a merge hold

This release adds the outbox kind `merge_holds_changed`, the notice kind `merge-holds-changed`, and a suspension source of a claim, `controller`.
It serves the project's controller six actions on an agent, `POST /legion/v1/claims/compact` and `POST /legion/v1/claims/fresh-session`, which it served before, and `POST /legion/v1/agents/stop`, `agents/retry`, `agents/suspend` and `agents/resume`, and it refuses every other grant, an architect's included, `403 CONTROLLER_REQUIRED` at all six (`agentDoor`, `packages/daemon/internal/api/agentdoor.go`).
Its migration `20261126110259_merge_holds_changed` adds the outbox kind to the outbox's kind check (`outbox_kind_check`), and it writes the whole list, `step_record`, `plan_record`, `conflict_confirm`, `merge_forward`, `design_changes`, `phase_ended`, `pending_basis_seed` and `reparent_seed` among its kinds, and its version stands above `20261122154643_outbox_kinds_with_the_basis_seeds`, `20261119203047_design_news`, `20261119003157_conflict_reads_and_merge_forward`, `20261117023932_outbox_kinds_with_the_plan_record` and `20261117000528_outbox_kinds_with_the_step_record`, whose lists do not name the kind, so none of those lists runs after it.
Seven migrations write the list after it, `20261126163320_state_events` ([Rolling out and rolling back the release that publishes the daemon's state events](20261126163320_state_events.md#rolling-out-and-rolling-back-the-release-that-publishes-the-daemons-state-events)), `20261126164240_run_retros` ([Rolling back the release that runs a closed issue's retro after its close](20261126164240_run_retros.md#rolling-back-the-release-that-runs-a-closed-issues-retro-after-its-close)), `20261129041016_drop_merge_holds` ([Rolling back the release that removes the project merge holds](20261129041016_drop_merge_holds.md#rolling-back-the-release-that-removes-the-project-merge-holds)), the controller publication's `20261201022639_project_controller_publish`, and then the done-by-checks release's `20261201223437_done_by_checks` and then the merged-new-work release's `20261201223438_merged_new_work` and then the task copies' `20261202072600_task_copies`, in that order: the first two keep `merge_holds_changed`, and the last five take it out.
Its migration `20261115060739_claim_suspended_by_controller` adds the source to the claims' check (`claims_suspended_by_check`).
The migrations change no column.
This release also tells an issue's architect of a run of provider errors, in a `notice` row of the kind `provider-errors`, which only the controller was told before.
Its migration `20261115121838_drop_controller_wakes_for_nothing` deletes the queued controller notices of `awaiting-person` and `unslotted`, the two kinds this release no longer writes, and the rollback needs no statement for it: the earlier release writes and runs both kinds again.

**The rows of the new kinds must go before the earlier image is pinned.**
A `merge_holds_changed` row tells the merger of an issue in `merging` that the project's merge holds document changed, and a `notice` row of kind `merge-holds-changed` tells the architect of an issue in `accepting` the same.
An earlier release puts no `merge_holds_changed` row in an outbox lane (`laneKinds` in `record/outbox.go`), so such a row waits through the rollback and runs at the roll forward, when the change it tells of may be long over.
An earlier release refuses the notice at each attempt (`unknown notice kind`, `validNoticeKind` in `record/outbox.go`), so nobody gets it.
Run this with the daemon stopped, before the earlier image is pinned:

```sql
-- The message to a merger, and the notice to an architect, that the merge holds document changed.
delete from outbox where kind = 'merge_holds_changed';
delete from outbox where kind = 'notice' and payload->>'kind' = 'merge-holds-changed';
```

Each deleted row costs one thing: one merger or one architect is not told of one change of the merge holds document.
After the rollback, no role reads that document, because the earlier release's role prompts and skills do not name it, so a line in it holds no sign-off and no merge.

**The architect's `provider-errors` notices must go as well.**
An earlier release refuses a `notice` row of that kind at each attempt (`unknown notice kind`, `validNoticeKind` in `record/outbox.go`), so the row fails on its backoff for ever, and while that backoff holds it ahead of now it fails every read of the project's state that passes it (`WaitingNotices`, `pacedCatchUps`).
Run this with the daemon stopped, before the earlier image is pinned:

```sql
-- The notices to an architect of a run of provider errors. The controller's rows stay.
delete from outbox where kind = 'notice' and payload->>'kind' = 'provider-errors';
```

Each deleted row costs one architect one notice of one run of provider errors.
The controller's `controller_notice` row of a run of provider errors stays, and the earlier release sends it.

**The earlier release does not hold an agent that the controller suspended, unless you move its suspension to the operator.**
An earlier release keeps an agent suspended against its own rules only when the operator suspended it (`suspended_by = 'operator'`, supervise's `RuleHolds` and the repair in `admit.go`), and it treats every other suspended agent as one the daemon itself suspended, which its rules start again.
To keep each such agent suspended through the rollback, run this with the daemon stopped, before the earlier image is pinned:

```sql
-- Hand each suspension the controller holds to the operator.
update claims set suspended_by = 'operator'
  where state = 'suspended' and suspended_by = 'controller';
```

It prints `UPDATE <n>`, and a rerun prints `UPDATE 0`.
Each agent whose suspension moved then stays suspended until the operator resumes it with `legion claims resume`, or the controller starts it in a new session with `fresh_session`: the earlier release gives the controller no `resume_agent`.
Leave the statement out, and the earlier release treats each such agent as one the daemon suspended, which its rules start again.
The two checks keep the new names after the rollback, and the rollback needs no statement for them: an earlier release never writes them, so the checks refuse nothing that release writes.
The kind check also keeps every kind of the list of `20261122154643_outbox_kinds_with_the_basis_seeds`, `conflict_confirm`, `merge_forward`, `design_changes`, `phase_ended`, `pending_basis_seed` and `reparent_seed` among them, so it refuses no row the earlier release writes either.

**`runtime.kubernetes.pod.controller_service_account` must go before the earlier image is pinned.**
This release adds that key, and an earlier release's key table has no row for it, so its loader refuses the file by name (`unknown key runtime.kubernetes.pod.controller_service_account`) and its daemon does not start while the key stands.
Where `legion.yaml` sets it, remove the key before you pin the earlier image.
The earlier release then runs the controller's pod as `runtime.kubernetes.pod.service_account`, the account of every other pod, so the rights that an account of its own gave the controller, such as `delete pods`, go with the key.
