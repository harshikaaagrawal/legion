20261114031356_merge_queue_removal, of dispatch://INFRA-3274, touches none of the six either, so the block holds over it too, and a rollback to a release before it reverses it by its own steps.

# Rolling back the release that tells the merger of a merge-queue removal

This release adds two outbox kinds, and its migration `20261114031356_merge_queue_removal` adds both names to the outbox's kind check (`outbox_kind_check`).
That migration writes the whole list, `update_ask` among its kinds, and its version stands above the update round's `20261113082214`, so the update round's list never runs after it.
Fourteen migrations write the list after it, `20261116165926_role_holders_publish`, `20261117000528_outbox_kinds_with_the_step_record`, `20261117023932_outbox_kinds_with_the_plan_record`, `20261119003157_conflict_reads_and_merge_forward`, `20261119203047_design_news`, the design-gate basis's `20261122154643_outbox_kinds_with_the_basis_seeds` (dispatch://INFRA-3320), the merge-holds release's `20261126110259_merge_holds_changed`, `20261126163320_state_events`, the run retros' `20261126164240_run_retros`, `20261129041016_drop_merge_holds`, the controller publication's `20261201022639_project_controller_publish`, and then the done-by-checks release's `20261201223437_done_by_checks` and then the merged-new-work release's `20261201223438_merged_new_work` and then the task copies' `20261202072600_task_copies`, in that order, and each list keeps both names.
A `merge_queue_read` row is the daemon's read of a pull request that GitHub reported out of the merge queue: one read, or up to five in all while the reads fail.
A `merge_queue_removal` row is the message that tells the issue's merger of that removal.
The migration changes no column.

**The rows of the two new kinds must go before the earlier image is pinned.**
An earlier release puts neither kind in an outbox lane (`laneKinds` in `record/outbox.go`), so it never decodes or runs a row of either kind, and such a row holds back no other row.
Left in place, the row waits through the rollback and runs at the roll forward, when the removal it tells of may be long over.
Run this with the daemon stopped, before the earlier image is pinned:

```sql
-- The read of a pull request that left the merge queue, and the message to its merger.
delete from outbox where kind in ('merge_queue_read', 'merge_queue_removal');
```

Each deleted row costs one thing: a merger is not told of one removal from the merge queue.
A deleted `merge_queue_read` row makes no read of GitHub, so the daemon writes no message for that removal.
A deleted `merge_queue_removal` row is a message that nobody delivers.
After the rollback, the merger runs the earlier release's role prompt, and that prompt does not read the merge queue on the pod's `gh`.
Step 5 of `merger.md` in each release from `legion-v20.5.0` up to this one watches with `gh pr view <n> --json state,mergedAt,isInMergeQueue,mergeStateStatus`, and the pod's `gh` 2.98.0 refuses the field `isInMergeQueue` (`Unknown JSON field`).
So after the rollback a merger learns of a removal only when it reads the pull request on GitHub with a command of its own.

The kind check keeps both names after the rollback, and the rollback needs no statement for it: an earlier release never writes either kind, so the check refuses nothing that release writes.
This release's one-time start of the mergers that the `awaiting_merge` cutover left stopped ([Idle release](../kubernetes.md#idle-release)) adds no outbox kind and no payload field, and its one `processed_events` row is harmless to a rollback.
