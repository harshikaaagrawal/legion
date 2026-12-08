20261129151407_pod_replacement_pause_hold adds the nullable `pod_replacements.pause_hold_id` column and touches none of the six tables in the phase entry block.
A rollback that keeps `pod_replacements` can leave the column and the version row in place (the migration's header).

A rollback of a store that the release with `20261129151407_pod_replacement_pause_hold.up.sql` migrated runs that migration's rollback before dropping `pod_replacements`, while a rollback that keeps the table can keep the nullable column and its version row.

# Rolling back the release that reads every head of a held pod

The release that releases a held pod nothing needs after a project's resume is the one whose `packages/daemon/internal/api` carries the contract entry `20261129150644` (`pod-held-by-pause-after-resume`, dispatch://INFRA-6576).
It adds one key to an outbox row, `allHeads` on the `issue_bundle` row of the workspace check of such a pod's release (`record.IssueWorkspaceCheck.AllHeads`).
It adds one key to the launcher's frames, `allHeads` on a workspace read and on its reply (`shimwire.WorkspaceWork`, `shimwire.WorkspaceWorkResult`).
Its migration `20261129151407_pod_replacement_pause_hold` adds the column `pod_replacements.pause_hold_id`.

An earlier daemon decodes an outbox payload strictly (`DisallowUnknownFields` in `record/outbox.go`), so it refuses an `issue_bundle` row that carries `allHeads` and retries it on its backoff for ever.
Do not take the key off such a row: the earlier launcher's read would then count only the work under a working copy or a bookmark, and the release would delete a disk that holds a side head or a Git-only ref.
Each such row ends within its read's budget, so let them end while this release still runs, and pin the earlier image only once this read prints 0:

```sh
PGPASSFILE=<pgpass file> psql '<postgres_url>' -XAt -c "select count(*) from outbox where kind = 'issue_bundle' and payload ? 'allHeads'"
```

The earlier release reads no `pause_hold_id` and writes none, so the column can stay; the migration's header gives its way back.
After the rollback, the earlier release keeps each held pod after the resume until one of its roles becomes ready, so resume one role of each, as [Rolling back the project pause](20261115194357_project_pause.md#rolling-back-the-project-pause) says for a pod that a pause still holds.

The daemon and the worker image can differ for a time in either direction.
An earlier daemon asks no launcher for the all-heads read, and a launcher of this release answers its ordinary read as before.
An earlier launcher cannot make the all-heads read, so this release's daemon keeps each held pod on such an image, logs why, and replaces or releases none of them.
