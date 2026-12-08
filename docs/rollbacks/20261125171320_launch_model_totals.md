20261125171320_launch_model_totals adds the table `claim_launches` and the column `step_starts.start_totals`, and touches none of the six, so the block holds over it.
A rollback past it first runs the way back of [its own section](#rolling-back-the-release-that-counts-each-steps-models), which drops both and deletes its version row.

A rollback of a store that the release that counts each step's models migrated runs [its way back](#rolling-back-the-release-that-counts-each-steps-models), which deletes the row of 20261125171320, before every other way back in [`docs/rollbacks/`](README.md), the line of [`20261127193428_claim_left`](20261127193428_claim_left.md)'s among them.

# Rolling back the release that counts each step's models

This release names, on the end of each step record, the model the step's role was set to (`set_model`) and each model that answered (`answers`).
Its migration `20261125171320_launch_model_totals.up.sql` adds the table `claim_launches` and the column `step_starts.start_totals`.
The table holds each launch of a claim, with the newest read of its totals that a step used and its final totals.
The column holds what each step's start read of its agent.

The release before cannot run on what this release leaves:

- It decodes a queued `step_record` row strictly (`DecodeOutboxPayload` in `record/outbox.go`).
  It fails a row that names `set_model` or `answers` at every attempt, so the end of that step never reaches Dispatch.

- Its start of a step leaves `start_totals` as the run before kept it, since it names the column in no statement.
  After a roll forward, the end of such a run would count from the read of an earlier run.

Run the way back below with every daemon of the database stopped, before the earlier image is pinned.
Run it in one `psql '<postgres_dsn>' -X -v ON_ERROR_STOP=1` session, before the block of any older release, each in its file of [`docs/rollbacks/`](README.md) or in [Pinning a release that drops what a running pod still uses](../kubernetes.md#pinning-a-release-that-drops-what-a-running-pod-still-uses):

```sql
begin;
update outbox set payload = payload - 'set_model' - 'answers' where kind = 'step_record';
alter table step_starts drop column start_totals;
drop table claim_launches;
delete from schema_version where version = 20261125171320;
commit;
```

The header of `20261125171320_launch_model_totals.up.sql` carries this same block.
The `update` takes the two keys off each queued step record, so the end of that step lands with no counts.
The `alter` and the `drop` take the column and the table.
The `delete` makes the roll forward's `Migrate` apply the migration again, which adds them back empty.
The block is one transaction, so a run that fails changes nothing.
A second run after a whole one stops at the `alter`, since the first run took the column.

**Every daemon sharing the database moves together.**
The table, the column and the outbox are shared by every project's daemon on the database, and the block names no project.
A daemon of this release left running fails each claim write once the table is gone, since that write adds the launch's row.
So roll back and roll forward every daemon of one database in the same change.

What the way back costs is the counts of each step whose end had not reached Dispatch, and the kept reads of each launch.
After the roll forward, each step that started before it ends with no set model and no counts, since its start kept no read.
