20261121103000_slots_reading_times, of cybermonklabs/legion#6728, adds the tables `issue_holds` and `slot_waits` and the column `claims.stopped_at`, and touches none of the six, so the block holds over it, and a rollback to a release before it runs the way back of its own section first, [Rolling back the release that reads the slots](#rolling-back-the-release-that-reads-the-slots), which deletes the queued tick notices that carry `slots`, drops the two tables and the column and deletes its version row.

# Rolling back the release that reads the slots

This release reads what each holder of an admission slot is doing, and since when: the slots reading of `legion state`, of `admission.slots` in its JSON body, and of the field `slots` of the controller's tick notice.
Its migration `20261121103000_slots_reading_times` adds the three times that reading dates a holder by, which the record did not hold before.
The table `issue_holds` holds when the hold of a held issue began.
The table `slot_waits` holds when a slot holder began to wait on another issue while it keeps its slot.
The column `claims.stopped_at` holds when a suspended or a retired claim stopped.
The earlier release names none of the three, so after a rollback each would go stale.

Stop every daemon of the database before running the rollback steps.

**A queued tick notice that carries `slots` must go before the earlier image is pinned.**
An earlier release decodes an outbox payload strictly (`DisallowUnknownFields` in `record/outbox.go`) and knows no field `slots`.
A tick notice still queued at the rollback then fails on every attempt, and the tick reaches nobody.
Run this with every daemon of the database stopped, before the earlier image is pinned, through `psql '<postgres_dsn>' -X -v ON_ERROR_STOP=1`:

```sql
begin;
delete from outbox where kind = 'controller_notice' and payload->>'kind' = 'tick' and payload ? 'slots';
drop table if exists slot_waits;
drop table if exists issue_holds;
alter table claims drop column if exists stopped_at;
delete from schema_version where version = 20261121103000;
commit;
```

The header of `20261121103000_slots_reading_times.up.sql` carries this same block.
The delete costs one tick: the next tick of the daemon that runs queues another.
The delete of the version row is what lets the roll forward run the migration again.
After the roll forward, each state that began before it reads with no time, as at the first upgrade.

**Every daemon sharing the database moves together.**
Several projects' daemons can share one database ([Daemon-launched controller](../kubernetes.md#daemon-launched-controller), step 3), and the two tables, the claims table and the outbox hold the rows of every project.
Upgrade, and roll back, every daemon of one database in the same change.
