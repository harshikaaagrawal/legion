20261113082214_outbox_kinds_with_the_update_ask, of cybermonklabs/legion#3982, touches none of the six either, so the block holds over it too, and a rollback to a release before it reverses it by its own steps.

# Rolling back the release whose update round ends at its bound

This release's migration `20261113110610_drop_claim_update_answer_marks` takes two columns off `claims`: `update_answered_by_turn_end` and `update_reasked_for_push_check`, which the two `alter` statements below add back.
This release reads neither column and writes neither column.
It takes no turn's end as an answer, it takes no answer back, and it asks no worker a second time once an ask has reached its session.
Pull request cybermonklabs/legion#2792 added both columns in `store/migrations/20261105022045_claim_update_answer_marks.up.sql`.
The commit it merged as, `c82087d74996`, is release `legion-v19.16.0`, so every release from `legion-v19.16.0` on carries the two columns.
Each of those releases names both columns in its claim read (`claimSelect` in `packages/daemon/internal/store/claims.go`) and in its `PutClaim` insert and on-conflict update.
So after this migration drops the columns, a release from `legion-v19.16.0` on fails every claim read and every claim write until the columns are back.
That is every launch, turn and sweep that daemon makes.
Run this with the daemon stopped, before you pin that image:

```sql
alter table claims add column if not exists update_answered_by_turn_end boolean not null default false;
alter table claims add column if not exists update_reasked_for_push_check boolean not null default false;
delete from schema_version where version = 20261113110610;
delete from outbox where kind = 'update_ask';
update claims set update_tasked_at = null where update_round like 'pod:%' and update_signalled_at is null;
```

Nothing else of #2792 must come back.
Every claim row takes the default, `false`, in both columns.
That daemon reads `false` as an answer that the `ready_for_update` call gave, and as a claim that no round asked a second time.
So that daemon reads each answer that an open round holds as an answer of the call.
A turn that daemon did not prompt then takes such an answer back, and that daemon asks the role again, as it does for every answer of the call.
The `schema_version` delete removes the row that `schema_version` records for this migration, so a later roll forward to this release applies the migration again.
With the row left, that roll forward would skip the migration (its `Migrate` applies only the migrations that `schema_version` does not record, `versionRecorded` in `internal/store/store.go`), and the reset of the open pod rounds would not run again.
The earlier release opens a round on every pod that drifts, and it writes `update_tasked_at` when it queues its task, which this release reads as the mark of its own Envoy ask.
So without the reset, this release would never ask a role of such a round, and it would replace the pod of a round older than `pod_update_grace_minutes` at the first sweep.
The roll forward runs the whole file again: its two `drop column` statements succeed because the rollback added the two columns back, and then the reset runs.
A rollback to a release before `legion-v19.16.0` needs the same five statements.
Such a release names neither column in `packages/daemon/internal/store/claims.go`, but `legion-v19.15.0` also opens a `pod:` round on every pod that drifts and writes `update_tasked_at` when it queues its task, so it needs the `schema_version` delete for the same reason as above.
It needs the two `alter` statements beside that delete so that the `drop column` statements that run again at the roll forward succeed.
An earlier release reads no `pod_update_grace_minutes` and refuses it as `unknown key pod_update_grace_minutes`, so remove that key from `legion.yaml` before you pin the earlier image, where the file sets it.
The last `delete` removes every queued `update_ask` outbox row.
The earlier release puts that kind in no outbox lane (`laneKinds` in `record/outbox.go`), so it never decodes or runs such a row, and the row holds back no other row.
But the earlier release has no bound, so a pod round that was open at the rollback can still be open at the roll forward, and its claim still records that round.
Left in place, the row would then publish the ask it was queued with, which names the end of the round as it was before the reset, and that moment can be past.
The roll forward does not need the row: it resets every pod round that the earlier release opened or kept open, as the first deploy did, and then asks again each role of such a round that has not answered.
The `update` clears the ask mark (`update_tasked_at`) of every claim of a pod round that has not answered.
The earlier release reads that mark as the moment it queued its own task, and it asks the role again only once its re-ask bound has passed since that moment, 1 hour by default (`askForUpdate` and `updateReaskDue` in `internal/supervise/table.go` on that release).
This release writes the mark only once its Envoy ask reached a session (`Machine.PublishUpdateAsk`), so a role whose `update_ask` row the `delete from outbox` above removes has no mark of that ask.
With the mark cleared, the earlier release queues its task at once for each role of an open pod round that has not answered.
A claim that has answered keeps its mark, and the earlier release asks no claim that has answered.
A rollback to a release that writes the mark when it queues its ask (any release before migration `20261117200337`) asks once more each role whose ask of an open round is still queued at the rollback: that release reads such a claim as unasked and queues its own ask beside the row, so the role can read the ask twice.

**Every daemon sharing the database moves together.**
Several projects' daemons can share one database ([Daemon-launched controller](../kubernetes.md#daemon-launched-controller), step 3), and `claims` is one table for all of them, with the project in a column of each row (`store/migrations/0002_claims.up.sql`).
This migration's two `drop column` statements and its reset act on every project's claims, not only on the claims of the project whose daemon ran it.
So once one daemon has run this migration, a daemon of the same database that is still on the earlier release fails every claim read and every claim write, and the reset starts again the open pod rounds of every project.
The statements above act on every project's claims in the same way.
Deploy, roll back and roll forward every daemon of one database in the same change, and run the statements above only when all of those daemons are stopped.
