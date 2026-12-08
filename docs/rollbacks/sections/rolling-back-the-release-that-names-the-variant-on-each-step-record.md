# Rolling back the release that names the variant on each step record

This release adds no outbox kind and no migration.
Where a draw put an issue in an experiment's group, by an arm that sets `plan`, it writes that experiment and the variant drawn as two more members, `experiment` and `variant`, of the issue's `step_record` rows, and the daemon sends the two after the record, on the record's experiment route (`PUT /api/v1/issues/{key}/steps/{id}/experiment`), from the same row.
A draw of the `memory` experiment, or of an experiment whose arms set no `plan`, was never on a record, so the rollback costs it nothing.
The daemon and Dispatch deploy in either order: a Dispatch without the experiment route takes the record on its step route or its rating route, answers the experiment route `404 NOT_FOUND` "no route for …", and the row waits as a role holders' publication does ([Rolling back the release that publishes each issue's role sessions to Dispatch](../20261116165926_role_holders_publish.md#rolling-back-the-release-that-publishes-each-issues-role-sessions-to-dispatch)), logging `outbox row waits` and no ERROR line, until Dispatch has the route.
Each run of a waiting row sends the record again before the variant, which changes nothing Dispatch holds, since Dispatch keeps each field a record already holds.
The daemon also keeps each start's whole write in `step_starts.record`, so a kept start carries the two members too.

**A queued row and a kept start must lose the pair before the earlier image is pinned.**
An earlier release decodes an outbox payload strictly (`record.DecodeOutboxPayload`, `DisallowUnknownFields`) and knows neither `experiment` nor `variant`, so a `step_record` row still carrying them fails its decode at every attempt, logs the failure each time and is retried on its backoff until the roll forward, and its record reaches Dispatch only where this release's run had already written it.
A kept start can become such a row later.
A rollback past the release that records each step re-arms that release's roll forward ([Rolling back the release that records each step](../20261117000528_outbox_kinds_with_the_step_record.md#rolling-back-the-release-that-records-each-step)).
At the next roll forward, `20261117064152_step_starts_roll_forward` copies the kept start of each run an earlier release ended into a new `step_record` row.
Every image from the release that records each step on applies that migration, so a release older than this one would refuse such a row at every attempt.
Run this with the daemon of the project that rolls back stopped, before its earlier image is pinned, with `<PROJECT>` replaced by the project's key: `project` in its `legion.yaml`, the part of each of its issue keys before the hyphen, such as `LEGION`:

```sql
-- The experiment and the variant of the step records one project still has queued.
update outbox set payload = payload - 'experiment' - 'variant'
where kind = 'step_record' and (payload ? 'experiment' or payload ? 'variant')
  and split_part(issue, '-', 1) = '<PROJECT>';
-- The experiment and the variant of the starts one project keeps.
update step_starts set record = record - 'experiment' - 'variant'
where (record ? 'experiment' or record ? 'variant')
  and split_part(issue, '-', 1) = '<PROJECT>';
```

This block is the one source of its statements.
`internal/store`'s `TestTheStepVariantWayBackLeavesWhatTheReleaseBeforeReads` runs it over queued rows and kept starts of two projects, from the copy `internal/store/step_variant_way_back_extract.txt`, and reads each row and each kept start of the project that rolls back as the release before this one reads it and each of the other project's as this release left it; `internal/textcheck`'s `TestTheStepVariantWayBackExtractIsTheGuidesBlock` holds that copy to this block, so change the two in one commit.

The block deletes no row and changes no other member of a payload or a kept start, so each row keeps its retry state and then writes its record, with its rating where it carries one, under the earlier release.
Each project rolls back on its own, as for the release that rates each plan ([Rolling back the release that rates each plan](../20261117023932_outbox_kinds_with_the_plan_record.md#rolling-back-the-release-that-rates-each-plan)): each statement names the project, and a daemon left on this release still sends its own variants.
What it costs is the variant of each of those records that had not reached Dispatch: the read of that issue's steps and the read of the project's finished issues name no variant for that run, and nothing else of the issue changes.
An end the daemon writes later from a kept start the block changed names no variant either.
That costs nothing more: Dispatch keeps the variant the run's start sent, so a read misses it only where that start's own variant had not reached Dispatch.
The records the earlier release writes while it runs name no variant either, and nothing writes them again after the roll forward.
Where the earlier release wrote every record of an issue's newest run, those two reads name no variant for that run after the roll forward.
A variant that reached Dispatch before the rollback stays there; its row can still be queued when the daemon stopped, or failed to record the row as done, after the write (it runs such a row again when its lease expires, `settle` in `daemon/outbox.go`).
