# Rolling back the release that reads a claim again after the store refuses its write

This release reads a claim again from the store when the store refuses a write of that claim (dispatch://INFRA-4099).
It builds the daemon's memory of the claim again over the row it reads, so the daemon's memory and the store agree.
It also tells the issue's architect and the project's controller of each such refusal once, in a notice of a new kind, `claim-write-refused`: a `notice` row to the architect and a `controller_notice` row to the controller.
The architect acts only when the claim's role stays stuck for more than one probe interval (`probe_interval_seconds`), and then sends the claim and the notice to the controller.
The controller files the refusal as a defect of the daemon, with the claim, the SQLSTATE and the constraint.
An earlier release refuses a row of that kind at each attempt (`unknown notice kind`, `validNoticeKind` in `record/outbox.go`), so the row fails on its backoff for ever.
While that backoff holds the row ahead of now, the row fails every read of the project's state that passes it (`WaitingNotices`, `pacedCatchUps`).
Run this with the daemon stopped, before the earlier image is pinned:

```sql
-- The notices to an architect and to the controller of a claim write the store refused.
delete from outbox where kind in ('notice', 'controller_notice') and payload->>'kind' = 'claim-write-refused';
```

Each deleted row costs one architect, or the controller, one notice of one refused claim write, and the refusal's lines stay in the daemon's log.
This release adds no migration, so no dump and no `alter table` belong here.
It records each refusal it told as a row of `processed_events`, whose id is `claim-write-refused:<claim>:<generation>:<SQLSTATE>:<constraint>`.
An earlier release reads no such row, so the rollback needs no statement for those rows.
