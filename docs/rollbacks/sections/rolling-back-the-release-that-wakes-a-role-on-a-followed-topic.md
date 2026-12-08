# Rolling back the release that wakes a role on a followed topic

This release queues a `supervise` start with wake kind `followed_topic` when a message on a followed topic wakes a released role.
An earlier daemon does not recognize that wake kind and retries the start every time it fails to decode the row.
This change adds no database migration.

At the rollback, with the project's daemon stopped and before the earlier image is pinned, run the statement below once in `psql '<postgres_dsn>' -X -v ON_ERROR_STOP=1`, with `<PROJECT>` the key of the project whose daemon rolls back.
It rewrites each unfinished `supervise` start with wake kind `followed_topic` to `agent_message` for that project.
The outbox is shared by every project's daemon on the database, so the statement takes only the rows of the project that rolls back (`split_part(issue, '-', 1)` is the row's project, since a project key holds no hyphen).
The outbox deletes finished rows, so the statement has no completion flag to check.
The earlier daemon decodes `agent_message` and wakes the same claim the same way.
The statement keeps the wake detail and the rest of the payload unchanged.
A second run changes nothing.

```sql
update outbox set payload = jsonb_set(payload, '{wakeKind}', '"agent_message"')
  where kind = 'supervise' and payload->>'op' = 'start'
    and payload->>'wakeKind' = 'followed_topic'
    and split_part(issue, '-', 1) = '<PROJECT>';
```
