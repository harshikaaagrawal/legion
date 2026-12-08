# Rolling back the release that names the checks a merge forward waits on

This release puts off an ask of `required-check-not-green` while a check of the conflicting head runs, and asks once the head's checks end, if a check the base requires then has no pass on the head.
It names each required check with no pass on the record's ask and on its `merge_forward` rows, under the key `checks`.
It adds no migration: a `merge_forward` row's payload and `pull_requests.merge_forward` are JSON.
The release before decodes a `merge_forward` row strictly (`DecodeOutboxPayload`, `DisallowUnknownFields`, in `record/outbox.go`) and refuses one that carries `checks`.
That refusal is no permanent refusal for that kind (`permanentRefusal` in `internal/daemon/outbox.go`), so it fails the row at every attempt and retries it on its backoff until the roll forward.
Run this with the daemon stopped, before the earlier image is pinned:

```sql
-- An ask or a hold of required-check-not-green: the names it carries, which the release before knows as no field.
update outbox set payload = payload - 'checks'
 where kind = 'merge_forward' and split_part(issue, '-', 1) = '<PROJECT>' and payload ? 'checks';
```

A row loses only the names: it then states the release before's sentence for `required-check-not-green`, which the release before decodes and delivers.
`pull_requests.merge_forward` can hold the key `checks`.
The release before decodes that column without it (`json.Unmarshal` in `record/store.go`), and its next write of the pull request's record drops it.
The statement takes the rows of the project that rolls back alone (`split_part(issue, '-', 1)` is a row's project), so one project can roll back while another stays on this release.
