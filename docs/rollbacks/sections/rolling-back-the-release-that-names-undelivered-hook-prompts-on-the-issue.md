# Rolling back the release that names undelivered hook prompts on the issue

This release holds a hook prompt the Envoy listener refuses to keep in the prompt's own outbox row, and names each prompt that ends undelivered in a Dispatch message on the issue, held for an hour so that every prompt to the same role that ends in that hour joins it ([Idle release](../../kubernetes.md#idle-release), the bullet on a message published to the role topic).
The held message's outbox row carries a new field, `hook_prompts`, beside its `body`: the role and the prompts the message names, which is how the next prompt's end finds it.
The prompt that opens such a message also queues a notice to the issue's architect of a new kind, `hook-prompt-undelivered`.
An earlier release decodes an outbox payload strictly (`DisallowUnknownFields` in `record/outbox.go`) and knows neither the field nor the kind, so a held message or a notice still queued at the rollback fails on its backoff for ever: the issue never gets the message, and the notice fails every state read that passes it (`WaitingNotices`, `pacedCatchUps`).
Run this with the daemon stopped, before the earlier image is pinned:

```sql
update outbox set payload = payload - 'hook_prompts' where kind = 'dispatch_message' and payload ? 'hook_prompts';
delete from outbox where kind = 'notice' and payload->>'kind' = 'hook-prompt-undelivered';
```

The strip costs the message nothing: its `body` holds the text this release wrote from the field at its last write, and the earlier release posts that body when the row comes due.
The delete costs the architect the notice of each message still held, which names nothing the message does not.

Roll the Envoy listener back before the daemon.
An earlier daemon ends a hook prompt's row, and a phase-ended message's row, at the `404` a listener of this release answers it, and the message is lost (`scripts/e2e/hook-prompt-two-builds.sh` shows it for the hook prompt); an earlier listener keeps either for the role's next holder, as the earlier daemon expects.
This change writes no column and runs no migration, so no dump and no `alter table` belong here.
