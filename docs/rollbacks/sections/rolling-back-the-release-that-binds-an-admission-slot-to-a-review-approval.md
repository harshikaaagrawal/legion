# Rolling back the release that binds an admission slot to a review approval

Migration `20261201135504_slot_binding.up.sql` adds nullable columns on `issues` for the effective approval that keeps a slot in `accepting`, `retro` or `merging`.
An issue already past review at upgrade receives no binding.
An earlier daemon gives the slot back in those phases, so a queued start marked `needsSlot` in one of them cannot run under that daemon.

Stop the daemon of the project that rolls back before re-pinning the earlier image.
Run the last paragraph of the migration's header in one `psql` session with `ON_ERROR_STOP=1`, replacing `<PROJECT>` with the project's key (`project` in `legion.yaml`).
It unmarks every such start of the project, leased or not: the stopped daemon finishes no lease it holds, and a start left marked would never run under the earlier daemon.

```sql
begin;
update outbox set payload = payload - 'needsSlot'
where kind = 'supervise' and payload->>'op' = 'start' and payload->>'needsSlot' = 'true'
  and payload->>'phase' in ('accepting', 'retro', 'merging') and split_part(issue, '-', 1) = '<PROJECT>';
update issues set slot_binding_tree = null, slot_binding_generation = null, slot_binding_task = null,
  slot_binding_pr = null, slot_binding_entry = null, slot_binding_head = null, slot_binding_at = null,
  slot_binding_owed = null where project = '<PROJECT>' and slot_binding_tree is not null;
commit;
```

The rollback keeps each row's identity and retry state, leaves the columns and migration version in place, and changes no other project's rows.
A roll forward sees no binding left by work the earlier daemon could have changed.
