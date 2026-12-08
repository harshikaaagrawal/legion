# Rolling back below the release that guards the controller's pod's memory

The release that added the memory guard in the controller's pod ([The memory guard in the controller's pod](../../kubernetes.md#the-memory-guard-in-the-controllers-pod)) is the one whose `packages/daemon/internal/api/version.go` carries the entry for `dispatch://INFRA-3531`.
Its daemon API contract is 217.
A rollback below it has two steps of its own, and one effect on the controller's pod while that pod still runs.
A rollback below the release that guards an issue pod's memory also takes the steps of that release's own section, [Rolling back below the release that guards an issue pod's memory](rolling-back-below-the-release-that-guards-an-issue-pods-memory.md#rolling-back-below-the-release-that-guards-an-issue-pods-memory).

**`controller_pod` must come out of `legion.yaml` first.**
An earlier loader refuses the member by name (`unknown key runtime.kubernetes.memory_guard.controller_pod`), so its daemon does not start while the member stands.
Take `controller_pod` out before the earlier image is pinned, and `legion config check` on the earlier image reads the file clean.
A file that never set the member needs nothing.

**Delete the unsent `memory-guard-kill` notices, once.**
Each kill is a `controller_notice` outbox row whose payload's `kind` is `memory-guard-kill`.
A sent notice leaves no row, so the rows that stand are the notices this release wrote and had not sent when its daemon stopped.
An earlier release cannot send them: it refuses a controller notice of a kind it does not know (`record.DecodeOutboxPayload`, `unknown controller notice kind`), and its runner retries such a row on its backoff for ever.
Stop this release's daemon, and run the block below once before the earlier release starts:

```sh
PGPASSFILE=<pgpass file> psql '<postgres_url>' -X -v ON_ERROR_STOP=1 <<'SQL'
begin;
delete from outbox where kind = 'controller_notice' and payload->>'kind' = 'memory-guard-kill';
commit;
SQL
```

It prints `BEGIN`, `DELETE <n>` for the notices it drops, and `COMMIT`.
A rerun prints `DELETE 0` and changes nothing.
The controller is not told of the kills those rows held, and the `ended` line of each kill stays in the `controller` container's log.
This release adds no store migration, so nothing else in the database needs a statement.

**The controller's pod of this release's image runs with the guard off under an earlier daemon.**
An earlier daemon re-adopts the running controller pod and keeps it at the relaunch that installs its plugins ([Pinning a release that drops what a running pod still uses](../../kubernetes.md#pinning-a-release-that-drops-what-a-running-pod-still-uses)), so the pod this release made goes on running after the earlier daemon starts.
The earlier daemon's answer to its launcher's hello carries no `memoryGuard` member, which the guard reads as "off" (`launcher: memory guard: off: the daemon's acknowledgement carries no settings`).
From that answer on the guard ends nothing, and the launcher sends no `launcher_memory_kill` frame on that connection: a report waiting then is dropped with a line.
Such a pod is bounded by the kernel's stop of the whole container alone, until a launch that installs nothing replaces it with a pod of the earlier image.
