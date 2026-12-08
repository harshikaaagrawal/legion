# Rolling back below the release that guards an issue pod's memory

The release that added the memory guard in an issue pod's launcher ([The memory guard in an issue pod](../../kubernetes.md#the-memory-guard-in-an-issue-pod)) is the one whose `packages/daemon/internal/api/version.go` carries the entry for `dispatch://INFRA-3557`.
Its daemon API contract is 144.
A rollback below it has one step of its own, and one effect on the pods that still run.

**`runtime.kubernetes.memory_guard` must come out of `legion.yaml` first.**
An earlier loader knows no such key and refuses the file by name (`unknown key runtime.kubernetes.memory_guard`), so its daemon does not start while the block stands.
Take the block out before the earlier image is pinned, and `legion start --check-config` on the earlier image reads the file clean.
A file that never set the block needs nothing.

**A pod of this release's worker image runs with the guard off under an earlier daemon.**
No launch replaces a running issue pod for an image change alone ([Pinning a release that drops what a running pod still uses](../../kubernetes.md#pinning-a-release-that-drops-what-a-running-pod-still-uses)), so the issue pods this release made go on running after the earlier daemon starts.
Each of their launchers starts its guard at the defaults, and the earlier daemon's answer to each hello carries no `memoryGuard` member, which the guard reads as "off" (`launcher: memory guard: off: the daemon's acknowledgement carries no settings`).
From that answer on the guard ends nothing, and the launcher sends no `launcher_memory_kill` frame on that connection, since that daemon would close the connection on a frame it does not know: a report waiting then is dropped with a line.
Such a pod is bounded by the kernel's stop of the whole container alone, as every pod was before this release, until a launch replaces it with a pod of the earlier image.

**Nothing in the database needs a statement.**
This release adds no store migration.
The note a kill sends is a `role_message` outbox row (`record.RoleMessage`), a kind the release before it already decodes, so a note still queued at the rollback is delivered as any other role message.
