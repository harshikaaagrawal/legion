# Rolling back this release

Rolling the image back is not a matter of re-pinning it.
The previous release's boot census refuses an issue Sandbox that owns no volume claim template
— the shape this release makes for every issue — reading it as the tree-volume layout, so its daemon crash-loops until the namespace holds none.
**Every issue Sandbox of the project is deleted before the earlier image is pinned** (`kubectl -n legion delete sandbox <name>` for each, or a tree at a time by its `legion.dev/tree` label), which takes each pod and each pod's disk, so every issue's unpushed work is gone and the earlier release provisions its volumes afresh at the next launch.
Push first, as the cutover does; for an issue whose push you cannot confirm, carry its work out of the pod before the deletion ([Carrying unpushed work out of an issue's pod](../../kubernetes.md#carrying-unpushed-work-out-of-an-issues-pod);
that release's pods have a container per role and no `roles` container, so exec into the implementer's, `-c implementer`).

The database needs no restore for this step.
This release's own migration, 0051, strips the `release` key from queued `issue_suspend` rows and changes no column, and the claims table keeps `workspace_lost` — this release writes and reads it nowhere (`claimSelect`, `internal/store/claims.go`), and it stays rather than being dropped exactly so the earlier release's daemon still finds the claims table it knows.
Migrations here are forward-only, so a dropped column would have made this rollback a restore.

From a release that also carries the one `roles` container (daemon API contract 39, [Moving from one container per role to one `roles` container](../../kubernetes.md#pinning-a-release-that-drops-what-a-running-pod-still-uses)), run that rollback's steps 1, 2, 3 and 5 first
— push, stop the daemon, the locators and their `schema_version` row, and `legion.yaml`'s `resources` block
— since the release before this one refuses a `roles` locator and an `issue` resources entry as this one does;
its step 4 is not needed, since every issue Sandbox is deleted here.
