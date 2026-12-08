# Rolling back the release that gives each owner the deployment's plan guidance

This release adds one top-level key to `legion.yaml`, `plan_guidance`: the path of a Markdown file that the daemon reads at boot and appends to the system prompt of each owner alone ([Running Legion, `legion.yaml`](../../site/src/content/docs/legion/running-legion.md#legionyaml), the `plan_guidance` item).
It adds no store migration, no column and no outbox kind, so there is no SQL to run and nothing to undo in the database.

**`plan_guidance` must come out of `legion.yaml` before the earlier image is pinned.**
An earlier loader knows no such key and refuses the file by name (`unknown key plan_guidance`), so its daemon does not start while the key stands.
The copy the daemon wrote under its state directory, `plan-guidance.md`, is read by no earlier release and costs it nothing where it stays.

What the rollback costs is the guidance: an owner of the earlier release composes its prompt without it, and writes its plans from Legion's own text alone.
Legion requires none of the guidance and refuses no plan for a step it lacks, so no plan given under this release is refused after the rollback.
