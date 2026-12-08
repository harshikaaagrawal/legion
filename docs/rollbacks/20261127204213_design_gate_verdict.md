20261127204213_design_gate_verdict, of dispatch://INFRA-6065, adds ten columns of `design_gates`, each null on every row it finds but `carried`, which it sets true on each copy of a gate a hand-over carried at its root's current generation and false on every other row, the check `design_gates_verdict_check` and the table `design_gate_verdict_boots`, empty, and touches none of the six, so the block holds over it and leaves the columns and the table standing, which the earlier release names in no statement; its way back, which runs for the project that rolls back, with that project's daemon stopped, before the earlier image starts, first ends each basis below the latest version on a row of that project that owes its digest, then puts that project's rows in version mode with the columns cleared, and drops nothing and deletes no version row, so the daemons of this release that serve other projects from the same database go on ([Rolling back the release whose design gate follows Dispatch's approval verdict](#rolling-back-the-release-whose-design-gate-follows-dispatchs-approval-verdict)).

# Rolling back the release whose design gate follows Dispatch's approval verdict

This release records on each `design_gates` row Dispatch's verdict on whether the approval of the row's document stands (dispatch://INFRA-6065).
Its migration `20261127204213_design_gate_verdict` adds ten columns to `design_gates` and the check `design_gates_verdict_check`: the verdict (`latest_digest_version`, `approval_current`, `latest_digest`, `latest_digest_seq` and `latest_digest_at`), `approved_digest`, the generated column `digest_owed`, `told_open`, `basis_root_version` and `carried`.
It also adds the table `design_gate_verdict_boots`, which holds one row for each boot of this release with the workflow, keyed by the boot's `daemon_boot` id and written in the same transaction as that boot's `daemon_boot` row and its reset below.
A boot of this release without the workflow (no `dispatch_url`) runs no reset and writes no row of it, and no earlier release writes it.
A row is in hash mode while `latest_digest_version` is set, and its gate opens while Dispatch reports the approval current for the latest version, whatever version the person approved.
A row is in version mode while `latest_digest_version` is null, and its gate opens on an approval of its latest version, as before.
The migration leaves every row it finds in version mode, and sets `carried` on each copy of a gate that a hand-over carried at its root's current generation.
The release adds no outbox kind and no field of an outbox payload.
It marks `processed_events` rows of one new source, `kept-approval-withheld`: before it publishes a catch-up whose text withholds the kept approval that its row claims, it marks the catch-up's dedupe key, and the settle after the publish keeps that approval's row because of the mark.
An earlier release reads no such mark, so each catch-up that it publishes or settles forgets every kept decision and the kept approval that its row claimed, as that release does today.
So a rollback can lose a kept approval: a catch-up row that this release marked withheld, and whose settle has not run when an earlier release takes over, is settled by that release, which forgets that approval with the rest.
The architect may have read only the text that withheld it, and then no later start or ready asks for that approval.

**Run the way back for the project before you pin an earlier release.**
It is the required step of this rollback, as each rollback of this repository runs the steps of its release.
The earlier release names none of the new columns, so it reads every gate by the version rule.
It does not know that a row owes Dispatch's digest, so it never settles what a version that owes its digest held back: the end of a basis, open or pending, that the version rule ends at once.
What it decides on such a row is its own: for example, a person's approval of an ancestor's request opens a step that still waits on that request, at a version of the root's own document that nobody approved for the wait.

The way back is the last paragraph of the header of `20261127204213_design_gate_verdict.up.sql` (`migrations.WayBack`).
It acts on the rows of one project's issues alone, so replace `<PROJECT>` in it with the key of the project whose daemon rolls back: `project` in its `legion.yaml`, the part of each of its issue keys before the hyphen, such as `LEGION`.
Run it with that project's daemon stopped, before its earlier image is pinned, in one `psql '<postgres_dsn>' -X -v ON_ERROR_STOP=1` session.
It is one transaction, and a second run changes nothing.
The way back does these steps in this order:

1. On each row that owes its digest, it ends each basis, open or pending, whose root version is below `latest_version`, as version mode would have ended it at once, so the step is closed.
   An open step's root version is its `approved_version`, and the step falls back to the person's approval that it kept.
   A pending step's root version is `basis_root_version`, or `latest_digest_version` where the row has none, and its wait ends.
   A row that owes no digest keeps its basis, because this release ended each basis below the latest version when that version settled.

2. It clears `carried` and marks the carried copies again as the migration does, and it puts each of the project's rows in version mode, with every other column that the migration adds cleared.

It drops nothing and deletes no version row, so the daemons of this release that serve other projects from the same database go on.
The earlier release names none of the columns or the table, and its `Migrate` applies only the migrations that it embeds, so it passes over this migration's version row.

The way back tells nobody, because it runs in SQL with the daemon stopped.
So after it, read each gated tree's steps (`legion state`), and tell the merger of a tree whose step the way back closed that its merge waits until that step stands open again.

**A boot of this release after an earlier release's boot returns the project's rows to version mode.**
Before it applies any fact, the reconcile and the catch-up of the events since the last boot included, each boot of this release with the workflow writes its `daemon_boot` row and its row in `design_gate_verdict_boots` in one transaction.
Where the project's newest earlier `daemon_boot` row has no row in `design_gate_verdict_boots`, an earlier release, or this release without the workflow, booted since.
That same transaction then puts each of the project's rows in version mode, clears every column that the migration adds, and marks the carried copies again as the migration does.
It ends no basis and tells nothing, because the columns cannot show what the earlier release did, and the standing that version mode reads is the one that the earlier release left.
A basis end that a skipped way back left unsettled stays as the earlier release left it: in version mode, a step open on such a basis reads closed, because its root version is below the latest version, and a pending step waits as the earlier release made it wait.
Then the boot queues the gate seed of each registered step of each tree in the workflow, so each row reads its verdict from Dispatch again, and each verdict tells each change from the standing that version mode reads, as the verdict of any gate seed tells it.
It logs the earlier boot's id, how many rows it put in version mode and how many seeds it queued.
The boot's rows and the reset commit together, so a boot that fails after them leaves its marked row, and the next boot does not reset again over the rows that this release wrote since.
The first boot after the migration finds the boot of the release before it and does the same: every row is in version mode already, so it changes no row, and it queues the seeds.
A boot with the workflow after a boot of this release without it resets as above too, since that boot ran no reset, and the seeds it queues read each row's verdict again.

The roll forward applies nothing, because the migration's version row stands, and its first boot finds the earlier release's boot and resets as above.
`TestHashGateMigrationAndWayBack` in `internal/store` runs the way back for one project on a migrated database, writes gates with the earlier release's `PutGate` statement before and after it, runs the boot after an earlier release's boot and after a boot of this release without the workflow, and rolls forward.
