# Rollback files

The way back of store migration `20261111225552_phase_entry` remains in [`docs/kubernetes.md`](../kubernetes.md).
Each migration recorded above it has an entry in its own file in this directory.
A migration page may link to a procedure here, in another rollback file, or in the Kubernetes guide.
It may also carry supplemental rollback instructions outside a `Rolling back …` section.
A moved `Rolling back …` or `Rolling out and rolling back …` section that is not part of a migration page belongs under [`sections/`](sections/).
Sorted by name, the migration files are in version order.

A migration name is `<14 digits>_<words>`, such as `20261202010000_example`, and a file is named for it as the guide writes the name, the migration's file name without `.up.sql`: `docs/rollbacks/<migration>.md`.

A migration entry opens with its full migration name.
Its first line says what the migration adds or changes.
The entry may run on for more lines, up to the first blank line, including what the phase entry's block does to it.

A `Rolling back …` or `Rolling out and rolling back …` section may follow an entry in any migration page or stand on a page under `sections/`.
Distinct sections can share one page when their headings have different anchors.
Different migration pages may link to one shared procedure.
Migrations from one commit do not require a shared procedure, heading, or migration page: controller publication and controller-publication recovery are distinct procedures.
An anchor is the heading in lower case, each space a hyphen, and every character but a letter, a digit, a hyphen and an underscore dropped.

Every full migration name the entry carries is that of a migration recorded above the phase entry.
A rollback section or supplemental rollback instruction may name any migration, the phase entry and the migrations below it among them.
A name inside an HTML comment counts for nothing.

Historical guide headings link to moved procedures; other inline rollback prose and general guide references remain in the guide.

A migration that adds an outbox kind inserts one row into `outbox_kinds`, `insert into outbox_kinds (kind) values ('<kind>') on conflict do nothing`, and rewrites no list of kinds.

The tests in `packages/daemon/internal/textcheck` read the guide's phase entry and these files together.
