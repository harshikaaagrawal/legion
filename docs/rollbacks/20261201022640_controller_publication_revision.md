20261201022640_controller_publication_revision adds the revision of a controller publication.
The phase-entry rollback leaves both migrations in place.
For their own steps, see [**Rolling back**](20261201022639_project_controller_publish.md#roll-back-controller-publication) or [**recovering controller publication**](#recover-a-controller-publication-revision).

## Recover a controller publication revision

20261201022640_controller_publication_revision adds `controllers.publication_revision`, a non-null `bigint` that starts at 1 on existing rows.
Capability mints, registrations, and broker-enabled boots advance the revision on the daemon's controller row.
It touches none of the phase-entry block's six columns.
Leave the revision column in place on rollback.
An earlier daemon can change the registered session without advancing the revision.
When the publisher returns on the same database, its boot advances the revision before it sends the new session.

A reset or an older backup can leave the daemon's revision behind Dispatch's.
Dispatch ignores a lower revision and returns its current record.
The daemon logs a warning with both revisions when they differ.

Stop all publishers and clear the Dispatch binding before you start a broker-enabled daemon on a reset or restored database.
Boot can advance a restored revision even if the stored session belongs to a retired controller.

1. Stop all publishers for the project.
   Confirm that Dispatch processed their requests.
   Clear the project's binding as described in [Roll back controller publication](20261201022639_project_controller_publish.md#roll-back-controller-publication).

2. Read `GET /api/v1/projects/<KEY>/controller`.
   Confirm that `session` is `null`.
   Record the returned `revision`, which the clear does not reset.
   Skip step 4 if `revision` is `null`, which means Dispatch has not accepted a publication.

3. Check the `controllers` row for the lower-case project key in the daemon database before boot.
   Proceed only if the row is absent, the session is empty, or the session belongs to the intended controller.
   If the session is retired or unverified, keep publication stopped.
   Replace the registration through the normal startup procedure on a daemon that does not publish.
   Use this release without `dispatch_token_broker`, or use a release from before controller publication.
   Stop that daemon and check the row again.

4. If the existing row's revision is lower than the value from `GET`, an authorized database operator can raise it.
   Keep all publishers stopped.
   Connect to the [daemon's database](../kubernetes.md#reaching-the-daemons-database-by-hand) with `psql`.
   Set `dispatch_revision` with `\set dispatch_revision <revision-from-GET>`.
   Set `daemon_project` with `\set daemon_project <lower-case-project-key>`.
   Run this statement:

   ```sql
   update controllers
   set publication_revision = greatest(publication_revision, :'dispatch_revision'::bigint)
   where project = :'daemon_project';
   ```

   This statement does not lower a revision or create a row.
   It does not change the session or credential fields.

5. Start the broker-enabled daemon.
   If there is no registration, let `controller: daemon` register a new controller or run `legion controller start` under `controller: operator`.
   If the daemon's revision is still behind, the binding stays clear while its revision advances.
   To recover sooner once a row exists, stop the publishers again and repeat steps 1 through 5.

6. Read `GET` again.
   The controller can use the P0 exception only when Dispatch reports its current registered session.
