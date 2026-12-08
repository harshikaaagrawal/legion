20261201022639_project_controller_publish adds the controller publication outbox kind and allows one pending publication per project.

## Roll back controller publication

20261201022639_project_controller_publish extends `outbox_kind_check` to accept `project_controller_publish` and adds a partial unique index that allows one pending publication per project.
It touches none of the phase-entry block's six columns.
Keep the additive schema on rollback.
Before starting a daemon that predates publication or switching to `dispatch_token_file`, stop all publishers for the affected project.
Before clearing the binding, confirm that Dispatch finished processing every publication already sent by those publishers.
A publication still in flight can restore a binding after a clear.
Do not proceed if you cannot confirm the requests have finished.
While Dispatch still serves the route, clear the binding with `PUT /api/v1/projects/<KEY>/controller` and `{"session":null}` on a credential that can write the project's issues.
A bearer that does not prove a session must also send its session actor in the body: `"actor":{"kind":"session","id":"<session-id>"}`.
Confirm that `GET` on the same route returns `session: null` before starting the earlier daemon.
That daemon cannot maintain the binding and ignores the new outbox kind.
To discard a pending publication for one project, delete only its `project_controller_publish` row, whose `outbox.issue` is the bare project key.
Before restoring an older `outbox_kind_check` that excludes this kind, delete all pending rows of this kind with publishers stopped.
A broker-enabled daemon that supports publication queues the current controller at boot, even if no row was pending.
