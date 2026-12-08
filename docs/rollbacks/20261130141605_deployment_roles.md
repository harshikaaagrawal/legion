20261130141605_deployment_roles writes the role checks of `claims`, `phases` and `issue_releases` and the checks `issues_phase_check` and `issues_held_from_check` again, and touches none of the six, so the block holds over it; a rollback past it runs that migration's own way back first ([Rolling back the release whose deployment defines roles](#rolling-back-the-release-whose-deployment-defines-roles)), so that the roll-forward writes the checks again.

# Rolling back the release whose deployment defines roles

This release's migration `20261130141605_deployment_roles.up.sql` writes five checks again.
The role checks of `claims`, `phases` and `issue_releases` take a name of the role grammar `^[a-z][a-z0-9-]{0,31}$` but `controller` and `sub-owner` (`claim.IsRole`), the names a deployment gives the roles it defines, and the `claims` check also takes the controller's own claim; `issues_phase_check` and `issues_held_from_check` take the phase `step`, where a step of such a role runs.
`issues_phase_check` keeps `awaiting_children`, which `20261114232555_awaiting_children` wrote before it, and so does the check the way back writes.
An earlier release has no role of the deployment and no phase `step`, and the checks it wrote refuse a row of either; written again over such a row, a check refuses the whole statement, naming the check and no row, since `alter table … add constraint … check` reads every row the table holds.
Before a rollback past this release, and with each project's daemon still running, finish each issue whose plan names a role of the deployment, or take it out of the workflow with a person's Dispatch status such as `backlog`, which that project's daemon writes done; wait until its record reads `done`, then stop the daemons.
A status an agent session writes is not always taken: on any issue of a tree whose claim the session holds, and on the root of a running tree, the daemon sets it back, except the owning architect's move of a child out of the workflow (workflow's `sessionStatusWrite`).
The way back in the migration's header refuses while such an issue stands at step, is held from it, waits on its open children to start it (`children_wait_start` is `step`) or one claim of such a role remains, and names it.
A `stop_task` is no way out: it holds the issue from `step` (`held_from` is `step`), which the way back refuses.
It also refuses, naming the row, while a phases row or an idle release of such a role remains.
A role's claim and its phases rows, one for each step it ran and the implementer's retro row, stay after its issue is done, so once the issue is done, delete each row the way back names (`delete from claims where token = '<token>';`, `delete from phases where issue = '<issue>' and role = '<role>';`, `delete from issue_releases where issue = '<issue>';`) and run it again.
With no such row left, it writes the five checks again as the earlier release wrote them and deletes the migration's version row, so the roll-forward's `Migrate` runs the migration again (`versionRecorded` in `internal/store/store.go` decides each migration on its own row).
Run it with every project's daemon on that database stopped, before the earlier image is pinned: the checks are the database's, and so are the rows they read.
The controller's claim and the release of an unowned pod, which names no role, pass the way back and stay.
