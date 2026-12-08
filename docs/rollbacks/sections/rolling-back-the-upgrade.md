# Rolling back the upgrade

Roll back by restoring the dump from step 5 and re-pinning the earlier release; work done under this release since the upgrade is not in the dump.
Re-pinning without the restore does not work.
Once this release has booted it has applied migrations 0033 to 0054 (`internal/store/migrations`), and the earlier release cannot read what they and this release write:

- it refuses an `issue_suspend` outbox row as an unknown kind (`decodeOutboxJSON` in `internal/record/outbox.go` at `legion-v10.0.0`);

- it refuses an issue pod's locator, whose Sandbox name carries no role (`checkLocator` in `internal/runtime/sandbox/sandbox.go` at `legion-v10.0.0`);

- nothing stops it booting on the newer schema:
  `Migrate` applies the migrations it has not recorded and compares nothing against the version the database is at (`internal/store/store.go`, the same at `legion-v10.0.0`), so it would boot and then fail row by row.

**Nothing of an issue's disk survives the rollback; push first.**
An issue's disk is its pod's own and goes when the pod ends ([The disk dies with its pod](../../kubernetes.md#the-disk-dies-with-its-pod)), a kept volume goes with its Sandbox ([A kept volume on a microVM pod](../../kubernetes.md#a-kept-volume-on-a-microvm-pod)), and the earlier release ends every one of them:
the dump was taken after the drain, so every claim in it is retired, and at boot the earlier release sweeps orphans with a grace of 0 (`reconcileBootOrphans` in `internal/daemon/daemon.go` at `legion-v10.0.0`), deleting every Sandbox labelled `legion.dev/project=<project>`, but the image probe's, whose name is not that of a claim it has not retired (`ReconcileOrphans` in `internal/runtime/sandbox/sandbox.go` at `legion-v10.0.0`).
That is every Sandbox this release made:
each issue's `legion-<project>-<issue key lowercased>`, the controller's and each repository cache's, each pod with it, each issue pod's disk with that pod and each kept volume with its Sandbox.
No step keeps a disk the earlier release can use: deleting a Sandbox with `--cascade=orphan`, which kept a Sandbox-owned volume before the pod-owned disk, keeps no ephemeral disk, since that disk belongs to the pod and not to the Sandbox;
and the earlier release could not use one anyway, since it never mounts a claim of this release's (below).
This release does the same if it boots once on the restored database, which holds no issue record and only retired claims:
its boot sweep deletes every issue Sandbox with a grace of 0 too.
Do these steps in this order:

1. **Have every running issue's work pushed, and confirm it, while this release still runs.**
   List the issue pods (`kubectl -n <namespace> get pods -l 'legion.dev/project=<project>,legion.dev/issue'
   -L legion.dev/issue`), ask the role with work in hand on each, through Dispatch, to push it to `legion/<KEY>`, and confirm each push as the cutover does ([Cutting over to the pod-owned disk](../../kubernetes.md#cutting-over-to-the-pod-owned-disk), step 1).
   The pushed branch is the only copy of an issue's work the rollback keeps.

2. **Stop this release's daemon and keep it stopped:**

   ```sh
   kubectl -n <daemon namespace> scale deployment <daemon Deployment> --replicas=0
   kubectl -n <daemon namespace> wait --for=delete pod -l <daemon pod labels> --timeout=5m
   ```

   (`legion stop` for a daemon outside a Deployment).
   It stays at zero replicas until step 5 re-pins it:
   a crash restart, or a replica left running, after the restore boots this release on the restored database, and that one boot sweeps every issue Sandbox with a grace of 0.
   Stopping the daemon ends no pod: an issue pod keeps running, unsupervised, until the earlier release's boot deletes its Sandbox in step 5.
   That window is the last in which anything on an issue's disk can be read.
   For an issue whose push step 1 could not confirm, copy what the workspace at `/legion/workspaces/<owner>/<repo>/<issue key lowercased>` holds that its branch on GitHub does not out of its still-running pod with `tar`, rebuild it in a throwaway container, and push the bundle from a clone of your own ([Carrying unpushed work out of an issue's pod](../../kubernetes.md#carrying-unpushed-work-out-of-an-issues-pod)).
   Run no git, jj or omp in the pod and bring no credential into it:
   a `kubectl exec -c roles` shell runs as user 1000, the launcher's own user, so it can read every role's credentials, and git, jj and omp there obey the configuration any role can write in the clone and workspace.

3. **Restore the dump into a new database the daemon's login owns**, and point the earlier release's `postgres_dsn` at it.
   Create the database as a login that may create one (an admin), owned by the daemon's login, then restore as the daemon's login:

   ```sh
   createdb <admin connection options> -O <daemon login> <new database>
   pg_restore <daemon login's connection options> --exit-on-error --no-owner -d <new database> <dump file>
   ```

   Both halves matter where the daemon's login is not a superuser.
   A database an admin owns refuses the daemon's login a restore (`pg_restore` exits 1, `permission denied for schema
   public`), and a restore an admin runs leaves every table the admin's, so the earlier release's `Migrate` fails on its first read (`permission denied for table schema_version`) before it writes anything.
   The admin must be a superuser or a member of the daemon's login:
   PostgreSQL 16 refuses `createdb -O` otherwise (`must be able to SET ROLE "<daemon login>"`), which is the case for a managed instance's admin login (Cloud SQL's `postgres`, RDS's master user).
   There, run `GRANT <daemon login> TO <admin login>;` first, as a role that holds ADMIN OPTION on the daemon's login: the role that created it, or a superuser.
   Any other role is refused (`permission
   denied to grant role "<daemon login>"`, with the detail `Only roles with the ADMIN option on
   role "<daemon login>" may grant this role.`), even an admin with `CREATEROLE`, where the daemon's login was created by another role.
   Every one of these refusals comes before any write.

   The database this release ran on is left untouched, and with it the shared session tables under a login of their own.
   Restoring into that database does not work:
   `pg_restore --clean --if-exists` exits 1 there, since this release's foreign keys onto `claims` and `issues` keep it from dropping either table (`cannot drop table public.claims because other
   objects depend on it`) and the restore then meets the tables still there (`relation "claims"
   already exists`), leaving `schema_version` at 32 with this release's tables and claims in place.
   Run 2026-10-26 07:31Z on postgres:16.15 (Docker), at head `5511b8ad7`:
   a database at `legion-v10.0.0`'s migrations 0001 to 0032 with claims, dumped as step 5 says, then taken through every migration of that head, the one-container migration then numbered 0051;
   `pg_restore --clean --if-exists` into it exited 1 as quoted, and a restore into a new database exited 0 with `schema_version` at 32, both claims, and no session table, while the old database's session row stayed.
   Run again 2026-10-26 08:18Z on postgres:16.15 (Docker) with a daemon login that is not a superuser, which ran the migrations, the dump and the restore:
   `createdb -O` and `pg_restore` as above exited 0, and the daemon's login read `schema_version` 32 and its claim from the new database;
   the admin-owned database and the admin's restore failed as quoted.
   The `GRANT` was run on postgres:16.15 the same day:
   by an admin with `CREATEROLE` that is not a superuser, on a daemon login a superuser created, it failed as quoted;
   by an admin that created the daemon login itself, it and the `createdb -O` both exited 0.

4. **Put `legion.yaml` back**, the copy of the whole file step 6 said to keep, and run the earlier release's `legion start --check-config` on it.
   The earlier release reads the file before it opens the database or the cluster, and refuses this release's shape key by key, so a daemon re-pinned on the file as this release left it never starts:

   - the top-level keys this release added, each `unknown key <key>` (`classify` in `internal/config/config.go` at `legion-v10.0.0`):
     `capabilities`, `production_check_hours`, `pod_update_max_open_rounds`, `pod_update_rounds_per_minute`, `worker_backends` and `role_config_files`;

   - under `projects.<KEY>`, the `repo` the earlier release requires (`projects.<KEY>.repo must
     be "owner/name" (got "undefined")`, `readProject` in `internal/config/stage3.go` at that tag) and every key this release added there, `commit_issue_trailer_repos`, `deploys`, `memory`, `merge`, `production_check` and `slack_channels`, each `Unknown key "projects.<KEY>.<key>"`;

   - `tree_volume` where this release's file sets `issue_volume` (`unknown key
     runtime.kubernetes.issue_volume`, `members` in `internal/config/config.go` at that tag), one `resources.<role>` entry per workflow role where it sets `resources.issue` (`runtime.kubernetes.resources key "issue" must be a role (architect, planner, implementer,
     tester, reviewer, merger, controller)`, `readResources` in `internal/config/kubernetes.go` at that tag), and `resources.controller` as that entry's `requests` and `limits` where it sets `cpu`, `memory`, `cpu_request` and `memory_request` (`unknown key
     runtime.kubernetes.resources.controller.cpu`, the same `members`);

   - every other key of the `runtime.kubernetes` block this release added, each refused by name the same way:
     `session_database`, `plugins`, `repository_cache`, `setup`, `agent_secrets.token_file`, a pod volume of kind `persistent_volume_claim` or `nfs`, and a `secret` or `config_map` volume's `default_mode`;

   - a database session store: the file puts `session_store` back to `pvc`, or leaves it unset, and removes `session_dsn_secret` with it.
     The earlier release refuses `postgres` (`runtime.kubernetes.session_store postgres is not supported until Stage 6: a pod's session
     lives on the tree volume (pvc)`), refuses `cloudsql-iam` as `runtime.kubernetes.session_store
     must be 'pvc' or 'postgres'`, and refuses the secret beside `pvc` (`runtime.kubernetes.session_dsn_secret is not used when runtime.kubernetes.session_store is
     pvc; remove it`), all three in `checkSessionStore` of `internal/config/kubernetes.go`;
     it reads no session of that table in any case, since the claims the dump restores are the drained ones (below).

   No data is lost to any of these refusals — each comes before the daemon's first write and names its key — but the daemon stays down until the file is back.

5. **Re-pin the earlier release** and scale its Deployment back to one replica.

What the rollback loses, then: every issue's disk, with whatever of its workspace was not pushed (step 1 and step 2's window are the only ways to keep it);
the record of every tree this release ran (the restored claims are the drained ones, so the earlier release resumes no role and knows no issue of those trees);
every session this release's agents had, which stay as rows in the session tables of the database this release ran on, untouched, where the earlier release, which reads sessions only as files on its tree volumes, never looks; and the controller's session.
Dispatch keeps the statuses this release wrote, and each issue's branch on GitHub keeps what was pushed.
Hand each tree back to the earlier release as new work, its root `todo` with the `legion` label, once its branch holds what you kept.

The earlier release never mounts a claim of this release's in any case:
it names its claims `tree-legion-<project>-<root issue>-architect` (`TreeClaimName` in `names.go` at `legion-v10.0.0`), where this release gives an issue pod a disk of its own named `<pod>-issue`, and the controller's Sandbox and the repository caches' are left to the earlier release's sweep, which deletes them with their volumes:
the controller's working root and the caches' clones, which hold no issue's work.
