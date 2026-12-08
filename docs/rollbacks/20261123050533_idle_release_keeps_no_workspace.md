20261123050533_idle_release_keeps_no_workspace drops `workspace_bundles` and adds the table `idle_release_declines` and the column `issue_releases.turn_start`, and touches none of the six, so the block holds over it; a rollback to a release before it runs the way back of its own section first, [Rolling back the release that keeps no saved workspace](#rolling-back-the-release-that-keeps-no-saved-workspace), which makes `workspace_bundles` again, empty, drops `idle_release_declines` and `issue_releases.turn_start` and deletes its version row.

# Rolling back the release that keeps no saved workspace

Migration `20261123050533_idle_release_keeps_no_workspace.up.sql` drops `workspace_bundles`, where the release before saved a released pod's unpushed work, adds `idle_release_declines` and adds `issue_releases.turn_start`.
Before the upgrade, drain the releases in flight, and copy out every saved bundle worth keeping:
a release that the earlier daemon marked and whose save ran, but whose teardown had not run, would take its pod after the upgrade with its bundle dropped.
With the earlier daemon still running, wait until `select issue from issue_releases` prints no row, then stop it.
For each row of `select issue, release_id, size_bytes from workspace_bundles`, write the bundle out with `PGPASSFILE=<pgpass file> psql '<postgres_url>' -XAt -c "select encode(bundle, 'base64') from workspace_bundles where issue = '<KEY>'" | base64 -d > <dir>/<KEY>.bundle` ([Reaching the daemon's database by hand](../kubernetes.md#reaching-the-daemons-database-by-hand)), with `<dir>` the directory that command writes it to, check it with `git bundle list-heads <dir>/<KEY>.bundle`, and fetch it with git's object check into a clone of the repository fetched from GitHub first, as step 3 of [Carrying unpushed work out of an issue's pod](../kubernetes.md#carrying-unpushed-work-out-of-an-issues-pod) fetches its bundle, with git 2.46 or later: `git -c fetch.fsckObjects=true fetch <dir>/<KEY>.bundle 'refs/legion-bundle/*:refs/remotes/bundle-<KEY>/*'`; the row's `head` is the working copy's commit and `bookmarks` maps each bookmark to its commit.
Then tell the roles of each such issue, through Dispatch, where their copied work is: a role the earlier daemon released wakes on this release with no bundle restored, and its wake task and its plugin's notice say only that an idle release made by a release before this one lost the work it had not pushed.

The release before reads and writes `workspace_bundles` at every idle pass and every role start, so a rollback to it runs this block first, with every daemon of the database stopped, before the earlier image is pinned.
A workspace check that a left pod's close queued (an `issue_bundle` row whose payload names `closeRoles`), and one that a launcher reads (whose payload names `launcher` or `close`), is no row the release before can read, and nor is that close's `suspend` or `issue_suspend`, whose payload names `turnStart`, or the teardown (`issue_release`) or the suspension (`issue_suspend`) that a launcher's clean read lets through, whose payload names `podUid`, the pod that read found clean, so let the outbox run dry of them first: `select count(*) from outbox where kind = 'issue_bundle' or payload ? 'turnStart' or payload ? 'podUid'` prints 0.
Nor does the release before decode the notice kinds `workspace-kept` and `workspace-taken`, which a later release added with no migration of their own, so delete the unsent ones before the block, the copies queued for the controller among them: `delete from outbox where kind in ('notice', 'controller_notice') and payload->>'kind' in ('workspace-kept', 'workspace-taken')`.
An update round of that later release can also have kept a pod for its disk (R7 of #5285): it records the keep as an idle release's decline (`idle_release_declines`), which the block below drops, so the release before holds no pod for it, and its next update round over the pod replaces the pod whatever its disk holds; first list the kept pods with `select issue, pod_uid, reason, commits, changed from idle_release_declines`, and have a role of each such issue push its work, or tell the issue's architect through Dispatch that the rollback will take it.
A later migration, `20261125023041_idle_release_declines_told_pod.up.sql`, adds `idle_release_declines.told_pod`, the pod the issue's architect was told of by its `workspace-kept` notice; the release before it reads no such column and writes its rows without it, so a rollback to the release that keeps no saved workspace but whose launcher makes no read (contract 217) takes those two steps for the launcher's check rows, the rows that name `podUid` and the `workspace-kept` notices, and neither block.
A later one again, `20261125023100_pod_replacements.up.sql`, adds `pod_replacements`, where the daemon records each replacement of an issue pod that may take a disk, from before the act until the architect's `workspace-taken` notice of it is queued; no earlier release reads it, and a row it still holds at the rollback is a notice the architect is not sent, so read them first with `select issue, pod_uid, record from pod_replacements` and tell each issue's architect, through Dispatch, what the row's read found.
A later one again, `20261129151407_pod_replacement_pause_hold.up.sql`, adds `pod_replacements.pause_hold_id`, the pause hold that stood on the issue's pod when the daemon wrote the row; no earlier release reads it.
A rollback past all four runs the four migrations' way backs in one transaction, the newest first.
The block below is the last paragraph of each migration's header, newest first, and they say the same statements:

```sh
PGPASSFILE=<pgpass file> psql '<postgres_url>' -X -v ON_ERROR_STOP=1 <<'SQL'
begin;
alter table public.pod_replacements drop column if exists pause_hold_id;
delete from public.schema_version where version = 20261129151407;
drop table if exists public.pod_replacements;
delete from public.schema_version where version = 20261125023100;
alter table public.idle_release_declines drop column if exists told_pod;
delete from public.schema_version where version = 20261125023041;
create table public.workspace_bundles (issue text primary key, bundle bytea not null, size_bytes bigint not null, at timestamptz not null, head text not null, tips jsonb not null default '[]'::jsonb, bookmarks jsonb not null default '{}'::jsonb, release_id bigint not null check (release_id > 0), attempt_pod_uid text, attempt_at timestamptz, source_pod_uid text not null check (source_pod_uid <> ''), attempt_outcome text, constraint workspace_bundles_attempt_whole check ((attempt_pod_uid is null) = (attempt_at is null)), constraint workspace_bundles_attempt_outcome check (case when attempt_pod_uid is null then attempt_outcome is null else attempt_outcome in ('sent', 'refused_older') end));
drop table public.idle_release_declines;
alter table public.issue_releases drop column if exists turn_start;
delete from public.schema_version where version = 20261123050533;
commit;
SQL
```

It drops `pod_replacements.pause_hold_id`, `pod_replacements` and `idle_release_declines.told_pod` and deletes those three migrations' version rows, makes `workspace_bundles` again, empty and in the shape the release before reads, drops `idle_release_declines` and `issue_releases.turn_start`, which the release before never reads, and deletes the version row of `20261123050533`, so the next start of this release runs all four migrations again.
A rollback to a release that has `20261125023100` and not `20261129151407` needs none of the block, since that release names each column of `pod_replacements` it writes and reads no `pause_hold_id`; one to a release that has `20261125023041` and not `20261125023100` runs the first four statements alone.
Every daemon that shares the database moves together, on the way up and on the way back, since these tables hold every project's rows.
A bundle the earlier daemon saves after the rollback is dropped by that roll forward, so copy it out first as above.
A pod this release started still runs a launcher with no restore: the earlier daemon's `launcher_bundle` slices close that launcher's connection, its start fails once, and the retry starts the role with the workspace the pod has, since the earlier daemon spent the bundle's one attempt on the first send.
An earlier daemon's `bundle-workspace` frame reaches this release's shim as an unknown command and is refused, so that daemon cancels the release and keeps the pod.
