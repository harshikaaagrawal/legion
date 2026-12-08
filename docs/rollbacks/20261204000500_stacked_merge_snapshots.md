20261204000500_stacked_merge_snapshots, of dispatch://INFRA-5580, clears the merge snapshot (`issues.merge_*`) of each issue whose snapshot's `merge_base` is the branch of another issue's pull request in the same project and repository; it touches none of the six, so the block holds over it, and it writes no outbox kind check and inserts no row into `outbox_kinds`; a rollback past it first runs the ways back the store recorded of the releases that reached main after it, newest release first, 20261206053940_sign_off_wake, then 20261203182606_release_suspends_claims, then 20261203182604_pod_resume_claim, then 20261203131223_step_suspension_and_delivery_agent, then those of the migrations above it, and then the block of [Rolling back the release that clears stacked merge snapshots](#rolling-back-the-release-that-clears-stacked-merge-snapshots), its own section.

## Rolling back the release that clears stacked merge snapshots

This release's migration `20261204000500_stacked_merge_snapshots.up.sql` clears the six merge snapshot columns (`merge_number`, `merge_head`, `merge_sha`, `merge_base`, `merge_repo` and `merged_at`) on each issue whose snapshot came from a merge into another issue's pull request branch in the same project and repository.
Releases before this one saved a merged pull request row as the issue's snapshot whether or not its base was another issue's branch.
Keeping such a snapshot after this release makes merge history read it as the issue's merge and makes a next change start its branch from the other issue's branch.
A snapshot whose base is the default branch, a base of the project's own (no pull request of another issue has it as its branch), the issue's own branch, a branch of another repository or a branch of another project stays.
Where a clear already deleted the base issue's `pull_requests` row, the store no longer holds that branch, so the snapshot stays.

Run the way back below in a rollback to a release that does not hold this migration, with every project's daemon on that database stopped.
Which ways back a rollback runs depends on the release it goes to: `git ls-tree -r --name-only <tag> packages/daemon/internal/store/migrations`, with `<tag>` that release's tag, lists the migrations that release holds, and `select version from schema_version order by version desc` lists the versions the store recorded.
A rollback runs the way back of each migration that the store recorded and that release does not hold, newest first, whatever its version (a version number does not say which release added a migration, so one below `20261201223437_done_by_checks`, such as `20261201090000_run_retro_beside_merge`, can be one of them), each as that migration's own rollback section gives it, and at the place of `20261201223437` in that order block A of [the release that closes an issue when its checks pass](20261201223437_done_by_checks.md#rolling-back-the-release-that-closes-an-issue-when-its-checks-pass) for each project, and block B only where that release does not hold `20261201223437` either, as that section says.
Run this one after the ways back the rollback runs of the releases that reached main later, those of `20261206053940_sign_off_wake`, `20261203182606_release_suspends_claims`, `20261203182604_pod_resume_claim` and `20261203131223_step_suspension_and_delivery_agent`, in that order, and of the newer releases above it, and before the way back of [the release that reads the tree's run](20261204000400_tree_run.md#rolling-back-the-release-that-reads-the-trees-run) and of the older ones below it, since a rollback runs the ways back newest release first, whatever their stamps.
Run it with `psql '<postgres_dsn>' -X -v ON_ERROR_STOP=1`.
It is one transaction, and each of its statements runs again with no error.

```sql
begin;
delete from schema_version where version = 20261204000500;
commit;
```

The header of `20261204000500_stacked_merge_snapshots.up.sql` carries this same block.

The way back deletes only this migration's version row, so the roll forward applies the migration again.
A cleared snapshot is not restored, and that loses nothing, because the release before reads a stacked merge as the issue's merge, and that read is the fault this change removes.
