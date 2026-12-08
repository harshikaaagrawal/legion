-- 20261204000500_stacked_merge_snapshots.up.sql — clear each merge snapshot a release before this
-- one wrote from a merge into another issue's branch.
--
-- Releases before this one saved a merged pull request row as the issue's merge snapshot
-- (issues.merge_number, merge_head, merge_sha, merge_base, merge_repo, merged_at) whether or not
-- that merge went into another issue's branch. A merge into another issue's branch is not the
-- issue's merge, and keeping such a snapshot makes merge history take it as the known merge and
-- makes a next change start its branch from the other issue's branch. This migration sets all six
-- snapshot columns to null (issues_merge_snapshot_check requires all or none) on each issue whose
-- snapshot's merge_base is the branch of another issue's pull request in the same project and
-- repository (compared without case on repo), where default_branch and merge_base are non-empty
-- and merge_base differs from default_branch — the same test 20261203030000_merged_into_issue_base
-- uses. A snapshot whose base is the default branch, a base of the project's own (no pull request
-- of another issue has it as its branch), the issue's own branch, a branch of another repository,
-- or a branch of another project stays.
--
-- Limit: where a clear already deleted the base issue's pull_requests row, the store no longer
-- holds that branch, so the snapshot stays.
--
-- There is no down file. This directory keeps none, so the way back is the transaction that ends
-- this header, its last paragraph (migrations.WayBack). Run it with every project's daemon on that
-- database stopped, in a rollback to a release that does not hold this migration. Before the
-- newer-release sequence below, run 20261206053940_sign_off_wake first only when the rollback
-- runs that recorded migration's way back. Run this way back after the ways
-- back of the releases that reached main later, 20261203182606_release_suspends_claims,
-- 20261203182604_pod_resume_claim, 20261203131223_step_suspension_and_delivery_agent and the newer
-- releases above it, and before the way back of 20261204000400_tree_run and the older ones below
-- it, since a rollback runs the ways back newest release first, whatever their stamps. Which ways
-- back run depends on the release the rollback goes to:
-- git ls-tree -r --name-only <tag> packages/daemon/internal/store/migrations, with <tag> that
-- release's tag, lists the migrations it holds, to compare with the versions the store recorded
-- (select version from schema_version order by version desc). A rollback runs the way back of
-- each migration that the store recorded and that release does not hold, newest first, whatever
-- its version (such as 20261201090000_run_retro_beside_merge, below 20261201223437_done_by_checks),
-- and at the place of 20261201223437_done_by_checks in that order block A of that migration for
-- each project, and its block B only where that release does not hold 20261201223437 either. This
-- way back deletes only
-- this migration's schema_version row, so the roll forward applies this file again: a cleared
-- snapshot is not restored, and that loses nothing, because the release before reads a stacked
-- merge as the issue's merge, and that read is the fault this change removes. Each statement runs
-- again with no error.
--
-- begin;
-- delete from schema_version where version = 20261204000500;
-- commit;
update issues owner
set merge_number = null,
    merge_head = null,
    merge_sha = null,
    merge_base = null,
    merge_repo = null,
    merged_at = null
where owner.merge_number is not null
    and owner.default_branch <> ''
    and owner.merge_base <> ''
    and owner.merge_base <> owner.default_branch
    and exists (
        select 1 from pull_requests base
        join issues base_owner on base_owner.key = base.issue
        where lower(base.repo) = lower(owner.merge_repo)
            and base.branch = owner.merge_base
            and base.issue <> owner.key
            and base_owner.project = owner.project
    );
