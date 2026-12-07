-- 20261201223437_done_by_checks.up.sql — the phase verifying, in which an issue whose work merged
-- waits until the checks of its goal pass, and the schema of that wait: the columns of issues it
-- reads, two tables, two outbox kinds, two columns of production_checks and one of
-- pending_task_deliveries.
--
-- issues_phase_check takes verifying, the phase of an issue whose pull request merged and whose
-- close waits: for a check of its Verification document that Dispatch does not compute as a pass,
-- for its production check, for a defect, for an open next change, or for an issue beneath it. No
-- role works it and it holds no admission slot. The list keeps step, between reviewing and
-- accepting, as 20261130141605_deployment_roles wrote it before this file, so it holds every phase
-- the check before it holds. issues_held_from_check stays without verifying, as
-- 20261130141605_deployment_roles wrote it: no claim of a role works the phase, so no claim's
-- failure holds an issue there. Every row the upgrade finds
-- keeps its phase and its status: an issue in merging stays in merging, and one done stays done.
--
-- The merge snapshot is the issue's newest merge on its own row: merge_number, merge_head (the
-- final reviewed head), merge_sha, merge_base, merge_repo (the repository the merge fact named) and
-- merged_at (GitHub's merged_at of that pull request). A snapshot is a pull request's number
-- first: every other field is null where the number is, and a field with no value stays null.
--
-- The wait's own columns: close_wait_since, since when the close
-- waits; close_wait, the stored wait that close-wait.md renders, an object of each item with its
-- state and since when it stands, the newest entry into verifying and the close's time;
-- closed_on_checks_at, when the issue closed because its checks passed; next_change, the generation
-- of the next change that is open, null for none; next_change_follows, the number of the merged
-- pull request the newest next change started from, null where none started, which the merge of
-- that change's own pull request leaves as it is while it moves the snapshot; next_changes, the
-- count of next changes started; merger_completion_owed, that the merger's completion of the
-- generation that merged has not landed; and standing_told_at, when the owning architect was last
-- told what still holds the close. Every row the upgrade finds reads none of them: no issue waited
-- in verifying before this release. branch_started_generation is the newest generation of the issue
-- whose start of the working copy at the issue's branch has run, 0 for none. Every row the upgrade
-- finds reads 0: no start at the branch ran before this release.
--
-- tree_generation holds each row's own generation, which only on a root is the tree's run. The
-- upgrade gives each row its generation. Its default, 1, is the generation a root is first recorded
-- at, for an insert that names none: the daemon's own insert (PutIssue) always names it, and writes
-- each row's tree_generation as its generation. Nothing in this release reads the column. A daemon
-- of the release before names no tree_generation, so its writes leave the column behind
-- generation: the change that first reads the column must first set it again on those rows.
--
-- production_checks.relook_seq is the Dispatch sequence of the event that opened the newest look
-- after a close not_run, so a redelivery opens no second one. production_checks.generation is the
-- issue generation the check is of. Every check the upgrade finds reads generation 0, which binds no
-- generation: it runs on as the release before ran it.
-- An open production check of an issue an earlier release closed runs on as it ran.
--
-- defects holds each reason of a next change: a check Dispatch computes as a fail, a production
-- check's fail, or a defect a role reported, with the generation it was recorded in, the change that
-- carries it, and when that change merged or a withdrawal ended it. close_reads holds each issue's
-- newest read of its checks' states, with the moment the read began. The outbox takes close_read, the
-- read of an issue's checks for the judge of its close, and close_wait_publish, the write of its
-- close-wait.md. The kind list is the one of 20261201022639_project_controller_publish (the list
-- of 20261129041016_drop_merge_holds with project_controller_publish) with the two added, written
-- whole, standing above every list beneath it. pending_task_deliveries.start_at is where a task of
-- a next change written before the generation's start at the branch ran starts the working copy,
-- kept on the delivery so a restart between the queue and the send keeps it. Every delivery the
-- upgrade finds reads none.
--
-- There is no down file. This directory keeps none, so the way back is the two transactions that end
-- this header, its last paragraph (migrations.WayBack), run with every project's daemon on that
-- database stopped, before the earlier image is pinned. Which blocks run depends on the release
-- the rollback goes to, and so does which ways back run before them:
-- git ls-tree -r --name-only <tag> packages/daemon/internal/store/migrations, with <tag> that
-- release's tag, lists the migrations it holds, to compare with the versions the store recorded
-- (select version from schema_version order by version desc). A rollback runs the way back of each
-- migration that the store recorded and that release does not hold, newest first, whatever its
-- version: a version number does not say which release added a migration, so one below this one,
-- such as 20261201090000_run_retro_beside_merge, can be one of them. At this one's place in that
-- order, after the ways back of the migrations above it and before those below it, block A runs
-- once for each project, with <PROJECT> its key, in any order. Block B runs once, after block A
-- ran for every project, only where that release does not hold 20261201223437 either: a release
-- that holds 20261201223437 reads every column and value that block B drops.
--
-- Block A first prints the list that a person keeps, as two notices: the issues of the project that
-- stand in verifying, and the open defects of the project. psql prints each notice: keep both. On
-- the block-A-alone path, the table defects and its rows stay, so the kept list is a copy of the
-- open defects, not the only one; on a rollback to a release before 20261201223437, block B drops
-- defects and the open defects go with it. Block A then moves each issue of the project that
-- stands in verifying to merging, with status retro. The release before's boot sweep (sweepMerged)
-- closes each of them that holds a merged pull_requests row on its branch, which is the early
-- close this release ends. It skips an issue with no merged row on its branch (such as an issue
-- whose next change ended with no pull request, since starting a next change deletes non-open
-- pull_requests rows), one whose pull request merged into another issue's branch, and one with an
-- unfinished issue beneath it: the release before closes the last kind once the issues beneath it
-- leave the workflow, and each of the other two stays in merging, where a person closes it from
-- block A's printed list. After the roll forward a person reads the list and sets each listed
-- issue whose checks still do not pass to todo, which starts one next change of it. Block A
-- deletes the rows of the project that the release before cannot decode, since it decodes a row
-- strictly and fails such a row at every attempt: the close_read and close_wait_publish rows, the
-- notices and controller notices of the twelve kinds this release writes and the release before
-- does not decode, the issue_branch rows whose payload holds from, and the supervise rows whose
-- payload holds startAt. branch-refused is one of the twelve: the way back of
-- 20261202160500_branch_refusals deletes those notices too, but a rollback to a release that
-- holds that migration does not run that way back. An issue's close-wait.md stays in Dispatch as
-- its last version left it. Each statement that names a table or a column this migration adds
-- runs only where it still exists, so block A run again, or after block B, prints nothing it
-- cannot read and deletes that project's rows.
--
-- Block B (only in a rollback to a release before 20261201223437) refuses, and changes nothing,
-- while any issue stands in verifying. Then it drops the two tables and the new columns, puts back
-- outbox_kind_check and issues_phase_check without the new values, and deletes this migration's
-- schema_version row, so the roll forward applies this file again. The kind list it puts back is the one of 20261201022639_project_controller_publish, the
-- last list the release before writes, so the three state kinds, retro_bound and
-- project_controller_publish stand while merge_holds_changed stays out and close_read and
-- close_wait_publish go, after block A deleted every row of both.
-- The phase list it puts back is the one of 20261130141605_deployment_roles, the last phase list
-- the release before writes, so step stands and verifying goes.
-- An issue on a next change is an ordinary generation, which the release before runs to its merge
-- and closes there.
--
-- Its version stands above every migration of main that writes outbox_kind_check or
-- issues_phase_check, 20261130141605_deployment_roles and
-- 20261201022639_project_controller_publish among them, so each list it writes (together with
-- 20261201223438_merged_new_work above it) applies after main's on a fresh database and on a
-- database main migrated alike: Migrate applies every unrecorded migration in version order, so a
-- migration of main above this one that wrote outbox_kind_check or issues_phase_check would run
-- after this one on a fresh database, and before this one on a database main migrated, leaving
-- the two databases with different schemas.
-- 20261130141605_deployment_roles writes issues_phase_check with step, so this file's list holds
-- step too, and 20261201022639_project_controller_publish writes outbox_kind_check with
-- project_controller_publish, so this file's kind list and block B's hold it too.
--
-- -- Block A: once for each project, with <PROJECT> its key, in any order.
-- begin;
-- do $$ begin
--   if exists (select 1 from information_schema.columns where table_schema = current_schema() and table_name = 'issues' and column_name = 'close_wait_since') then
--     raise notice 'issues of <PROJECT> in verifying: %', (select coalesce(json_agg(listed), '[]') from (select key, close_wait_since, merge_number, merge_sha from issues where phase = 'verifying' and split_part(key, '-', 1) = '<PROJECT>' order by key) listed);
--   end if;
--   if to_regclass('defects') is not null then
--     raise notice 'open defects of <PROJECT>: %', (select coalesce(json_agg(listed), '[]') from (select issue, id, kind, text from defects where merged_at is null and withdrawn_at is null and split_part(issue, '-', 1) = '<PROJECT>' order by issue, id) listed);
--   end if;
-- end $$;
-- update issues set phase = 'merging', status = 'retro' where phase = 'verifying' and split_part(key, '-', 1) = '<PROJECT>';
-- delete from outbox where kind in ('close_read', 'close_wait_publish') and split_part(issue, '-', 1) = '<PROJECT>';
-- delete from outbox where kind in ('notice', 'controller_notice') and payload->>'kind' in ('close-waits', 'check-failed', 'check-unknown', 'defect-reported', 'next-change', 'close-wait-no-result', 'close-wait-standing', 'checks-unapproved', 'next-change-count', 'next-change-workspace', 'closed-check-failed', 'branch-refused') and split_part(issue, '-', 1) = '<PROJECT>';
-- delete from outbox where kind = 'issue_branch' and payload ? 'from' and split_part(issue, '-', 1) = '<PROJECT>';
-- delete from outbox where kind = 'supervise' and payload ? 'startAt' and split_part(issue, '-', 1) = '<PROJECT>';
-- commit;
-- -- Block B: once, after block A ran for every project, only in a rollback to a release before 20261201223437.
-- begin;
-- do $$ begin if exists (select 1 from issues where phase = 'verifying') then raise exception 'an issue still stands in verifying: run block A for its project first'; end if; end $$;
-- drop table if exists close_reads;
-- drop table if exists defects;
-- alter table issues drop column if exists merge_number, drop column if exists merge_head, drop column if exists merge_sha, drop column if exists merge_base, drop column if exists merge_repo, drop column if exists merged_at, drop column if exists close_wait_since, drop column if exists close_wait, drop column if exists closed_on_checks_at, drop column if exists next_change, drop column if exists next_change_follows, drop column if exists branch_started_generation, drop column if exists next_changes, drop column if exists merger_completion_owed, drop column if exists standing_told_at, drop column if exists tree_generation;
-- alter table production_checks drop column if exists relook_seq, drop column if exists generation;
-- alter table pending_task_deliveries drop column if exists start_at;
-- alter table outbox drop constraint if exists outbox_kind_check;
-- alter table outbox add constraint outbox_kind_check check (kind in ('dispatch_status', 'dispatch_message', 'notice', 'controller_notice', 'supervise', 'gate_seed', 'linger_close', 'workspace_remove', 'issue_branch', 'issue_suspend', 'check_wake', 'check_look', 'check_bound', 'role_message', 'phase_ended', 'issue_bundle', 'issue_release', 'gated_steps_publish', 'claim_release', 'hook_prompt', 'design_gates_publish', 'update_ask', 'merge_queue_read', 'merge_queue_removal', 'role_holders_publish', 'step_record', 'plan_record', 'conflict_confirm', 'merge_forward', 'design_changes', 'pending_basis_seed', 'reparent_seed', 'state_change', 'state_admission', 'state_boot', 'retro_bound', 'project_controller_publish'));
-- alter table issues drop constraint if exists issues_phase_check;
-- alter table issues add constraint issues_phase_check check (phase in ('admitted', 'awaiting_person', 'awaiting_children', 'planning', 'implementing', 'testing', 'reviewing', 'step', 'accepting', 'retro', 'merging', 'done', 'held'));
-- delete from schema_version where version = 20261201223437;
-- commit;
alter table issues drop constraint issues_phase_check;
alter table issues add constraint issues_phase_check check (phase in (
  'admitted', 'awaiting_person', 'awaiting_children', 'planning', 'implementing', 'testing', 'reviewing', 'step',
  'accepting', 'retro', 'merging', 'verifying', 'done', 'held'));

alter table issues
  add column merge_number integer constraint issues_merge_number_check check (merge_number > 0),
  add column merge_head text,
  add column merge_sha text,
  add column merge_base text,
  add column merge_repo text,
  add column merged_at timestamptz,
  add column close_wait_since timestamptz,
  add column close_wait jsonb constraint issues_close_wait_check check (jsonb_typeof(close_wait) = 'object'),
  add column closed_on_checks_at timestamptz,
  add column next_change bigint constraint issues_next_change_check check (next_change >= 1),
  add column next_change_follows integer constraint issues_next_change_follows_check check (next_change_follows > 0),
  add column branch_started_generation bigint not null default 0
    constraint issues_branch_started_generation_check check (branch_started_generation >= 0),
  add column next_changes integer not null default 0 constraint issues_next_changes_check check (next_changes >= 0),
  add column merger_completion_owed boolean not null default false,
  add column standing_told_at timestamptz,
  add column tree_generation bigint constraint issues_tree_generation_check check (tree_generation >= 0),
  -- A snapshot is a pull request's number first: no other field of it stands without one.
  add constraint issues_merge_snapshot_check check (merge_number is not null
    or (merge_head is null and merge_sha is null and merge_base is null and merge_repo is null and merged_at is null));
update issues set tree_generation = generation;
alter table issues alter column tree_generation set not null, alter column tree_generation set default 1;

alter table production_checks
  add column relook_seq bigint not null default 0 constraint production_checks_relook_seq_check check (relook_seq >= 0),
  add column generation bigint not null default 0 constraint production_checks_generation_check check (generation >= 0);

alter table pending_task_deliveries add column start_at jsonb;

create table defects (
  id bigint generated always as identity primary key,
  issue text not null references issues (key) on delete cascade,
  generation bigint not null check (generation >= 0),
  kind text not null constraint defects_kind_check check (kind in ('check', 'production', 'defect')),
  text text not null check (btrim(text) <> ''),
  role text not null default '',
  head text not null default '',
  check_block text not null default '',
  result_id text not null default '',
  reported_at timestamptz not null,
  carried_by bigint check (carried_by >= 1),
  merged_at timestamptz,
  withdrawn_at timestamptz,
  withdraw_reason text not null default '',
  -- A reported defect names the head its role saw it at, and a check's reason its check and its
  -- deciding result.
  check (kind <> 'defect' or head ~ '^[0-9a-f]{40}$'),
  check (kind <> 'check' or (check_block <> '' and result_id <> '')),
  -- Only a change that carries a defect can merge it, and a withdrawal says why.
  check (merged_at is null or carried_by is not null),
  check ((withdrawn_at is null) = (withdraw_reason = '')));

-- The open defects of an issue: what the close's Defects term and the way back's list read.
create index defects_open on defects (issue) where withdrawn_at is null and merged_at is null;

create table close_reads (
  issue text primary key references issues (key) on delete cascade,
  generation bigint not null check (generation >= 0),
  read_at timestamptz not null,
  failure text not null default '',
  answer jsonb,
  recorded_at timestamptz not null,
  -- A read holds Dispatch's answer, or says why it failed.
  check ((failure = '') = (answer is not null)));

alter table outbox drop constraint if exists outbox_kind_check;
alter table outbox add constraint outbox_kind_check check (kind in (
  'dispatch_status', 'dispatch_message', 'notice', 'controller_notice', 'supervise', 'gate_seed',
  'linger_close', 'workspace_remove', 'issue_branch', 'issue_suspend', 'check_wake',
  'check_look', 'check_bound', 'role_message', 'phase_ended', 'issue_bundle', 'issue_release',
  'gated_steps_publish', 'claim_release', 'hook_prompt', 'design_gates_publish', 'update_ask',
  'merge_queue_read', 'merge_queue_removal', 'role_holders_publish', 'step_record', 'plan_record',
  'conflict_confirm', 'merge_forward', 'design_changes', 'pending_basis_seed', 'reparent_seed',
  'state_change', 'state_admission', 'state_boot', 'retro_bound', 'project_controller_publish',
  'close_read', 'close_wait_publish'));
