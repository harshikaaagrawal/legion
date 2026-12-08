-- 20261204000400_tree_run.up.sql — the tree's run, issues.tree_generation, becomes what the design
-- news functions and the step's run witness read, so a root's next change, which raises the root's
-- generation alone, ends no run of its tree's members and of its tree's architect.
--
-- 20261201223437_done_by_checks added issues.tree_generation and gave each row its own generation,
-- and nothing read the column. This release reads it on a tree root as the tree's run: a root's
-- next change raises the root's generation and leaves its tree_generation, and only a rerun of the
-- whole tree raises it (record.Store.ClearTreeGeneration). The upgrade first sets tree_generation
-- again from generation on every row, in the same transaction as the functions below: a daemon of
-- a release before 20261201223437 names no tree_generation, so a row it wrote, or a re-admission
-- it made, can hold the column behind generation, and before this release no code makes the two
-- differ, so the copy loses nothing.
--
-- design_news_current takes the item's audience, so an item told to the architect of a tree root
-- counts while the root's tree_generation equals the item's generation, and every other item while
-- its issue's generation does; either counts only while the tree's root holds the item's tree
-- generation as its tree_generation. design_news_credits and design_news_openings, as
-- 20261201070351_design_news_agents wrote them, pass each item's audience. step_run_witness's
-- root_generation reads the root's tree_generation. The three-argument design_news_current is
-- dropped: nothing of this release calls it. The migration writes no list of a constraint,
-- outbox_kind_check, defects_kind_check and issues_phase_check among them.
--
-- A daemon of the release before writes tree_generation as each row's generation, and one of a
-- release before 20261201223437 names none, so either can end the tree's run of a root whose next
-- change raised its generation alone. Stop each daemon of the release before on the database, then
-- start this release's: the upgrade repairs the rows an earlier daemon wrote before it, and no
-- earlier daemon writes a row after it.
--
-- There is no down file. This directory keeps none, so the way back is the transaction that ends
-- this header, its last paragraph (migrations.WayBack). Run it with every project's daemon on that
-- database stopped, in a rollback to a release that does not hold this migration. Before the
-- newer-release sequence below, run 20261206053940_sign_off_wake first only when the rollback
-- runs that recorded migration's way back. Run this way back after the ways
-- back of the releases that reached main later, 20261203182606_release_suspends_claims,
-- 20261203182604_pod_resume_claim, 20261203131223_step_suspension_and_delivery_agent and the newer
-- releases above it, and before the way back of each older one below it, since a rollback runs
-- the ways back newest release first, whatever their stamps. Which ways back run depends on the
-- release the rollback goes to:
-- git ls-tree -r --name-only <tag> packages/daemon/internal/store/migrations, with <tag> that
-- release's tag, lists the migrations it holds, to compare with the versions the store recorded
-- (select version from schema_version order by version desc). A rollback runs the way back of each
-- migration that the store recorded and that release does not hold, newest first, whatever its
-- version (such as 20261201090000_run_retro_beside_merge, below 20261201223437_done_by_checks),
-- and at the place of 20261201223437_done_by_checks in that order block A of that migration for
-- each project, and its block B only where that release does not hold 20261201223437 either.
-- Block B drops
-- tree_generation, which the functions this migration writes read. This way back gives each
-- issue_bundle, issue_release and issue_suspend row the outbox still holds the tree generation the
-- release before reads, its root's generation: after the way back a member of a tree whose root
-- ran a next change can be told one item of design news again, since its credits name the old tree
-- generation. It puts back design_news_current with three arguments as 20261119203047_design_news
-- wrote it, design_news_credits and design_news_openings as 20261201070351_design_news_agents
-- wrote them, and step_run_witness as 20261117004117_step_starts wrote it, drops the four-argument
-- design_news_current, and deletes this migration's schema_version row, so the roll forward
-- applies this file again. Each statement runs again with no error.
--
-- begin;
-- update outbox o set payload = jsonb_set(o.payload, '{treeGeneration}', to_jsonb(root.generation)) from issues i join issues root on root.key = i.tree where i.key = o.issue and o.kind in ('issue_bundle', 'issue_release', 'issue_suspend');
-- create or replace function design_news_current(told_issue text, told_generation bigint, told_tree_generation bigint)
--   returns boolean language sql stable as $$
--   select exists (select 1 from issues owner join issues root on root.key = owner.tree
--     where owner.key = told_issue and owner.generation = told_generation and root.generation = told_tree_generation)
-- $$;
-- create or replace function design_news_credits(carried jsonb)
--   returns table (issue text, audience text, agent text, link jsonb) language sql stable as $$
--   select item.issue, item.audience, coalesce(item.agent, ''), jsonb_build_object('step', item.step, 'from', item."from", 'to', item."to")
--   from jsonb_to_recordset(coalesce(carried -> 'items', '[]'::jsonb))
--     as item (issue text, audience text, agent text, step text, "from" int, "to" int, generation bigint, tree_generation bigint)
--   where design_news_current(item.issue, item.generation, item.tree_generation)
-- $$;
-- create or replace function design_news_openings(carried jsonb)
--   returns table (issue text, audience text, agent text, seq integer) language sql stable as $$
--   select opened.issue, opened.audience, coalesce(opened.agent, ''), opened.seq
--   from jsonb_to_recordset(coalesce(carried -> 'openings', '[]'::jsonb))
--     as opened (issue text, audience text, agent text, seq int, closed boolean, generation bigint, tree_generation bigint)
--   where not coalesce(opened.closed, false) and design_news_current(opened.issue, opened.generation, opened.tree_generation)
-- $$;
-- create or replace function step_run_witness(issue_key text, tree_key text) returns jsonb language sql stable as $$
--   select jsonb_build_object(
--     'at', coalesce(case when i.phase = 'held' then i.held_from end, i.phase),
--     'generation', i.generation,
--     'pass', (select p.pass from phases p where p.issue = i.key and p.role = 'implementer'),
--     'entries', (select jsonb_object_agg(p.role, p.entry) from phases p where p.issue = i.key),
--     'root_generation', root.generation,
--     'lingers', root.linger_until is not null)
--   from issues i left join issues root on root.key = tree_key
--   where i.key = issue_key
-- $$;
-- drop function if exists design_news_current(text, text, bigint, bigint);
-- delete from schema_version where version = 20261204000400;
-- commit;
update issues set tree_generation = generation;

-- design_news_current is the one rule of which news of a delivery's copy still counts, now read on
-- the tree's run: an item or an opening rendered for told_issue in a tree whose run stood at
-- told_tree_generation counts while the root of the tree it stands in now holds that tree
-- generation. An item told to the architect of a tree root (told_audience architect, told_issue the
-- root) was rendered at the tree's generation, and counts while the root's tree_generation is
-- told_generation: a root's next change raises its own generation and not the tree's, and so does
-- not end its tree's architect's run. Every other item counts while its issue's generation is
-- told_generation, as before.
create function design_news_current(told_issue text, told_audience text, told_generation bigint, told_tree_generation bigint)
  returns boolean language sql stable as $$
  select exists (select 1 from issues owner join issues root on root.key = owner.tree
    where owner.key = told_issue and root.tree_generation = told_tree_generation
      and case when told_audience = 'architect' and owner.key = owner.tree then owner.tree_generation else owner.generation end = told_generation)
$$;

-- design_news_credits and design_news_openings are 20261201070351_design_news_agents's readings of
-- a delivery's copy, each item and opening read on the rule above with its audience.
create or replace function design_news_credits(carried jsonb)
  returns table (issue text, audience text, agent text, link jsonb) language sql stable as $$
  select item.issue, item.audience, coalesce(item.agent, ''), jsonb_build_object('step', item.step, 'from', item."from", 'to', item."to")
  from jsonb_to_recordset(coalesce(carried -> 'items', '[]'::jsonb))
    as item (issue text, audience text, agent text, step text, "from" int, "to" int, generation bigint, tree_generation bigint)
  where design_news_current(item.issue, item.audience, item.generation, item.tree_generation)
$$;

create or replace function design_news_openings(carried jsonb)
  returns table (issue text, audience text, agent text, seq integer) language sql stable as $$
  select opened.issue, opened.audience, coalesce(opened.agent, ''), opened.seq
  from jsonb_to_recordset(coalesce(carried -> 'openings', '[]'::jsonb))
    as opened (issue text, audience text, agent text, seq int, closed boolean, generation bigint, tree_generation bigint)
  where not coalesce(opened.closed, false) and design_news_current(opened.issue, opened.audience, opened.generation, opened.tree_generation)
$$;

drop function design_news_current(text, bigint, bigint);

-- step_run_witness's root_generation is the tree's run, which a root's re-admission raises: a
-- member's step the linger ended starts again at its promotion, and a root's next change, which
-- raises the root's own generation alone, ends no member's step.
create or replace function step_run_witness(issue_key text, tree_key text) returns jsonb language sql stable as $$
  select jsonb_build_object(
    'at', coalesce(case when i.phase = 'held' then i.held_from end, i.phase),
    'generation', i.generation,
    'pass', (select p.pass from phases p where p.issue = i.key and p.role = 'implementer'),
    'entries', (select jsonb_object_agg(p.role, p.entry) from phases p where p.issue = i.key),
    'root_generation', root.tree_generation,
    'lingers', root.linger_until is not null)
  from issues i left join issues root on root.key = tree_key
  where i.key = issue_key
$$;
