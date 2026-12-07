-- 20261203165020_question_revisions_artifacts_triggers.up.sql — the question map's three revision
-- triggers on `artifacts`, which run artifacts_question_revisions() (20261203165018) and move a
-- document, and the owner issue where the row is, or was, its issue's primary spec.
--
-- Each of the nine tables whose writes move the question map's revisions has its triggers in a
-- migration of its own, 20261203165019 to 20261203165027 in the alphabetical order of the tables,
-- so no migration transaction holds one of those tables' locks while it waits for another's: the
-- release before writes graph_nodes before comments and document_blocks, and artifact_versions and
-- graph_nodes in both orders, so one transaction that held one table's SHARE ROW EXCLUSIVE while it
-- waited for another's could close a cycle with such a writer (20261203165018's header gives the
-- whole reason).
--
-- Locks and pre-deploy census: every statement here is a `set` or a `create or replace trigger`,
-- so the pre-deploy census exempts this migration from `pgmigrate.CensusTableLimit`
-- (catalog-only: no row of any existing table is read or rewritten). `create or replace trigger`
-- takes SHARE ROW EXCLUSIVE on `artifacts` alone (waits for writers only, never for readers),
-- under a 500ms `lock_timeout`. While its lock request waits for a writer already in flight, every
-- later writer of `artifacts` queues behind it. The bound keeps that queue to half a second, and
-- the runner then applies the migration again. A database that ran e46dcf5c's text of
-- 20261203165018 already holds these triggers, and `create or replace trigger` replaces each with
-- the same definition, so it boots.
set local lock_timeout = '500ms';

create or replace trigger artifacts_question_revisions_inserted after insert on artifacts
  for each row when (new.is_primary)
  execute function artifacts_question_revisions();
create or replace trigger artifacts_question_revisions_changed after update on artifacts
  for each row when (old.project_key is distinct from new.project_key or old.slug is distinct from new.slug or old.ref_key is distinct from new.ref_key
    or old.issue_key is distinct from new.issue_key or old.is_primary is distinct from new.is_primary)
  execute function artifacts_question_revisions();
create or replace trigger artifacts_question_revisions_deleted after delete on artifacts
  for each row execute function artifacts_question_revisions();
