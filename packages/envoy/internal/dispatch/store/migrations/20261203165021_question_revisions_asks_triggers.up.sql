-- 20261203165021_question_revisions_asks_triggers.up.sql — the question map's two revision
-- triggers on `asks`, which run asks_question_revisions() (20261203165018) and move the documents
-- an ask names (its block's, its anchor's, its owner's) on each side of a write, and its owner on
-- a delete or on a move between documents or issues.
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
-- takes SHARE ROW EXCLUSIVE on `asks` alone (waits for writers only, never for readers), under a
-- 500ms `lock_timeout`. While its lock request waits for a writer already in flight, every later
-- writer of `asks` queues behind it. The bound keeps that queue to half a second, and the runner
-- then applies the migration again. A database that ran e46dcf5c's text of 20261203165018 already
-- holds these triggers, and `create or replace trigger` replaces each with the same definition, so
-- it boots.
set local lock_timeout = '500ms';

create or replace trigger asks_question_revisions_written after insert or delete on asks
  for each row execute function asks_question_revisions();
create or replace trigger asks_question_revisions_changed after update of block_artifact_id, block_id, issue_key, artifact_id, anchor, state, question on asks
  for each row when (old.block_artifact_id is distinct from new.block_artifact_id or old.block_id is distinct from new.block_id
    or old.issue_key is distinct from new.issue_key or old.artifact_id is distinct from new.artifact_id
    or (old.anchor ->> 'artifact_id') is distinct from (new.anchor ->> 'artifact_id')
    or old.state is distinct from new.state or old.question is distinct from new.question)
  execute function asks_question_revisions();
