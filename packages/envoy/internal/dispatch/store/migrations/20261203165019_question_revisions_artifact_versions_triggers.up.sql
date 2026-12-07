-- 20261203165019_question_revisions_artifact_versions_triggers.up.sql — the question map's two
-- revision triggers on `artifact_versions`, which run artifact_versions_question_revisions()
-- (20261203165018) and move a version's document and the stamp of each slot a write leaves or
-- takes.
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
-- takes SHARE ROW EXCLUSIVE on `artifact_versions` alone (waits for writers only, never for
-- readers), under a 500ms `lock_timeout`. While its lock request waits for a writer already in
-- flight, every later writer of `artifact_versions` queues behind it. The bound keeps that queue to
-- half a second, and the runner then applies the migration again. A database that ran e46dcf5c's
-- text of 20261203165018 already holds these triggers, and `create or replace trigger` replaces
-- each with the same definition, so it boots.
set local lock_timeout = '500ms';

create or replace trigger artifact_versions_question_revisions_written after insert or delete on artifact_versions
  for each row execute function artifact_versions_question_revisions();
create or replace trigger artifact_versions_question_revisions_changed after update of artifact_id, number, markdown on artifact_versions
  for each row when (old.artifact_id is distinct from new.artifact_id or old.number is distinct from new.number or old.markdown is distinct from new.markdown)
  execute function artifact_versions_question_revisions();
