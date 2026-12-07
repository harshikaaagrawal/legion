-- 20261203165018_question_map_revisions.down.sql
--
-- The rollback an operator runs by hand. It works on a database that ran either text of the
-- migration: the first, which the up file's replaces line names and which created, in its one
-- transaction, the twenty-one triggers of the nine tables, two triggers on messages and their
-- function messages_question_revisions(), and the second, which creates no trigger and replaces the
-- body of messages_search_items_queue() (20261201082432) instead. On either, the nine migrations
-- after it, 20261203165019 to 20261203165027, hold the nine tables' triggers, one table each, and
-- each one's own rollback drops its triggers: an operator runs those first, from 20261203165027
-- down, and this file last. The triggers go first here too, in the reverse of the order the first
-- text made them, so nothing writes the revisions while they go. The nine tables' triggers carry
-- `if exists` because their own rollbacks run first and drop them. Run after those, this file finds
-- none of them and holds no lock on the nine tables. Run before them while a Dispatch process
-- serves, each of its drops takes ACCESS EXCLUSIVE on its table, and run as one transaction it holds
-- those locks together and could deadlock with a writer. It therefore runs before them only while
-- no Dispatch process serves. The two triggers on messages carry `if exists` because only the
-- first text made them. Then messages_search_items_queue() takes back the body 20261201082432
-- created, byte for byte, so that it calls no bump once the bumps are gone; on a database that ran
-- the first text that body is already the one it holds. Then the functions go,
-- messages_question_revisions() with `if exists` for the same reason as its triggers, and then the
-- tables. A build that reads the revisions answers every question-map poll from the validator a
-- missing table cannot give, so this is run only with that build gone.
drop trigger if exists projects_question_revisions_changed on projects;
drop trigger if exists project_access_question_revisions_changed on project_access;
drop trigger if exists project_access_question_revisions_written on project_access;
drop trigger if exists messages_question_revisions_deleted on messages;
drop trigger if exists messages_question_revisions_changed on messages;
drop trigger if exists graph_tuples_question_revisions_deleted on graph_tuples;
drop trigger if exists graph_tuples_question_revisions_changed on graph_tuples;
drop trigger if exists graph_tuples_question_revisions_inserted on graph_tuples;
drop trigger if exists graph_nodes_question_revisions_deleted on graph_nodes;
drop trigger if exists graph_nodes_question_revisions_changed on graph_nodes;
drop trigger if exists graph_nodes_question_revisions_inserted on graph_nodes;
drop trigger if exists document_blocks_question_revisions_deleted on document_blocks;
drop trigger if exists document_blocks_question_revisions_changed on document_blocks;
drop trigger if exists document_blocks_question_revisions_inserted on document_blocks;
drop trigger if exists comments_question_revisions_deleted on comments;
drop trigger if exists comments_question_revisions_changed on comments;
drop trigger if exists asks_question_revisions_changed on asks;
drop trigger if exists asks_question_revisions_written on asks;
drop trigger if exists artifacts_question_revisions_deleted on artifacts;
drop trigger if exists artifacts_question_revisions_changed on artifacts;
drop trigger if exists artifacts_question_revisions_inserted on artifacts;
drop trigger if exists artifact_versions_question_revisions_changed on artifact_versions;
drop trigger if exists artifact_versions_question_revisions_written on artifact_versions;
create or replace function messages_search_items_queue() returns trigger language plpgsql as $$
begin
  if tg_op = 'DELETE' then
    if old.issue_key is not null then
      insert into search_items_queue (kind, item_id) values ('message', old.id::text);
    end if;
  elsif tg_op = 'INSERT' then
    if new.issue_key is not null then
      insert into search_items_queue (kind, item_id) values ('message', new.id::text);
    end if;
  elsif old.issue_key is not null or new.issue_key is not null then
    insert into search_items_queue (kind, item_id) values ('message', new.id::text);
  end if;
  return null;
end $$;
drop function projects_question_revisions();
drop function project_access_question_revisions();
drop function if exists messages_question_revisions();
drop function graph_tuples_question_revisions();
drop function graph_nodes_question_revisions();
drop function document_blocks_question_revisions();
drop function comments_question_revisions();
drop function asks_question_revisions();
drop function artifacts_question_revisions();
drop function artifact_versions_question_revisions();
drop function question_version_bump(uuid, integer);
drop function question_project_bump(text);
drop function question_owner_bump(text, uuid);
drop function question_document_bump(uuid);
drop table question_version_revisions;
drop table question_project_revisions;
drop table question_owner_revisions;
drop table question_document_revisions;
