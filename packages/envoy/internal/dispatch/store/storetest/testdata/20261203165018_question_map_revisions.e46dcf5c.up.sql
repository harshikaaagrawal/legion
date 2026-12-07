-- 20261203165018_question_map_revisions.up.sql
--
-- The kept revisions a question-map poll (GET /api/v1/references/questions) answers 304 from. A
-- reader that holds the last answer's tag can be told "unchanged" from a few rows alone, if the
-- database keeps, for each thing a map is made of, a number that rises with every write of it.
-- This migration keeps those numbers, in the database, so that every writer moves them, a process
-- of the release before included, and raw SQL included.
--
-- Three kinds of key, one table each:
--
--   - question_document_revisions (artifact_id): a document. Each write of its versions, of its
--     address (project_key, slug, ref_key, issue_key), of its ask blocks, of the asks that sit on
--     its blocks, are anchored to it or are owned by it, and of its node's visibility moves it.
--   - question_owner_revisions (issue_key, artifact_id, exactly one of them): the owner of a
--     source, an issue or a document no issue owns (a project document, an agent conversation's
--     document, which own their asks and comments: asks_one_owner, comments_one_owner). The rarer
--     inputs of a scope move it: a change of a reply chain or of the primary spec, the removal of a
--     comment, a message or an ask, and the visibility of a comment's, a message's or an ask's node.
--   - question_project_revisions (project_key): a project's access rule.
--
-- And one stamp that no tag names, question_version_revisions (artifact_id, number): one stored
-- version of a document, moved by each insert and delete of the version and by each write of its
-- number, its document or its markdown, so that the parsed-blocks cache of a question map reads
-- another stamp for a number written again after its version's delete and for a markdown rewritten
-- in place, while every other version of the document keeps its own.
--
-- A key's revision is the sum of the weight of its rows, and 0 where it has none, so this
-- migration writes no row: every key starts at 0, a write made before it is in the first tag's
-- body and moves nothing that tag reads, and a key that is deleted and taken again (an issue key a
-- new issue reuses) keeps rising from where it stood, since no row is deleted but by a fold.
-- There is no foreign key, for the reason comment_watermarks has none (20261106020619): a
-- revision left behind for a deleted key costs a row and is read by nobody.
--
-- A bump does not wait. comment_watermarks' upsert waits on a conflicting row, which is safe there
-- because a comment's trigger bumps at most two keys; one transaction here can bump many keys in
-- any order, and two of them bumping the same two documents in opposite orders would deadlock.
-- A bump therefore (1) probes the key's index for a row of this transaction's own xid: a row there
-- means this transaction has bumped the key already, and the bump ends, so a write of five hundred
-- blocks of one document costs one bump of it; (2) otherwise takes the key's first 16 rows in
-- index order, locks those of them it can lock without waiting (for update skip locked), deletes
-- them, and inserts one row whose weight is 1 plus theirs. The 16 rows are chosen before any is
-- locked, in a subquery of the same statement, so a locked row is skipped and never replaced by a
-- later one: a bump reads at most 17 rows and writes at most 17, and the sum rises by exactly one
-- for each bump that commits. A reader sees the old sum or the new one, and the rows a burst of
-- concurrent bumps leaves on one key shrink at each later bump. Each statement is one SQL
-- statement, so the ctids it collects are read under the one snapshot that keeps vacuum from
-- reusing them.
--
-- Each bump can delete up to 16 rows, so a busy key makes dead tuples fast. The tables are created
-- with storage parameters that make autovacuum follow each thousand dead rows of the table,
-- whatever its size, rather than a fraction of it, and take no cost delay.
--
-- The triggers are plain row triggers, after the write. Seventeen of the twenty-three carry a WHEN
-- clause, so that a write that changes no input of a map runs no function. The six that carry none
-- are the inserts and deletes of artifact_versions, asks and project_access and the deletes of
-- artifacts, comments and messages: each runs its function for every row it is handed, and a bump
-- whose key the row leaves null (a direct message's issue, an ask's missing document) returns at
-- once. They are not deferred: a bump waits on nothing, so there is nothing to gain from holding
-- it to commit, and a reader sees a write and its revision together or neither. A trigger moves
-- the keys its own row's old and new values name.
-- Where it must read another row to find a key it reads by an index, and only a column that is
-- written once or in the transaction of the write it watches: the graph_nodes trigger reads an
-- artifact's row by ref_key (artifacts_ref_key_key) and an ask's, comment's or message's row by
-- id (asks_id_text, comments_id_text, messages_id_text), and the graph_tuples trigger reads
-- document_blocks by (node_kind, node_address) (document_blocks_node_address), which is the join
-- the map's copy statement makes. A trigger bumps at most eight keys, but for the graph_tuples
-- trigger, which bumps each document whose block row holds the tuple's from node: one, except
-- where raw renames let several documents hold one address.
--
-- An ask's anchor can hold an artifact_id that is no uuid, or a JSON number, beside a block
-- document (an earlier release could store one,
-- packages/envoy/internal/dispatch/api/ask_anchor_artifact_test.go), so the anchor's document is
-- read as store.CastableUUID reads it, and a value that is no uuid names no document and adds no
-- key: the write goes on.
--
-- The statements here are creates of new tables, indexes on them, functions in plpgsql and
-- triggers, which the pre-deploy census exempts from its table-size limit (pgmigrate
-- tableSizeExemption): no statement reads a stored row, so the time it holds its locks does not
-- grow with artifact_versions, graph_tuples, document_blocks or graph_nodes, which carry its
-- triggers. `create trigger` takes SHARE ROW EXCLUSIVE on its table: a read is not held, every
-- write of that table waits for the commit, and the migration waits for the writes already in
-- flight. The triggers are created in the alphabetical order of their tables, so that the
-- migration takes its locks in one order, and the functions and tables come first, because they
-- lock no existing table, so the window is the twenty-three create trigger statements on ten
-- tables alone. The lock wait is set below the deadlock check as 20261101182522's is (its header
-- says why): a live writer that writes two of these tables in the other order closes a cycle with
-- this transaction, and this transaction gives up first, applying nothing, and the runner applies
-- it again.
set local lock_timeout = '500ms';

create table question_document_revisions (
  artifact_id uuid not null,
  weight bigint not null,
  xid xid8 not null default pg_current_xact_id()
) with (autovacuum_vacuum_scale_factor = 0, autovacuum_vacuum_threshold = 1000, autovacuum_vacuum_insert_threshold = 1000, autovacuum_vacuum_cost_delay = 0);
create index question_document_revisions_key on question_document_revisions (artifact_id, xid);

create table question_owner_revisions (
  issue_key text,
  artifact_id uuid,
  weight bigint not null,
  xid xid8 not null default pg_current_xact_id(),
  constraint question_owner_revisions_one_owner check ((issue_key is null) <> (artifact_id is null))
) with (autovacuum_vacuum_scale_factor = 0, autovacuum_vacuum_threshold = 1000, autovacuum_vacuum_insert_threshold = 1000, autovacuum_vacuum_cost_delay = 0);
create index question_owner_revisions_issue_key on question_owner_revisions (issue_key, xid) where issue_key is not null;
create index question_owner_revisions_artifact_id on question_owner_revisions (artifact_id, xid) where artifact_id is not null;

create table question_project_revisions (
  project_key text not null,
  weight bigint not null,
  xid xid8 not null default pg_current_xact_id()
) with (autovacuum_vacuum_scale_factor = 0, autovacuum_vacuum_threshold = 1000, autovacuum_vacuum_insert_threshold = 1000, autovacuum_vacuum_cost_delay = 0);
create index question_project_revisions_key on question_project_revisions (project_key, xid);

create table question_version_revisions (
  artifact_id uuid not null,
  number integer not null,
  weight bigint not null,
  xid xid8 not null default pg_current_xact_id()
) with (autovacuum_vacuum_scale_factor = 0, autovacuum_vacuum_threshold = 1000, autovacuum_vacuum_insert_threshold = 1000, autovacuum_vacuum_cost_delay = 0);
create index question_version_revisions_key on question_version_revisions (artifact_id, number, xid);

-- The four bumps. Each statement names its arguments by position ($1, $2), so that
-- TestABumpReadsAndWritesABoundedNumberOfRows can run the statement it finds between the marker
-- comments exactly as the function runs it, with bound arguments, under EXPLAIN (ANALYZE, BUFFERS).
-- A call naming no key does nothing.
--
-- Each bump runs with sequential and bitmap scans off (a function's own setting, which ends with
-- the call and touches no statement of the writing transaction). The bound above is the bound of
-- an ordered index scan that stops at its limit; a planner that finds a key with a score of rows
-- in its statistics prices a bitmap scan and a sort below that scan, and would read every row of
-- the key for each bump, and over a table small enough it would read the whole table. The setting
-- costs about a microsecond a call (measured on 200,000 calls of the probe).
create function question_document_bump(bump_artifact_id uuid) returns void language plpgsql
  set enable_seqscan = off set enable_bitmapscan = off as $$
begin
  if bump_artifact_id is null then
    return;
  end if;
  -- bump:probe
  perform 1 from question_document_revisions r where r.artifact_id = $1 and r.xid = pg_current_xact_id();
  -- end:probe
  if found then
    return;
  end if;
  -- bump:fold
  with candidates as (
    select r.ctid as tid from question_document_revisions r where r.artifact_id = $1 order by r.xid limit 16
  ), locked as materialized (
    select r.ctid as tid from question_document_revisions r
    where r.ctid = any (array(select c.tid from candidates c))
    for update skip locked
  ), folded as (
    delete from question_document_revisions r where r.ctid = any (array(select l.tid from locked l)) returning r.weight
  )
  insert into question_document_revisions (artifact_id, weight)
  select $1, 1 + coalesce(sum(f.weight), 0) from folded f;
  -- end:fold
end $$;

-- An owner is an issue's key or the document that owns the asks and comments of no issue: the
-- first non-null argument names it, and a call naming neither does nothing.
create function question_owner_bump(bump_issue_key text, bump_artifact_id uuid) returns void language plpgsql
  set enable_seqscan = off set enable_bitmapscan = off as $$
begin
  if bump_issue_key is not null then
    -- bump:issue-probe
    perform 1 from question_owner_revisions r where r.issue_key = $1 and r.xid = pg_current_xact_id();
    -- end:issue-probe
    if found then
      return;
    end if;
    -- bump:issue-fold
    with candidates as (
      select r.ctid as tid from question_owner_revisions r where r.issue_key = $1 order by r.xid limit 16
    ), locked as materialized (
      select r.ctid as tid from question_owner_revisions r
      where r.ctid = any (array(select c.tid from candidates c))
      for update skip locked
    ), folded as (
      delete from question_owner_revisions r where r.ctid = any (array(select l.tid from locked l)) returning r.weight
    )
    insert into question_owner_revisions (issue_key, weight)
    select $1, 1 + coalesce(sum(f.weight), 0) from folded f;
    -- end:issue-fold
  elsif bump_artifact_id is not null then
    -- bump:artifact-probe
    perform 1 from question_owner_revisions r where r.artifact_id = $2 and r.xid = pg_current_xact_id();
    -- end:artifact-probe
    if found then
      return;
    end if;
    -- bump:artifact-fold
    with candidates as (
      select r.ctid as tid from question_owner_revisions r where r.artifact_id = $2 order by r.xid limit 16
    ), locked as materialized (
      select r.ctid as tid from question_owner_revisions r
      where r.ctid = any (array(select c.tid from candidates c))
      for update skip locked
    ), folded as (
      delete from question_owner_revisions r where r.ctid = any (array(select l.tid from locked l)) returning r.weight
    )
    insert into question_owner_revisions (artifact_id, weight)
    select $2, 1 + coalesce(sum(f.weight), 0) from folded f;
    -- end:artifact-fold
  end if;
end $$;

create function question_project_bump(bump_project_key text) returns void language plpgsql
  set enable_seqscan = off set enable_bitmapscan = off as $$
begin
  if bump_project_key is null then
    return;
  end if;
  -- bump:probe
  perform 1 from question_project_revisions r where r.project_key = $1 and r.xid = pg_current_xact_id();
  -- end:probe
  if found then
    return;
  end if;
  -- bump:fold
  with candidates as (
    select r.ctid as tid from question_project_revisions r where r.project_key = $1 order by r.xid limit 16
  ), locked as materialized (
    select r.ctid as tid from question_project_revisions r
    where r.ctid = any (array(select c.tid from candidates c))
    for update skip locked
  ), folded as (
    delete from question_project_revisions r where r.ctid = any (array(select l.tid from locked l)) returning r.weight
  )
  insert into question_project_revisions (project_key, weight)
  select $1, 1 + coalesce(sum(f.weight), 0) from folded f;
  -- end:fold
end $$;

create function question_version_bump(bump_artifact_id uuid, bump_number integer) returns void language plpgsql
  set enable_seqscan = off set enable_bitmapscan = off as $$
begin
  if bump_artifact_id is null or bump_number is null then
    return;
  end if;
  -- bump:probe
  perform 1 from question_version_revisions r where r.artifact_id = $1 and r.number = $2 and r.xid = pg_current_xact_id();
  -- end:probe
  if found then
    return;
  end if;
  -- bump:fold
  with candidates as (
    select r.ctid as tid from question_version_revisions r where r.artifact_id = $1 and r.number = $2 order by r.xid limit 16
  ), locked as materialized (
    select r.ctid as tid from question_version_revisions r
    where r.ctid = any (array(select c.tid from candidates c))
    for update skip locked
  ), folded as (
    delete from question_version_revisions r where r.ctid = any (array(select l.tid from locked l)) returning r.weight
  )
  insert into question_version_revisions (artifact_id, number, weight)
  select $1, $2, 1 + coalesce(sum(f.weight), 0) from folded f;
  -- end:fold
end $$;

-- artifact_versions: the document, and the stamp of each slot the write leaves or takes. An
-- update that renumbers or moves a version moves both slots, and one that rewrites its markdown
-- moves its own; an update of summary, renamed_by_delete, accepted_from or the file columns alone
-- is none (the trigger's column list and WHEN clause).
create function artifact_versions_question_revisions() returns trigger language plpgsql as $$
begin
  if tg_op <> 'INSERT' then
    perform question_document_bump(old.artifact_id);
    perform question_version_bump(old.artifact_id, old.number);
  end if;
  if tg_op <> 'DELETE' then
    perform question_document_bump(new.artifact_id);
    perform question_version_bump(new.artifact_id, new.number);
  end if;
  return null;
end $$;

-- artifacts: the document, and the owner issue where the row is, or was, its issue's primary
-- spec, which a map reads as the scope of a source that names no document. A move of a document
-- that is no issue's primary spec moves the document alone: no other map reads its issue.
create function artifacts_question_revisions() returns trigger language plpgsql as $$
begin
  if tg_op = 'INSERT' then
    perform question_owner_bump(new.issue_key, null);
    return null;
  end if;
  perform question_document_bump(old.id);
  if tg_op = 'DELETE' then
    if old.is_primary then
      perform question_owner_bump(old.issue_key, null);
    end if;
    return null;
  end if;
  perform question_document_bump(new.id);
  if old.is_primary is distinct from new.is_primary or old.issue_key is distinct from new.issue_key then
    if old.is_primary then
      perform question_owner_bump(old.issue_key, null);
    end if;
    if new.is_primary then
      perform question_owner_bump(new.issue_key, null);
    end if;
  end if;
  return null;
end $$;

-- asks: the documents the ask names (its block's, its anchor's, its owner's), on each side of the
-- write, and the owner on a delete. An update that changes the document or the issue the ask names
-- also moves the owner of each side that names no document, since that side's scope was its issue's
-- primary spec: an answer or a reword of such an ask moves nothing, and a move of an ask between
-- two documents moves those two documents alone.
create function asks_question_revisions() returns trigger language plpgsql as $$
declare
  old_anchored uuid;
  new_anchored uuid;
begin
  if tg_op <> 'INSERT' then
    old_anchored := case when pg_input_is_valid(old.anchor ->> 'artifact_id', 'uuid') then (old.anchor ->> 'artifact_id')::uuid end;
    perform question_document_bump(old.block_artifact_id);
    perform question_document_bump(old_anchored);
    perform question_document_bump(old.artifact_id);
  end if;
  if tg_op <> 'DELETE' then
    new_anchored := case when pg_input_is_valid(new.anchor ->> 'artifact_id', 'uuid') then (new.anchor ->> 'artifact_id')::uuid end;
    perform question_document_bump(new.block_artifact_id);
    perform question_document_bump(new_anchored);
    perform question_document_bump(new.artifact_id);
  end if;
  if tg_op = 'DELETE' then
    perform question_owner_bump(old.issue_key, old.artifact_id);
  elsif tg_op = 'UPDATE' and (old.block_artifact_id is distinct from new.block_artifact_id
      or (old.anchor ->> 'artifact_id') is distinct from (new.anchor ->> 'artifact_id')
      or old.artifact_id is distinct from new.artifact_id
      or old.issue_key is distinct from new.issue_key) then
    if old.block_artifact_id is null and old_anchored is null and old.artifact_id is null then
      perform question_owner_bump(old.issue_key, null);
    end if;
    if new.block_artifact_id is null and new_anchored is null and new.artifact_id is null then
      perform question_owner_bump(new.issue_key, null);
    end if;
  end if;
  return null;
end $$;

-- comments: the owner each side of a change of the reply chain names, and the owner of a comment
-- removed. A new comment changes no existing source's scope, and a delete mark is an update of its
-- body and deleted_at, which no map read reads.
create function comments_question_revisions() returns trigger language plpgsql as $$
begin
  perform question_owner_bump(old.issue_key, old.artifact_id);
  if tg_op = 'UPDATE' then
    perform question_owner_bump(new.issue_key, new.artifact_id);
  end if;
  return null;
end $$;

-- document_blocks: the document of a block row that holds a stored address, which the copy
-- statement joins to a copy tuple whatever the row's type. A block index pass writes many rows of
-- one document in one transaction, which the once-per-transaction probe makes one bump of it.
create function document_blocks_question_revisions() returns trigger language plpgsql as $$
begin
  if tg_op <> 'INSERT' then
    perform question_document_bump(old.artifact_id);
  end if;
  if tg_op <> 'DELETE' then
    perform question_document_bump(new.artifact_id);
  end if;
  return null;
end $$;

-- graph_nodes: a node reserved for its author (or no longer reserved) changes what a reader may
-- see of the thing the node stands for, so the keys of that thing move. An artifact node is the
-- document whose ref_key is the node's id, read through artifacts_ref_key_key. An ask node is the
-- ask's documents and its owner, read by the ask's id through asks_id_text, so that a map of
-- another owner that copies the ask, whose tag names the ask's document, moves too. A comment or
-- message node is that row's owner, read through comments_id_text or messages_id_text. Each read
-- is one probe of a unique key, for each of the node's at most two sides (a primary-key update
-- names two), and each side bumps at most four keys. The ask's anchor is read as
-- store.CastableUUID reads it. A node whose row is not there yet moves nothing here: the ask's own
-- insert moves its documents, and a new source changes no tag that has read it.
create function graph_nodes_question_revisions() returns trigger language plpgsql as $$
declare
  kinds text[];
  ids text[];
  side integer;
  held record;
  anchored uuid;
begin
  if tg_op = 'INSERT' then
    kinds := array[new.kind];
    ids := array[new.id];
  elsif tg_op = 'DELETE' then
    kinds := array[old.kind];
    ids := array[old.id];
  elsif old.kind = new.kind and old.id = new.id then
    kinds := array[new.kind];
    ids := array[new.id];
  else
    kinds := array[old.kind, new.kind];
    ids := array[old.id, new.id];
  end if;
  for side in 1 .. array_length(kinds, 1) loop
    if kinds[side] = 'artifact' then
      for held in select a.id from artifacts a where a.ref_key = ids[side] loop
        perform question_document_bump(held.id);
      end loop;
    elsif kinds[side] = 'ask' then
      for held in select k.issue_key, k.artifact_id, k.block_artifact_id, k.anchor ->> 'artifact_id' as anchor_artifact from asks k where k.id::text = ids[side] loop
        anchored := case when pg_input_is_valid(held.anchor_artifact, 'uuid') then held.anchor_artifact::uuid end;
        perform question_document_bump(held.block_artifact_id);
        perform question_document_bump(anchored);
        perform question_document_bump(held.artifact_id);
        perform question_owner_bump(held.issue_key, held.artifact_id);
      end loop;
    elsif kinds[side] = 'comment' then
      for held in select c.issue_key, c.artifact_id from comments c where c.id::text = ids[side] loop
        perform question_owner_bump(held.issue_key, held.artifact_id);
      end loop;
    elsif kinds[side] = 'message' then
      for held in select m.issue_key from messages m where m.id::text = ids[side] loop
        perform question_owner_bump(held.issue_key, null);
      end loop;
    end if;
  end loop;
  return null;
end $$;

-- graph_tuples: a copy tuple moves the copying document, found through the document_blocks rows
-- that hold the tuple's from node, which is the join the map's copy statement makes, so a document
-- whose stored block address no longer begins with its current ref_key (a raw rename) is found as
-- the map finds it. The copied ask's document and owner do not move: the source's map reads no copy
-- tuple of another document.
create function graph_tuples_question_revisions() returns trigger language plpgsql as $$
declare
  held record;
begin
  if tg_op <> 'INSERT' then
    for held in select b.artifact_id from document_blocks b where b.node_kind = old.from_kind and b.node_address = old.from_id loop
      perform question_document_bump(held.artifact_id);
    end loop;
  end if;
  if tg_op = 'INSERT' or (tg_op = 'UPDATE' and (old.from_kind is distinct from new.from_kind or old.from_id is distinct from new.from_id)) then
    for held in select b.artifact_id from document_blocks b where b.node_kind = new.from_kind and b.node_address = new.from_id loop
      perform question_document_bump(held.artifact_id);
    end loop;
  end if;
  return null;
end $$;

-- messages: the owner each side of a move between issues names, and the owner of a message
-- removed. A message with no issue (a direct message) has no scope.
create function messages_question_revisions() returns trigger language plpgsql as $$
begin
  perform question_owner_bump(old.issue_key, null);
  if tg_op = 'UPDATE' then
    perform question_owner_bump(new.issue_key, null);
  end if;
  return null;
end $$;

-- project_access: the project of a row listed, unlisted or moved.
create function project_access_question_revisions() returns trigger language plpgsql as $$
begin
  if tg_op <> 'INSERT' then
    perform question_project_bump(old.project_key);
  end if;
  if tg_op <> 'DELETE' then
    perform question_project_bump(new.project_key);
  end if;
  return null;
end $$;

-- projects: the project, where its owner or its visibility, the access its record holds, changes.
create function projects_question_revisions() returns trigger language plpgsql as $$
begin
  perform question_project_bump(old.key);
  perform question_project_bump(new.key);
  return null;
end $$;

-- The triggers, in the alphabetical order of their tables. Each table's insert and delete share a
-- trigger where neither needs a WHEN clause naming the row it is handed, and a table whose insert
-- and delete each test their own row has one trigger for each.
create trigger artifact_versions_question_revisions_written after insert or delete on artifact_versions
  for each row execute function artifact_versions_question_revisions();
create trigger artifact_versions_question_revisions_changed after update of artifact_id, number, markdown on artifact_versions
  for each row when (old.artifact_id is distinct from new.artifact_id or old.number is distinct from new.number or old.markdown is distinct from new.markdown)
  execute function artifact_versions_question_revisions();

create trigger artifacts_question_revisions_inserted after insert on artifacts
  for each row when (new.is_primary)
  execute function artifacts_question_revisions();
create trigger artifacts_question_revisions_changed after update on artifacts
  for each row when (old.project_key is distinct from new.project_key or old.slug is distinct from new.slug or old.ref_key is distinct from new.ref_key
    or old.issue_key is distinct from new.issue_key or old.is_primary is distinct from new.is_primary)
  execute function artifacts_question_revisions();
create trigger artifacts_question_revisions_deleted after delete on artifacts
  for each row execute function artifacts_question_revisions();

create trigger asks_question_revisions_written after insert or delete on asks
  for each row execute function asks_question_revisions();
create trigger asks_question_revisions_changed after update of block_artifact_id, block_id, issue_key, artifact_id, anchor, state, question on asks
  for each row when (old.block_artifact_id is distinct from new.block_artifact_id or old.block_id is distinct from new.block_id
    or old.issue_key is distinct from new.issue_key or old.artifact_id is distinct from new.artifact_id
    or (old.anchor ->> 'artifact_id') is distinct from (new.anchor ->> 'artifact_id')
    or old.state is distinct from new.state or old.question is distinct from new.question)
  execute function asks_question_revisions();

create trigger comments_question_revisions_changed after update on comments
  for each row when (old.reply_to is distinct from new.reply_to or old.ask_id is distinct from new.ask_id
    or old.artifact_id is distinct from new.artifact_id or (old.anchor ->> 'artifact_id') is distinct from (new.anchor ->> 'artifact_id')
    or old.issue_key is distinct from new.issue_key)
  execute function comments_question_revisions();
create trigger comments_question_revisions_deleted after delete on comments
  for each row execute function comments_question_revisions();

create trigger document_blocks_question_revisions_inserted after insert on document_blocks
  for each row when (new.node_address is not null)
  execute function document_blocks_question_revisions();
create trigger document_blocks_question_revisions_changed after update on document_blocks
  for each row when ((old.artifact_id is distinct from new.artifact_id or old.block_id is distinct from new.block_id
      or old.node_kind is distinct from new.node_kind or old.node_address is distinct from new.node_address)
    and (old.node_address is not null or new.node_address is not null))
  execute function document_blocks_question_revisions();
create trigger document_blocks_question_revisions_deleted after delete on document_blocks
  for each row when (old.node_address is not null)
  execute function document_blocks_question_revisions();

create trigger graph_nodes_question_revisions_inserted after insert on graph_nodes
  for each row when (new.visibility = 'author' and new.kind = any (array['artifact', 'ask', 'comment', 'message']))
  execute function graph_nodes_question_revisions();
create trigger graph_nodes_question_revisions_changed after update on graph_nodes
  for each row when ((old.visibility is distinct from new.visibility
      or (old.made_by is distinct from new.made_by and (old.visibility = 'author' or new.visibility = 'author')))
    and (old.kind = any (array['artifact', 'ask', 'comment', 'message']) or new.kind = any (array['artifact', 'ask', 'comment', 'message'])))
  execute function graph_nodes_question_revisions();
create trigger graph_nodes_question_revisions_deleted after delete on graph_nodes
  for each row when (old.visibility = 'author' and old.kind = any (array['artifact', 'ask', 'comment', 'message']))
  execute function graph_nodes_question_revisions();

create trigger graph_tuples_question_revisions_inserted after insert on graph_tuples
  for each row when (new.kind = 'copied_from' and new.to_kind = 'ask')
  execute function graph_tuples_question_revisions();
create trigger graph_tuples_question_revisions_changed after update on graph_tuples
  for each row when ((old.kind = 'copied_from' and old.to_kind = 'ask') or (new.kind = 'copied_from' and new.to_kind = 'ask'))
  execute function graph_tuples_question_revisions();
create trigger graph_tuples_question_revisions_deleted after delete on graph_tuples
  for each row when (old.kind = 'copied_from' and old.to_kind = 'ask')
  execute function graph_tuples_question_revisions();

create trigger messages_question_revisions_changed after update on messages
  for each row when (old.issue_key is distinct from new.issue_key)
  execute function messages_question_revisions();
create trigger messages_question_revisions_deleted after delete on messages
  for each row execute function messages_question_revisions();

create trigger project_access_question_revisions_written after insert or delete on project_access
  for each row execute function project_access_question_revisions();
create trigger project_access_question_revisions_changed after update on project_access
  for each row when (old.project_key is distinct from new.project_key or old.principal_kind is distinct from new.principal_kind
    or old.principal is distinct from new.principal)
  execute function project_access_question_revisions();

create trigger projects_question_revisions_changed after update on projects
  for each row when (old.owner is distinct from new.owner or old.visibility is distinct from new.visibility)
  execute function projects_question_revisions();
