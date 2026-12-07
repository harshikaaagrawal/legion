-- 20261202072449_search_text_versions_spec.up.sql
--
-- An issue version of the keyword table (search_text_versions, migration
-- 20261120021308) stores its spec's vector once. An issue version's vector is its key and title at
-- weight A and the text of its spec version at weight C, and the spec version's own vector is
-- already stored in artifact_versions.search, the row its spec_artifact_id and spec_version name
-- (av below). The keyword fill (internal/dispatch/textversions) writes every new issue version
-- whole and marks none, so an issue's latest version is always whole and unmarked. The fill's
-- background pass narrows each issue version that a later version of the same issue has replaced:
-- where the row's whole vector equals ts_filter(search, '{a}') || setweight(av.search, 'C') byte for
-- byte, it stores ts_filter(search, '{a}') || strip(av.search) in its place (the key and the title
-- with their positions, and the spec's lexemes without positions, which the GIN index still holds)
-- and marks the row 'version'; any other replaced issue version it marks 'row' and leaves whole.
-- store.TextVersions.SQL() gives a 'version' row's whole vector back as its search column,
-- ts_filter(search, '{a}') || setweight(av.search, 'C'), the value the pass proved equal, and the
-- stored vector as its match_search column.
--
-- So 20261120021308's "A row is never updated" now holds of that relation and not of the rows: the
-- pass updates a replaced issue version once, when it narrows it. Its "a version of an unchanged
-- item equals that column" still holds of the rows, since an unchanged item's version is its latest,
-- which the pass never narrows; a narrowed row's search equals no item's column. An issue's spec
-- version cannot go from under a 'version' row: a primary document keeps is_primary for good and
-- cannot be removed. A version's stored vector changes where its markdown is updated, which the
-- trigger artifact_versions_search follows, or where the vector is written past that trigger.
--
-- search_text_versions_spec holds one row for each issue version the pass examined:
--
--   id                 the issue's key, as the version's row of search_text_versions holds it.
--   event_seq          the version's event_seq: with id, it names that row, whose kind is 'issue'.
--   spec_vector        'version' for a row whose search holds ts_filter(whole, '{a}') ||
--                      strip(av.search) in place of its whole vector, or 'row' for one the pass
--                      left whole: its vector does not recompose, or its version names no spec
--                      version or one with no markdown. The check below holds it to those two.
--   spec_vector_bytes  for a 'version' row, the bytes of the av.search it was compared with
--                      (pg_column_size, which reads the TOAST pointer and no TOAST value), which
--                      a later sweep reads again to name a row whose spec vector changed or went.
--                      Only a 'version' row names a vector, so only its value is read.
--   fill_token         the token of the fill's cursor row the pass wrote the mark under
--                      (search_text_versions_fill.token, below).
--
-- The table carries no foreign key, as the keyword table carries none (20261120021308): a mark
-- names a version that is history, and search_text_versions holds rows.
--
-- search_text_versions_fill (20261120021308) gains token, which each new cursor row takes from the
-- column's default, gen_random_uuid(): the row a fill writes where it finds none and the row it
-- writes again where it finds the log reset, that of the release before this one included, whose
-- insert names its columns (id, event_id, holder, rules) and not token. That release's fill knows
-- no mark: where it finds the log reset it deletes the rows of search_text_versions and the cursor
-- row, writes the cursor row again and fills the table again, and leaves each mark, keyed by a row
-- of the table it emptied. The table it fills holds whole rows, and one under such a key may not
-- recompose from its spec version, so a 'version' mark beside it would give a search that is no
-- vector of its row, and a restore would write that vector into it. A mark counts only while its
-- fill_token is the cursor row's token: store.TextVersions.SQL() reads a row whose mark carries
-- another token as an unmarked one, the restore (envoy-dispatch keyword-versions-restore) deletes
-- such a mark, writes no row and counts it, and the first batches of each first sweep of the pass
-- delete such marks, a bounded number a batch, before any batch marks a row. A reset of this
-- release's fill deletes every mark itself.
--
-- A search at a past time matches match_search through the GIN index by the query's words alone
-- (api/search_as_of.go, searchAsOfQueryWords): the query's querytree with each phrase operator
-- made &, which holds lexemes, & and | and no negation. A narrowed row's stored vector holds the
-- same lexemes as its whole vector, so it answers the words alone as its whole vector does. The
-- search keeps and ranks the rows whose whole vector, search, matches the query. It tests a query
-- whose querytree is T, which holds no part the index can answer, on search alone.
--
-- server_processes (migration 0135) gains keyword_spec_vectors: 1 for a process whose build reads
-- a narrowed row whole, through store.TextVersions.SQL() (processes.KeywordSpecVectors), and 0,
-- the default, for a row of a build before this one, which reads search_text_versions.search as
-- each version's whole vector. The pass narrows nothing while a row at 0 is in the fleet
-- (processes.EarlierKeywordSpecVectors): such a build would rank a narrowed row's spec words at 0
-- and miss its phrases.
--
-- The release before this one names neither the new table nor the two columns: its insert into
-- server_processes names its columns and not keyword_spec_vectors, so its row reads 0, and its
-- insert into search_text_versions_fill names its columns and not token, so its row takes a new
-- token. No statement here names search_text_versions, over 1 GiB in production, whose shape and
-- rows stay as they are. The new table holds no row, and keyword_spec_vectors's default is a
-- constant, which rewrites no row of server_processes, a table of a few rows that takes ACCESS
-- EXCLUSIVE for the catalog write until the migration commits. token's default is volatile, so
-- PostgreSQL rewrites search_text_versions_fill, which holds the cursor row or none, to give that
-- row its token: a rewrite of one row at most, under ACCESS EXCLUSIVE until the migration commits,
-- so a batch of the fill (which waits 5 s at most for its lock) and a read of the cursor row wait
-- for the migration's last statements and no longer. No value a row holds is refused or changed,
-- and the census answers 0. The identifier is the UTC moment this file was created, as every
-- migration past the numbered series is named.
create table search_text_versions_spec (
    id text not null,
    event_seq integer not null,
    spec_vector text not null check (spec_vector in ('row', 'version')),
    spec_vector_bytes integer,
    fill_token uuid not null,
    primary key (id, event_seq)
);

alter table search_text_versions_fill
  add column token uuid not null default gen_random_uuid();

alter table server_processes
  add column keyword_spec_vectors integer not null default 0;
