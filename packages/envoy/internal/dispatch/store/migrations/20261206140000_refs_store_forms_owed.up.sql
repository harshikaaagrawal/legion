-- 20261206140000_refs_store_forms_owed.up.sql
-- The queue of text owed an index with the reference forms this release adds for a node the store
-- names by its own id: `dispatch://lens/<uuid>`, `dispatch://risk/<uuid>`,
-- `dispatch://constraint/<uuid>`, `dispatch://interaction/<uuid>`, `dispatch://lens_kind/<slug>`
-- and a lens's finding, `dispatch://lens/<uuid>#b-<id>`. The release before reads none of them, so
-- its index of a text that holds them deletes their edges: its block pass deletes every block edge
-- of the text that is not one of its own pairs, whatever its kind.
--
-- A queue of its own rather than a row of 20261117025900's refs_forms_owed or of 20261126040000's
-- refs_decisions_forms_owed, which that release drains and clears too. That delete owes
-- refs_forms_owed the text (20261117025906-20261117025910), and the release before settles that
-- row as soon as it has indexed the text itself, in the transaction that deleted the edges;
-- 20261126040100's trigger relays the row its settle deletes into refs_decisions_forms_owed, and
-- it clears that row in the statement after its settle. So neither table keeps a row for a build
-- that reads these forms to find. 20261206140100's trigger relays each row a delete from
-- refs_forms_owed removes into this table too, which the release before neither reads nor writes,
-- and this release deletes the row a settle of its own relays in a statement after the delete, in
-- every transaction that indexed the source's whole text (refs.queueSettleSourceOwed). So a row
-- stays owed until a build that reads these forms has indexed that text itself, and only a settle
-- by a build that does not clear this table leaves a source owed in it.
--
-- No `scope` kind, as refs_forms_owed has none: these forms change no `#id`.
--
-- Its own migration: it creates a table and its index and takes no existing table's lock, and the
-- migration after it holds one table's own (20261117025900's precedent).
-- kept for one release: store-forms-ref-repair
create table refs_store_forms_owed (
  kind text not null check (kind in ('comment', 'ask', 'message', 'artifact')),
  id uuid not null,
  enqueued_at timestamptz not null default now(),
  primary key (kind, id)
);
-- The index the drain reads through, on the whole order it reads in (refs.ListOwedAfter, `order
-- by enqueued_at, kind, id limit $1`), as refs_decisions_forms_owed_enqueued is made: a pass sorts
-- nothing, and the read past a cursor bounds the index scan with the cursor on all three columns.
create index refs_store_forms_owed_enqueued on refs_store_forms_owed (enqueued_at, kind, id);
