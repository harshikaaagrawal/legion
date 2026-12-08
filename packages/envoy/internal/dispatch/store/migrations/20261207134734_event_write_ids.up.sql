-- 20261207134734_event_write_ids.up.sql
--
-- One row for each UUID a marked status write (POST /api/v2/issues/{key}/status-writes) stored on
-- its issue event, so Dispatch stores a given UUID on at most one event:
--   write_id   the UUID the write's caller sent, which the event's payload carries as write_id.
--   event_id   the issue.updated, or the issue.closed of a close, that carries it.
--   issue_key  the issue that event belongs to.
--   created_at when the row was written.
-- The route's write core (api's writeIssue) inserts the row in the transaction that appends the
-- event, right after the event's insert, and takes the event's id from the events id sequence's
-- currval (store.LatestEventID). A second write that names a UUID a row holds, on the same issue
-- or on any other, fails on the primary key, event_write_ids_pkey: the route answers it
-- 409 WRITE_ID_TAKEN, and its transaction rolls back, so it writes no event. Of two such writes at
-- once, the second waits on the first's row and fails once the first commits.
--
-- The rule is a table of its own, not a unique index on the payload's write_id in events:
-- events is past pgmigrate.CensusTableLimit, and a unique index on it can be built neither in the
-- runner's transaction, which the census refuses for the table's size, nor concurrently, which
-- pgmigrate.Load refuses for a unique index (internal/dispatch/store/README.md). This table is new
-- and empty, so its own keys cost nothing to build.
--
-- event_id references events(id) with on delete cascade, as project_access_changes' does
-- (20261116085957), so a delete of events takes the rows with it, and a reset that empties events
-- with the tables its foreign keys reach (`truncate events ... cascade`, or the closure of
-- packages/dispatch/e2e/seed.ts) empties this one too. event_id is unique, since an event carries
-- one write_id, and its index serves the cascade. issue_key has no foreign key of its own: the
-- event it names references the issue already.
--
-- A new table: nothing existing is read or rewritten, and the release before this one neither
-- reads nor writes it, so it rolls beside this one (cmd/dispatch/README.md, "Database
-- migrations"). The foreign key takes SHARE ROW EXCLUSIVE on events for its catalog write, so a
-- write of events waits for that moment and a read does not. The census answers 0. Rolling back
-- past it is an image rollback alone: the table and its version row stay, and the release before
-- neither reads nor writes them. By hand, 20261207134734_event_write_ids.down.sql drops an empty
-- table and its version row, and refuses one that holds a row: the events that carry those UUIDs
-- stay, so an empty table would let a caller copy one of them onto a second event.
create table event_write_ids (
    write_id uuid primary key,
    event_id bigint not null unique references events(id) on delete cascade,
    issue_key text not null,
    created_at timestamptz not null default now()
);
