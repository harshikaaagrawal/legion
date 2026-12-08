-- 20261119050002_writing_check_events_reader.up.sql — each writing check event names its reader.
--
-- `reader` is the login of the person the text reaches, and null where a row has no
-- person as its reader. At this head, Dispatch writes only `rewrite_requested` rows (Rewrite),
-- with the requesting person's login in `reader`.
--
-- The outcome check adds `exempt_no_reader`, reserved for writes with no person as their reader.
-- The outcome check is dropped and added again in one statement, so no moment passes with the
-- column unchecked, and the new check admits everything the old one did. Widening it is safe
-- beside the release before this one, which writes only outcomes the wider check admits and reads
-- the column without asking what values it may hold.
--
-- The column is a plain nullable add with no default, a catalog change that rewrites no row. The
-- check is added `not valid`, the rule for a constraint a migration adds to a table that may
-- already hold rows (packages/envoy/cmd/dispatch/README.md, "Database migrations"): the statement
-- takes ACCESS EXCLUSIVE on writing_check_events for the catalog write alone and scans no stored
-- row. Every stored row satisfies it, since the check it replaces is narrower, and every row
-- written after it is checked. No row is backfilled: a row written before this migration recorded
-- no reader, and its null says so. Its identifier is a UTC timestamp; `migrationid` requires such
-- a timestamp, not an order:
-- migrations main took since sort after it, and the runner applies every version
-- schema_migrations does not record, so a database that ran those first applies this one at its
-- next boot (internal/dispatch/store/migrate_out_of_order_test.go).
alter table writing_check_events
  add column reader text,
  drop constraint writing_check_events_outcome_check,
  add constraint writing_check_events_outcome_check check (outcome in (
    'findings', 'exempt_person', 'exempt_daemon', 'exempt_system', 'exempt_unread_upload',
    'exempt_generated', 'exempt_person_typed', 'exempt_no_reader', 'clean', 'held', 'passed',
    'edited', 'posted_as_written', 'rewrite_posted', 'posted_unreviewed', 'reviewed_after',
    'rewrite_requested'
  )) not valid;
