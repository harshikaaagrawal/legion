-- 20261207052802_status_write_ids.up.sql — the identity of each status write that starts an
-- issue's next change, which the daemon keeps before it sends the write.
--
-- status_write_ids is record.StatusWriteID: one row for each outbox status row of the kind
-- next-change-todo, the todo StartNextChange queues when an after-merge check of a merged issue
-- fails. write_id is the UUID the outbox makes the first time the row sends and sends again at
-- every later attempt of the row. Dispatch stores it on the write's own status event (write_id),
-- and the consumer matches that event by it, so it records the event with no move however far the
-- record moved on before the event came back. The outbox commits the identity before each
-- request, and only while the row's lease holds (record.Store.PutStatusWriteAttempt), so the
-- consumer never meets the event of a write whose identity is not kept. read_seq is the sequence
-- of the row's newest attempt, the expected_sequence of its newest request; matched_seq is the
-- sequence of the write's event once the consumer met it, null until then, and always above
-- read_seq, since the write's events commit behind the fence at read_seq; key_round counts the
-- refusals that wrote nothing and are not permanent, so a retry after one goes under a new
-- idempotency key. outbox_row names the row with no foreign key: a finished, refused or dropped
-- row leaves its identity, so a request that can still commit keeps its attribution. An identity
-- goes with its issue (on delete cascade), and otherwise only the sweep deletes it
-- (record.Store.SweepStatusWrites): once its row is gone and its issue's record passed read_seq.
-- The index serves the reads of one issue's identities by sequence
-- (record.Store.OpenStatusWrites).
--
-- The release before this one neither reads nor writes status_write_ids, so a rollback leaves the
-- table, its rows and this migration's schema_version row standing, as the index of
-- 20261205224500_pod_releases_issue_suspending stands, and the roll forward finds the migration
-- recorded and applies nothing; an identity the rollback leaves is swept after the roll forward.
-- That release refuses a status row of a kind it does not know (record.validateOutboxPayload,
-- record.StatusRowKinds), and a status row that cannot run holds every later write of its issue
-- (the header of 20261102003600_status_rows_carry_their_kind). So the way back gives each queued
-- row of the kind next-change-todo the kind ordinary, the kind that release queues for the same
-- write. The payload carries no other new member, so that release then decodes the row and writes
-- its todo as it writes its own, and the write's event takes that release's path.
--
-- Daemons of several projects can share the database, and each runs only its own project's rows
-- (split_part(issue, '-', 1)), so one project can roll back while another stays on this release:
-- the statement names the project, <PROJECT>, which the operator replaces with its key, and runs
-- with that project's daemon stopped, before its earlier image is pinned. The way back is the last
-- paragraph of this header (migrations.WayBack). docs/rollbacks/20261207052802_status_write_ids.md
-- carries the same block under "Rolling back the release that keeps the identities of a next
-- change's writes", as the step an operator runs. internal/textcheck's
-- TestTheStatusWriteIDsWayBackIsOneTextInTheHeaderAndTheRollbackFile holds the two to one text,
-- and internal/store's TestTheStatusWriteIDsMigrationAndItsWayBack runs this one. It runs again
-- with no error.
--
-- update outbox set payload = jsonb_set(payload, '{kind}', '"ordinary"')
-- where kind = 'dispatch_status' and payload->>'kind' = 'next-change-todo'
--   and split_part(issue, '-', 1) = '<PROJECT>';
create table status_write_ids (
  write_id uuid primary key,
  issue text not null references issues (key) on delete cascade,
  outbox_row bigint not null unique,
  read_seq bigint not null check (read_seq >= 0),
  matched_seq bigint check (matched_seq > read_seq),
  key_round integer not null default 0 check (key_round >= 0),
  created_at timestamptz not null default now()
);
create index status_write_ids_issue on status_write_ids (issue, read_seq);
