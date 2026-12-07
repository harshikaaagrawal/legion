-- 20261206082611_message_send_request_keys_carry.up.sql: message_send_request_keys, and the keys
-- of messages.send_request_key carried into it, for a database that ran the first text of
-- 20261204090404 (releases legion-envoy-v35.126.1 to v35.127.x, none of them production). There
-- that version is recorded, and its replaces line accepts the row, so its new text never runs:
-- the table is missing, and every key stored before this migration runs is in the old column. A
-- Send that the release before stores while this release rolls keeps its key only in the old
-- column, which no build of this release reads; no production database ran that column.
--
-- The table is 20261204090404's, byte for byte apart from `if not exists`, so on every other
-- database, production and a new one, where 20261204090404 created it, the create does nothing.
--
-- The copy is one inline statement. It names no send_request_key column of messages, which a new
-- database and production do not have, so it reads the old column, where one exists, through the
-- row as jsonb. Its gate asks one row of messages whether it has that key, in a scalar subquery
-- that names no column of the outer row, so Postgres plans it once, as an InitPlan, and makes it
-- the One-Time Filter of a Result node above the scan of messages. Where messages has no
-- send_request_key column the gate is false and the scan of messages is never executed: the
-- statement reads one row of messages. Where messages is empty the gate is null and nothing is
-- inserted, which is right: there is no key to copy. Measured with EXPLAIN ANALYZE on PostgreSQL
-- 18.6, over 200 rows without the column: "One-Time Filter: (InitPlan 1).col1" and "Seq Scan on
-- messages m (never executed)"; with the column and 50 of the 200 rows keyed, "Tuples Inserted:
-- 50".
--
-- The gate names no relation of pg_catalog, as a read of pg_attribute would. After a statement
-- that names one, the pre-deploy census can no longer see whether the release creates an event
-- trigger, so it takes every table-size exemption, a concurrent index build's among them, from
-- every later pending migration of the release (pgmigrate's takesLaterExemptions): a later
-- concurrent index build on a table above the limit would be refused, and the deploy would stop
-- on it.
--
-- The statement reads messages with a reader's ACCESS SHARE only, which waits on no read or write
-- of the release that still serves, and writes only the new table; a row the table already holds
-- is kept (`on conflict do nothing`). It is no `do` block because the pre-deploy census refuses
-- one: it cannot read which relations a `do` block locks.
--
-- The old column stays: no build of this release reads or writes it, and dropping it would take
-- ACCESS EXCLUSIVE on messages.
create table if not exists message_send_request_keys (
  message_id uuid primary key,
  send_request_key text not null
);

insert into message_send_request_keys (message_id, send_request_key)
select m.id, to_jsonb(m)->>'send_request_key'
from messages m
where (select to_jsonb(x) ? 'send_request_key' from messages x limit 1)
  and to_jsonb(m)->>'send_request_key' is not null
on conflict (message_id) do nothing;
