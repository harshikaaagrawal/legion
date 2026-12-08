-- 20261207134734_event_write_ids.down.sql
--
-- The rollback an operator runs by hand, with no process of the release that carries
-- 20261207134734 serving: the release before it reads none of what this drops. A row of
-- event_write_ids is the record that an event carries its UUID, and the events that carry those
-- UUIDs stay in events, which this keeps. Without the record, a release that carries the migration
-- would take a write that copies such a UUID onto a second event. So while the table holds a row
-- this refuses, naming why, and changes nothing: rolling back past 20261207134734 is an image
-- rollback alone (cmd/dispatch/README.md). On an empty table it drops the table and deletes the
-- migration's version row, so the next boot of a release that carries it applies it again.
-- It is one statement, so the check, the drop and the delete are one transaction however it is
-- run, and a refusal leaves both the table and the version row; the lock keeps a row from landing
-- between the check and the drop. The drop also takes ACCESS EXCLUSIVE on events, which the
-- table's foreign key references, for the catalog write that removes the key.
do $$
declare
	writes bigint;
begin
	lock table event_write_ids in access exclusive mode;
	select count(*) into writes from event_write_ids;
	if writes > 0 then
		raise exception using
			errcode = 'object_not_in_prerequisite_state',
			message = format(
				'20261207134734_event_write_ids.down.sql refuses: event_write_ids holds %s '
				'UUID(s) of marked status writes, and the events that carry them stay in events, so '
				'dropping the table would let a release that carries 20261207134734 take a write that '
				'copies such a UUID onto a second event. Nothing was changed; roll back past '
				'20261207134734 with the image alone.',
				writes);
	end if;
	drop table event_write_ids;
	delete from schema_migrations where version = 20261207134734;
end $$;
