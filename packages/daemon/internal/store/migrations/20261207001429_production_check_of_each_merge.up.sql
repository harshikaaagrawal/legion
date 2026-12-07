-- Keep a production check for each merge. The issue and the time the check opened identify
-- the check. The task is empty on existing rows. The done-by-checks migration owns generation.
-- Tie old bound rows to the check that stands at upgrade before a later merge can open another.
--
-- Stop every daemon on the database before rollback. Save the list from the first query.
-- After rollback, set each listed issue whose checks did not all pass to todo in Dispatch.
-- The previous release can see only the newest row of each issue.
--
-- begin;
-- select issue, generation, count(*) from production_checks group by issue, generation having count(*) > 1;
-- delete from production_checks old using production_checks newer
-- where old.issue = newer.issue and old.opened_at < newer.opened_at;
-- alter table production_checks drop constraint production_checks_pkey, add primary key (issue);
-- alter table production_checks drop column task;
-- delete from outbox b where b.kind = 'check_bound' and b.payload ? 'openedAt' and not exists (
--   select from production_checks c where c.issue = b.issue and c.opened_at = (b.payload->>'openedAt')::timestamptz
-- );
-- update outbox set payload = payload - 'openedAt' where kind = 'check_bound' and payload ? 'openedAt';
-- delete from schema_version where version = 20261207001429;
-- commit;

update outbox o set payload = o.payload || jsonb_build_object('openedAt', c.opened_at)
from production_checks c
where o.kind = 'check_bound' and o.issue = c.issue and not o.payload ? 'openedAt';

alter table production_checks
  drop constraint production_checks_pkey,
  add primary key (issue, opened_at),
  add column task text not null default '';
