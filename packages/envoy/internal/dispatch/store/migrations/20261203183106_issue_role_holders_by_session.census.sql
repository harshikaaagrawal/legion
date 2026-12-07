-- 20261203183106 creates issue_role_session_holders, which holds no row at this schema and which
-- the migration fills from issue_role_holders, which it only reads, and adds a function and a
-- trigger, which are catalogue writes: nothing is refused or rewritten. It cannot name the table,
-- the function or the trigger, which do not exist when the census is taken.
select 0;
