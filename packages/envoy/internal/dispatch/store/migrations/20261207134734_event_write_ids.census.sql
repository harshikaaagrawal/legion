-- 20261207134734 creates event_write_ids, which holds no row at this schema, and writes no row of
-- any other table: its foreign key to events is checked on no row, since the table is empty, so
-- nothing is refused or rewritten. It cannot name the table, which does not exist when the census
-- is taken.
select 0;
