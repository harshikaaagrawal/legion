-- 20261202072449 creates search_text_versions_spec, which holds no row at this schema, adds one
-- column with a constant default to server_processes, and adds token, with the volatile default
-- gen_random_uuid(), to search_text_versions_fill, which holds the keyword fill's one cursor row
-- or none: PostgreSQL rewrites that row to give it a token, and no value it holds changes. No
-- statement names search_text_versions, and no row is refused or has a value changed. It cannot
-- name the new table, which does not exist when the census is taken.
select 0;
