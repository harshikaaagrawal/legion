-- The nullable timestamptz has no default or constraint. Adding it changes only the catalog,
-- rewrites no row, and can refuse no existing value. The column does not exist at census time.
select 0
