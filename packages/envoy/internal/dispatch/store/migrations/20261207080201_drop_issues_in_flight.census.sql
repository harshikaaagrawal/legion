-- One concurrent drop of one index: it reads no row of issues, refuses none and rewrites none.
-- The census report still names issues, the table behind the index, so a deployment sees who
-- holds a lock on it.
select 0;
