-- 20261130181700 adds a nullable column to artifact_reviews, carries_version, with no default and
-- no check, then a default that only a later insert writes, a `not valid` check, three functions
-- and an insert trigger, and fills nothing: every existing row reads null, so it refuses no row
-- and rewrites none.
select 0;
