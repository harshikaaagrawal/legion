-- 20261203165027 creates, or replaces with the same definition, the question map's one revision
-- trigger on projects: it reads no stored row, refuses none and rewrites none, and the trigger runs
-- only on later writes, so the census counts nothing.
select 0;
