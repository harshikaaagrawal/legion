-- 20261203074732 adds three nullable columns to deploys, whose checks pass on the null every row
-- holds, and a unique index over the rows that name a generation, which no row does: it refuses no
-- row and rewrites none.
select 0;
