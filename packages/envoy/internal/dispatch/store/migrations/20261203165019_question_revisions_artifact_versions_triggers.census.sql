-- 20261203165019 creates, or replaces with the same definition, the question map's two revision
-- triggers on artifact_versions: it reads no stored row, refuses none and rewrites none, and the
-- triggers run only on later writes, so the census counts nothing.
select 0;
