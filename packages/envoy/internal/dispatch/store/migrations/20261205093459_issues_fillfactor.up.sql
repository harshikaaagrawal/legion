-- 20261205093459_issues_fillfactor.up.sql
-- Reserve heap space for same-page updates without rewriting existing pages.
alter table public.issues set (fillfactor = 80);
