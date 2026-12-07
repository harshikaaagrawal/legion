-- 20261201154351_admission_rank.up.sql — the last Dispatch rank decision for each project's line.
--
-- A project starts with no row. The decision is null before the first read, and stays when a
-- later read fails. Unread records why the line cannot use a decision and when that wait began.
--
-- There is no down file: migrations are forward-only. An older daemon does not use this table.
create table admission_rank (
    project text primary key,
    decision jsonb,
    unread jsonb,
    updated_at timestamptz not null default now()
);
