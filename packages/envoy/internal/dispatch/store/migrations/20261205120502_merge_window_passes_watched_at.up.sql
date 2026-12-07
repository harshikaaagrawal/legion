-- When the merge window's evaluator began reading each repository: the first replica's first pass
-- of it creates the row with its own time, and no later write moves it. Every replica counts a
-- never-read repository's 15 minutes (mergewindow.GitHubReadBound) from this one stored time, and
-- names it in the give-way's title, so two replicas post the same verdict. An existing row gets
-- the migration's time, which can only delay a give-way. Additive: the release before names its
-- columns of merge_window_passes and never reads this one, and now() is a stable default, which
-- Postgres stores once in the catalog, so the add rewrites no row.
alter table merge_window_passes add column watched_at timestamptz not null default now();
