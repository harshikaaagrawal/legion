-- Persist the cursor event's created_at beside its id so every process of a build can detect
-- an event log reset and refilled past that id (docs.startAgainIfTheEventLogWasReset).
-- ADD COLUMN takes ACCESS EXCLUSIVE under the runner's bounded lock wait. With a nullable
-- timestamptz, no default and no constraint, this is catalog-only and rewrites no row.
-- Existing rows read null; a tick bootstraps their timestamp under its events ACCESS SHARE lock,
-- without treating null alone as a reset. Until then only a lower log top proves a reset.
-- Old binaries name their prior columns on inserts and updates and ignore event_at. Each deployed
-- commit writes its own cursor row, so it does not change the new build's evidence during a roll.
-- An image rollback leaves this additive column in place; no down migration is needed.
alter table block_index_event_cursors add column event_at timestamptz;
