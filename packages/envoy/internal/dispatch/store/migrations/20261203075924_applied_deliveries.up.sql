-- 20261203075924_applied_deliveries.up.sql
--
-- Which effects of which GitHub delivery the delivery intake applied, so a delivery seen again, a
-- NATS redelivery after a handler error or one Dispatch's redelivery sweep asked GitHub for, writes
-- no effect twice:
--
--   applied_deliveries one row per (delivery_id, effect): delivery_id is GitHub's delivery id, the
--                      envelope's SourceEventID, and effect names one write the delivery made, such
--                      as its pull request row or its run (delivery.appliedOnce). The row is
--                      written in the transaction of the effect, so a failed apply leaves none and
--                      its redelivery applies the effect again. applied_at is when; the reconcile
--                      pass deletes the rows older than 7 days, more than twice the 3 days of
--                      deliveries the redelivery sweep asks GitHub for.
--
-- The table is new and holds no row; the index serves the prune. The release before this one
-- neither reads nor writes it, so a delivery it applies and this release then sees again writes
-- its effects again, once. The census answers 0.
--
-- The way back is an image rollback alone. By hand, with no process of this release serving:
--
-- drop table applied_deliveries;
-- delete from schema_migrations where version = 20261203075924;
create table applied_deliveries (
    delivery_id text not null,
    effect text not null,
    applied_at timestamptz not null default now(),
    primary key (delivery_id, effect)
);
create index applied_deliveries_applied_at on applied_deliveries (applied_at);
