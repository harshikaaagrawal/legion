-- 20261203074732_deploy_generation.up.sql
--
-- What a deploy's sender may give of a roll beside its commit, each null where it gave none:
--
--   deploys.generation the roll's number, 1 or more, which the deploy path orders its applies by. A
--                      deploy that names one is keyed by (repo, program, generation): the same
--                      generation again records nothing, and a new one records a new deploy
--                      whatever its commit (delivery.RecordDeploy).
--   deploys.image_digest
--                      the deployed image's digest, sha256: and 64 lower-case hexadecimal characters.
--   deploys.config_fingerprint
--                      a fingerprint of the deployed configuration, 1 to 128 characters.
--   deploys_generation one row per (repo, program, generation), for the rows that name one.
--
-- A nullable column with no default writes the catalog alone and rewrites no row; each ALTER holds
-- ACCESS EXCLUSIVE on deploys for that write, and the index holds SHARE on it while it reads the
-- table, which holds one row per deploy and no generation yet. The release before this one names
-- its columns in each insert and reads none of these. The census answers 0.
--
-- The way back is an image rollback alone. By hand, with no process of this release serving:
--
-- drop index deploys_generation;
-- alter table deploys drop column config_fingerprint, drop column image_digest, drop column generation;
-- delete from schema_migrations where version = 20261203074732;
alter table deploys add column generation bigint check (generation >= 1);
alter table deploys add column image_digest text check (image_digest ~ '^sha256:[0-9a-f]{64}$');
alter table deploys add column config_fingerprint text check (char_length(config_fingerprint) between 1 and 128);
create unique index deploys_generation on deploys (repo, program, generation) where generation is not null;
