-- 20261203080541_pull_request_deploys.up.sql
--
-- The deploy that shipped each merged pull request: the first deploy of the pull request's
-- repository, recorded and deployed at or after the merge, whose commit holds its merge commit.
--
--   pull_request_deploys
--                      one row per pull request: repo, its owner/name in lower case, as deploys
--                      keys a repository, and number; merge_sha, the merge commit the reconcile's
--                      attribution step asked about; deploy_id, the first deploy, in order of
--                      deployed_at then id, whose commit holds it (commit_holds); attributed_at,
--                      when the step found it. Dispatch never updates or deletes a row: a later
--                      deploy, a rollback among them, changes no attribution
--                      (delivery.Reconcile.reconcileDeployAttribution). Every reader of a pull
--                      request's deploy reads this table: the delivery view, the measures, the
--                      waiting line and the issue.deployed event.
--   pull_request_deploys_deploy
--                      the pull requests one deploy shipped.
--   deploys_repository_deployed
--                      a repository's deploys in deployed_at order, by the repository's name in
--                      lower case: the attribution step's candidates of a pull request (deploys
--                      recorded and deployed at or after its merge, oldest first) and its listing's
--                      test of whether a pull request has one.
--
-- The table is new and holds no row; a pull request merged before this release reads waiting until
-- the step reaches it, oldest merge first. The release before this one neither reads nor writes
-- it, and reads the time rule it replaces. The index on deploys is a plain create index in the
-- runner's transaction: it holds SHARE on deploys while it builds, so a deploy write waits for
-- the build and no read does; deploys holds one row for each deploy recorded, which the census's
-- table limit bounds. The census answers 0.
--
-- The way back is an image rollback alone. By hand, with no process of this release serving:
--
-- drop index deploys_repository_deployed;
-- drop table pull_request_deploys;
-- delete from schema_migrations where version = 20261203080541;
create table pull_request_deploys (
    repo text not null,
    number integer not null,
    merge_sha text not null,
    deploy_id bigint not null references deploys (id),
    attributed_at timestamptz not null default now(),
    primary key (repo, number)
);
create index pull_request_deploys_deploy on pull_request_deploys (deploy_id);
create index deploys_repository_deployed on deploys (lower(repo), deployed_at);
