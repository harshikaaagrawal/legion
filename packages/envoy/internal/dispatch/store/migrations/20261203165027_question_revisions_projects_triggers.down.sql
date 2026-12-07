-- 20261203165027_question_revisions_projects_triggers.down.sql
--
-- The rollback an operator runs by hand, once no build that reads the question map's revisions
-- serves: it drops the one trigger 20261203165027 creates. The rollbacks of the nine trigger
-- migrations run from 20261203165027 down to 20261203165019, and 20261203165018's last, which drops
-- the function this trigger runs (and this trigger too, with `if exists`, where this file has not
-- run).
drop trigger projects_question_revisions_changed on projects;
