-- 20261203165026_question_revisions_project_access_triggers.down.sql
--
-- The rollback an operator runs by hand, once no build that reads the question map's revisions
-- serves: it drops the two triggers 20261203165026 creates, in the reverse of the order it creates
-- them. The rollbacks of the nine trigger migrations run from 20261203165027 down to
-- 20261203165019, and 20261203165018's last, which drops the functions these triggers run (and
-- these triggers too, with `if exists`, where this file has not run).
drop trigger project_access_question_revisions_changed on project_access;
drop trigger project_access_question_revisions_written on project_access;
