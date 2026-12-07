-- 20261203165025_question_revisions_graph_tuples_triggers.down.sql
--
-- The rollback an operator runs by hand, once no build that reads the question map's revisions
-- serves: it drops the three triggers 20261203165025 creates, in the reverse of the order it
-- creates them. The rollbacks of the nine trigger migrations run from 20261203165027 down to
-- 20261203165019, and 20261203165018's last, which drops the functions these triggers run (and
-- these triggers too, with `if exists`, where this file has not run).
drop trigger graph_tuples_question_revisions_deleted on graph_tuples;
drop trigger graph_tuples_question_revisions_changed on graph_tuples;
drop trigger graph_tuples_question_revisions_inserted on graph_tuples;
