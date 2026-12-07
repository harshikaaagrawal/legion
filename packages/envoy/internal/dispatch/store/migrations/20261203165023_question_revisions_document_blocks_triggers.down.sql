-- 20261203165023_question_revisions_document_blocks_triggers.down.sql
--
-- The rollback an operator runs by hand, once no build that reads the question map's revisions
-- serves: it drops the three triggers 20261203165023 creates, in the reverse of the order it
-- creates them. The rollbacks of the nine trigger migrations run from 20261203165027 down to
-- 20261203165019, and 20261203165018's last, which drops the functions these triggers run (and
-- these triggers too, with `if exists`, where this file has not run).
drop trigger document_blocks_question_revisions_deleted on document_blocks;
drop trigger document_blocks_question_revisions_changed on document_blocks;
drop trigger document_blocks_question_revisions_inserted on document_blocks;
