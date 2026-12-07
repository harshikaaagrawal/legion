-- 20261206082611 creates message_send_request_keys where 20261204090404 did not, and copies into
-- it the keys of messages.send_request_key where that column exists: it reads messages and
-- writes only the new table, so nothing is refused or rewritten.
select 0;
