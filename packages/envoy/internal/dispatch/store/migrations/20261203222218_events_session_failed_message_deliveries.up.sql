-- pgmigrate:non-transactional
-- The answers list checks session-authored failed receipts for accepted command Sends. A
-- listener failure, or any other event by the session, does not belong in this window scan.
create index concurrently if not exists events_session_failed_message_deliveries
  on events ((actor->>'id'), created_at desc)
  where actor->>'kind' = 'session' and type = 'message.delivery' and payload->>'state' = 'failed';
