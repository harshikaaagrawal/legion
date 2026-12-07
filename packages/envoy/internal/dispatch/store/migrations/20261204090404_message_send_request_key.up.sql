-- replaces: 20261204090404_message_send_request_key.up.sql sha256:866ed3e85f5e4d24f7421865c2da887aaa42cd2b9ba2865c82479a184c060804
-- 20261204090404_message_send_request_key.up.sql: the request key of a browser's direct Send,
-- one row per message that has one. The transaction that stores the message writes its key
-- (api's createStoredMessage), and the agent conversation reads give it back to the message's
-- author alone, for the author's transcript (api's readAgentConversations).
--
-- The first text of this version, which the replaces line above names, added
-- messages.send_request_key. That alter takes ACCESS EXCLUSIVE on messages, which waits behind
-- every read of the release that still serves while this one rolls, and holds every later read
-- and write of messages behind it while it waits. Production never ran it. A database that did
-- (releases legion-envoy-v35.126.1 to v35.127.x) keeps its recorded row of this version, which
-- the replaces line accepts, so this text never runs there: it gets this table, and each key the
-- old column holds, from 20261206082611.
--
-- The table has no foreign key to messages: creating one takes SHARE ROW EXCLUSIVE on messages,
-- which waits on its writers. Every read finds a key by its message's id. A new table holds no
-- row, so nothing existing is refused or rewritten, and no lock is taken on messages.
create table message_send_request_keys (
  message_id uuid primary key,
  send_request_key text not null
);
