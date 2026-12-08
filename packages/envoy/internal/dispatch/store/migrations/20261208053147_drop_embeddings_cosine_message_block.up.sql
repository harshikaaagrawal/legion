-- pgmigrate:non-transactional
-- Current meaning statements no longer read this float graph.
-- Removing the float graph avoids maintaining both representations on every embedding write.
-- Earlier binaries can still execute their cosine queries, but must sort them without this
-- graph during an overlapping rollout or image rollback. No table or column changes shape.
-- Concurrent DROP waits for older users without blocking ordinary reads or writes.
-- It changes no row; the marked runner bounds waits and retries interrupted drops.
drop index concurrently if exists embeddings_cosine_message_block;
