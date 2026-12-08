-- pgmigrate:non-transactional
-- A per-kind binary HNSW graph stores 192 bytes per vector instead of 6,144.
-- Search oversamples this graph and rescores only those candidates with the original cosine.
-- The predicate is literal in every candidate arm, including generic prepared plans.
-- Two heap passes under SHARE UPDATE EXCLUSIVE allow ordinary reads and writes throughout.
-- A failed build leaves an INVALID index that the migration runner drops and rebuilds.
create index concurrently if not exists embeddings_hamming_document_block
    on embeddings using hnsw ((binary_quantize(embedding)::bit(1536)) bit_hamming_ops)
    where kind = 'document_block' and embedding is not null;
