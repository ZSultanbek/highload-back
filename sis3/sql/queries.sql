-- SIS #3 — the canonical workload queries, wrapped in EXPLAIN (ANALYZE, BUFFERS)
-- so the Makefile can capture a plan for each before/after state.
--
-- Run a single block with:  psql "$DSN" -f sql/queries.sql
-- or pick one with \i and comment the rest. The Makefile targets run these
-- individually against `images` (baseline/indexed) and `images_part`.

\pset pager off

-- ── GetImage: point lookup by primary key ───────────────────────────────────
\echo '== GetImage: images (PK) =='
EXPLAIN (ANALYZE, BUFFERS, COSTS OFF)
SELECT id, owner_id, bucket, object_key, content_type, size_bytes,
       width, height, checksum, status, created_at_ms
FROM images
WHERE id = (SELECT id FROM images TABLESAMPLE SYSTEM (0.001) LIMIT 1);

\echo '== GetImage: images_part (HASH(id) -> partition pruning) =='
EXPLAIN (ANALYZE, BUFFERS, COSTS OFF)
SELECT id, owner_id, bucket, object_key, content_type, size_bytes,
       width, height, checksum, status, created_at_ms
FROM images_part
WHERE id = (SELECT id FROM images_part TABLESAMPLE SYSTEM (0.001) LIMIT 1);

-- ── ListImages: newest-first page for one owner (keyset) ─────────────────────
\echo '== ListImages: images (expect Seq Scan + Sort BEFORE index) =='
EXPLAIN (ANALYZE, BUFFERS, COSTS OFF)
SELECT id, owner_id, bucket, object_key, content_type, size_bytes,
       width, height, checksum, status, created_at_ms
FROM images
WHERE owner_id = 'owner-500001' AND status <> 3
ORDER BY id DESC
LIMIT 20;

\echo '== ListImages: images_part (MergeAppend over per-partition indexes) =='
EXPLAIN (ANALYZE, BUFFERS, COSTS OFF)
SELECT id, owner_id, bucket, object_key, content_type, size_bytes,
       width, height, checksum, status, created_at_ms
FROM images_part
WHERE owner_id = 'owner-500001' AND status <> 3
ORDER BY id DESC
LIMIT 20;
