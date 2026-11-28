-- SIS #3 — PARTITIONED schema (experiment 2).
--
-- Partition key choice is the crux. Two read patterns compete:
--   * GetImage  WHERE id = $1          -- the 2000-RPS hot path (serve by link)
--   * ListImages WHERE owner_id = $1   -- rarer gallery/feed query
-- A partitioned table's PRIMARY KEY must contain the partition key, and you can
-- only partition by one of them. We optimise the hot path:
--
--   PARTITION BY HASH (id)  ->  GetImage prunes to exactly ONE partition,
--                               and the PK stays (id), so point lookups keep a
--                               single leading-column btree probe.
--
-- The tradeoff, stated honestly: ListImages (WHERE owner_id, no id) cannot
-- prune. It fans out to all partitions and the planner does a MergeAppend over
-- each partition's (owner_id, id DESC) index to recover global newest-first
-- order. For a LIMIT-20 keyset page that is 8 cheap bounded index scans merged
-- — acceptable, and measured in the report.
--
-- 8 partitions -> each holds ~2.5M of the 20M rows, so every per-partition
-- index is ~1/8 the size and far likelier to stay hot in shared_buffers.

DROP TABLE IF EXISTS images_part CASCADE;

CREATE TABLE images_part (
    id             text        NOT NULL,
    owner_id       text        NOT NULL,
    bucket         text        NOT NULL,
    object_key     text        NOT NULL,
    content_type   text        NOT NULL,
    size_bytes     bigint      NOT NULL,
    width          integer     NOT NULL DEFAULT 0,
    height         integer     NOT NULL DEFAULT 0,
    checksum       text        NOT NULL DEFAULT '',
    status         smallint    NOT NULL,
    created_at_ms  bigint      NOT NULL,
    CONSTRAINT images_part_pkey PRIMARY KEY (id)
) PARTITION BY HASH (id);

-- 8 hash partitions.
CREATE TABLE images_part_0 PARTITION OF images_part FOR VALUES WITH (MODULUS 8, REMAINDER 0);
CREATE TABLE images_part_1 PARTITION OF images_part FOR VALUES WITH (MODULUS 8, REMAINDER 1);
CREATE TABLE images_part_2 PARTITION OF images_part FOR VALUES WITH (MODULUS 8, REMAINDER 2);
CREATE TABLE images_part_3 PARTITION OF images_part FOR VALUES WITH (MODULUS 8, REMAINDER 3);
CREATE TABLE images_part_4 PARTITION OF images_part FOR VALUES WITH (MODULUS 8, REMAINDER 4);
CREATE TABLE images_part_5 PARTITION OF images_part FOR VALUES WITH (MODULUS 8, REMAINDER 5);
CREATE TABLE images_part_6 PARTITION OF images_part FOR VALUES WITH (MODULUS 8, REMAINDER 6);
CREATE TABLE images_part_7 PARTITION OF images_part FOR VALUES WITH (MODULUS 8, REMAINDER 7);

-- Partitioned index: one DDL creates the matching local index on every
-- partition (used by ListImages' MergeAppend).
CREATE INDEX images_part_owner_id_idx
    ON images_part (owner_id, id DESC)
    WHERE status <> 3;
