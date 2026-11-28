-- SIS #3 — BASELINE schema (deliberately under-indexed).
--
-- This is the "before" state for the index experiment. It is a realistic bad
-- baseline, not an absurd one: it HAS a primary key (every real table does),
-- so GetImage-by-id is already fast. What it lacks is the secondary index that
-- the ListImages-by-owner query needs — so that query falls back to a Seq Scan
-- + Sort over the whole 20M-row heap. That is the gap we measure and then fix.
--
-- Columns mirror the SIS #2 domain record (internal/store/store.go: Image).

DROP TABLE IF EXISTS images CASCADE;

CREATE TABLE images (
    id             text        NOT NULL,   -- ULID-like, lexically time-sortable
    owner_id       text        NOT NULL,
    bucket         text        NOT NULL,
    object_key     text        NOT NULL,
    content_type   text        NOT NULL,
    size_bytes     bigint      NOT NULL,
    width          integer     NOT NULL DEFAULT 0,
    height         integer     NOT NULL DEFAULT 0,
    checksum       text        NOT NULL DEFAULT '',
    status         smallint    NOT NULL,   -- 0 unspec, 1 pending, 2 ready, 3 deleted
    created_at_ms  bigint      NOT NULL,
    CONSTRAINT images_pkey PRIMARY KEY (id)
);

-- No index on owner_id yet. That is the point.
