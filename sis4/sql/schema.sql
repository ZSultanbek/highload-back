-- SIS #4 — Image metadata schema (carries forward the SIS #3 composite partial index
-- and adds a dedicated idempotency_keys table for safe retries across multiple API pods).

CREATE TABLE IF NOT EXISTS images (
    id              text        NOT NULL,
    owner_id        text        NOT NULL,
    bucket          text        NOT NULL,
    object_key      text        NOT NULL,
    content_type    text        NOT NULL,
    size_bytes      bigint      NOT NULL,
    width           integer     NOT NULL DEFAULT 0,
    height          integer     NOT NULL DEFAULT 0,
    checksum        text        NOT NULL DEFAULT '',
    status          smallint    NOT NULL,   -- 0 unspec, 1 pending, 2 ready, 3 deleted
    created_at_ms   bigint      NOT NULL,
    processed_at_ms bigint      NOT NULL DEFAULT 0,
    CONSTRAINT images_pkey PRIMARY KEY (id)
);

-- SIS #3 headline win: composite partial index for ListImages keyset pagination.
CREATE INDEX IF NOT EXISTS images_owner_id_idx
    ON images (owner_id, id DESC)
    WHERE status <> 3;

-- Cross-pod idempotency lookup (replaces SIS #2's single-node in-memory map).
CREATE TABLE IF NOT EXISTS idempotency_keys (
    idempotency_key text   NOT NULL,
    image_id        text   NOT NULL,
    created_at_ms   bigint NOT NULL,
    CONSTRAINT idempotency_keys_pkey PRIMARY KEY (idempotency_key)
);
