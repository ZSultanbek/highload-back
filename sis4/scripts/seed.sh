#!/usr/bin/env bash
set -euo pipefail

CTX="${KUBE_CONTEXT:-sis4}"
NS="${KUBE_NAMESPACE:-sis4}"
ROWS="${SEED_ROWS:-200000}"
OWNERS="${SEED_OWNERS:-10000}"

PG_POD=$(kubectl --context="$CTX" -n "$NS" get pods -l app=postgres -o jsonpath='{.items[0].metadata.name}')
echo "Seeding $ROWS images across $OWNERS owners into $PG_POD ..."

kubectl --context="$CTX" -n "$NS" exec -i "$PG_POD" -- psql -U images -d images -v ON_ERROR_STOP=1 <<SQL
TRUNCATE TABLE images, idempotency_keys;

INSERT INTO images (
    id, owner_id, bucket, object_key, content_type,
    size_bytes, width, height, checksum, status,
    created_at_ms, processed_at_ms
)
SELECT
    'img-' || lpad(i::text, 7, '0'),
    'owner-' || lpad(((i - 1) % ${OWNERS} + 1)::text, 6, '0'),
    'img-prod',
    lpad((i % 100)::text, 2, '0') || '/' || lpad(((i / 100) % 100)::text, 2, '0') || '/img-' || lpad(i::text, 7, '0'),
    CASE (i % 3) WHEN 0 THEN 'image/jpeg' WHEN 1 THEN 'image/png' ELSE 'image/webp' END,
    100000 + (i % 4000000),
    1920,
    1080,
    'sha256:' || md5(i::text),
    CASE WHEN (i % 20) = 0 THEN 3 ELSE 2 END,
    1700000000000 + i * 10,
    1700000000000 + i * 10 + 30
FROM generate_series(1, ${ROWS}) AS s(i);

ANALYZE images;
SELECT count(*) AS total_rows,
       count(*) FILTER (WHERE status = 2) AS ready_rows,
       count(*) FILTER (WHERE status = 3) AS deleted_rows
FROM images;
SQL
