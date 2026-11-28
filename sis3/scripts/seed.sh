#!/usr/bin/env bash
# Seed the `images` table with ROWS rows (default 20,000,000) in CHUNK-sized
# set-based INSERTs, so WAL/locks stay sane and progress is visible.
#
# Data shape is chosen to make the benchmark realistic:
#   * id            time-sortable "<ms>-<seq>" string -> ORDER BY id == newest
#   * owner_id      spread over ROWS/20 owners -> ~20 images/owner (ListImages)
#   * status        5% soft-deleted (3) -> exercises the partial-index filter
#
# Usage: DSN=postgres://app:app@localhost:5432/images ./seed.sh [ROWS] [CHUNK]
set -euo pipefail

DSN="${DSN:-postgres://app:app@localhost:5432/images}"
ROWS="${1:-20000000}"
CHUNK="${2:-1000000}"
OWNERS=$(( ROWS / 20 ))
[ "$OWNERS" -lt 1 ] && OWNERS=1

echo "seeding $ROWS rows into images (chunk=$CHUNK, owners=$OWNERS) ..."
START=$(date +%s)

lo=1
while [ "$lo" -le "$ROWS" ]; do
    hi=$(( lo + CHUNK - 1 ))
    [ "$hi" -gt "$ROWS" ] && hi="$ROWS"

    psql "$DSN" -v ON_ERROR_STOP=1 -q \
        -v lo="$lo" -v hi="$hi" -v owners="$OWNERS" <<'SQL'
SET synchronous_commit = off;
INSERT INTO images
    (id, owner_id, bucket, object_key, content_type,
     size_bytes, width, height, checksum, status, created_at_ms)
SELECT
    to_char(1700000000000 + g, 'FM00000000000000') || '-' || lpad(g::text, 10, '0'),
    'owner-' || (g % :owners),
    'bucket-' || (g % 4),
    substr(md5(g::text), 1, 2) || '/' || substr(md5(g::text), 3, 2) || '/' || g,
    'image/jpeg',
    50000 + (g % 950000),
    (g % 4000),
    (g % 4000),
    md5(g::text),
    CASE WHEN g % 20 = 0 THEN 3 ELSE 2 END,   -- 5% deleted
    1700000000000 + g
FROM generate_series(:lo, :hi) AS g;
SQL

    printf '  rows %d..%d done (%ds)\n' "$lo" "$hi" "$(( $(date +%s) - START ))"
    lo=$(( hi + 1 ))
done

echo "ANALYZE images ..."
psql "$DSN" -v ON_ERROR_STOP=1 -q -c 'ANALYZE images;'
echo "seed complete in $(( $(date +%s) - START ))s"
