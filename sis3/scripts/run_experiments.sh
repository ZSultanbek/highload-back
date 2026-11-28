#!/usr/bin/env bash
# Runs the full SIS #3 before/after matrix and prints one labelled result line
# per cell. This is the reproducible source of RESULTS.md.
#
#   ./scripts/run_experiments.sh
#
# Assumes `make up seed partition` already ran (20M rows in `images` and
# `images_part`). Reads use a hot 2M-row working set (-keyspace) so the numbers
# are cache-warm and stable; the index experiment uses the full table because
# its point is the Seq-Scan-vs-Index-Scan difference, which dwarfs cache noise.
set -uo pipefail

PRIMARY="postgres://app:app@127.0.0.1:5440/images"
REPLICA="postgres://app:app@127.0.0.1:5433/images"
PGB="postgres://app:app@127.0.0.1:6432/images"

B="./bin/bench -rows 20000000"
WARM="-warmup 4s -duration 12s -workers 50 -conns 20"
HOT="-keyspace 2000000"

line() { printf '\n######## %s ########\n' "$1"; }

line "Experiment 1: INDEXES (ListImages, full table)"
psql "$PRIMARY" -q -c "DROP INDEX IF EXISTS images_owner_id_idx;" >/dev/null
$B $WARM -dsn "$PRIMARY" -query list -table images -label "list  BEFORE no-index"
echo "(building index...)"
psql "$PRIMARY" -q -f sql/02_add_indexes.sql >/dev/null
$B $WARM -dsn "$PRIMARY" -query list -table images -label "list  AFTER  index"

line "Experiment 2: PARTITIONING"
$B $WARM $HOT -dsn "$PRIMARY" -query get  -table images      -label "get   single-table"
$B $WARM $HOT -dsn "$PRIMARY" -query get  -table images_part -label "get   partitioned"
$B $WARM      -dsn "$PRIMARY" -query list -table images      -label "list  single-table"
$B $WARM      -dsn "$PRIMARY" -query list -table images_part -label "list  partitioned"

line "Experiment 3: CONNECTION POOLING (GetImage, hot set)"
$B $WARM $HOT -dsn "$PRIMARY" -query get -mode fresh           -label "get   conn-per-request"
$B $WARM $HOT -dsn "$PRIMARY" -query get -mode pool            -label "get   pgx pool(20)"
$B $WARM $HOT -dsn "$PGB"     -query get -mode pool -conns 50  -label "get   via pgbouncer"

line "Experiment 4: READ REPLICA (GetImage under concurrent write load)"
$B $HOT -dsn "$PRIMARY" -query write -workers 16 -conns 16 -warmup 0s -duration 44s -label "(writer, ignore)" &
WPID=$!
sleep 4
$B $WARM $HOT -dsn "$PRIMARY" -query get -label "get   PRIMARY under write"
$B $WARM $HOT -dsn "$REPLICA" -query get -label "get   REPLICA under write"
wait "$WPID" >/dev/null 2>&1

echo ""
echo "done."
