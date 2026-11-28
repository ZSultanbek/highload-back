#!/usr/bin/env bash
# Experiments 3 (pooling) and 4 (replica), ordered so the destructive
# connection-per-request cell runs LAST (it churns thousands of TCP connections
# and can exhaust host ephemeral ports, which would poison later cells).
set -uo pipefail

PRIMARY="postgres://app:app@127.0.0.1:5440/images"
REPLICA="postgres://app:app@127.0.0.1:5433/images"
PGB="postgres://app:app@127.0.0.1:6432/images"

B="./bin/bench -rows 20000000 -keyspace 2000000"
WARM="-warmup 4s -duration 12s -workers 50 -conns 20"

printf '\n######## Experiment 4: READ REPLICA (GetImage under write load) ########\n'
$B -dsn "$PRIMARY" -query write -workers 16 -conns 16 -warmup 0s -duration 44s -label "(writer, ignore)" &
WPID=$!
sleep 4
$B $WARM -dsn "$PRIMARY" -query get -label "get   PRIMARY under write"
$B $WARM -dsn "$REPLICA" -query get -label "get   REPLICA under write"
wait "$WPID" >/dev/null 2>&1

printf '\n######## Experiment 3: CONNECTION POOLING (GetImage, hot set) ########\n'
$B $WARM -dsn "$PRIMARY" -query get -mode pool           -label "get   pgx pool(20)"
$B $WARM -dsn "$PGB"     -query get -mode pool -conns 50  -label "get   via pgbouncer"
echo "(cooldown so the pool's sockets are released before the fresh-conn storm)"
sleep 20
# Fresh LAST, modest load (8 workers, 8s) so it demonstrates the per-request
# connect cost without fully exhausting the host's ephemeral ports.
$B -warmup 2s -duration 8s -workers 8 -conns 8 -dsn "$PRIMARY" -query get -mode fresh -label "get   conn-per-request"

echo ""
echo "done."
