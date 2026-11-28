# SIS #3 — Database Tuning (T9 Image-Hosting metadata)

Tunes the Postgres layer behind the T9 image **metadata** service from SIS #1/#2
for its workload — **~20M rows, 2 000 read RPS / 50 write RPS, p99 < 100 ms** —
and measures **before/after** for each change the handout names: schema &
indexes, `EXPLAIN ANALYZE`, partitioning, read replicas, connection pooling.

See [`REPORT.md`](./REPORT.md) for the analysis and the explanation of every
gain, and [`RESULTS.md`](./RESULTS.md) for the captured numbers.

## Stack

`docker-compose` brings up three real nodes (not simulated):

| service | port | role |
|---------|------|------|
| `primary`   | `5440` | Postgres 18, reads + writes, streams WAL |
| `replica`   | `5433` | hot standby, read-only, built by `pg_basebackup` |
| `pgbouncer` | `6432` | transaction-pooling proxy in front of the primary |

> Port 5440 (not 5432) because this machine already runs a local Postgres on
> 5432. Change the `PRIMARY` var in the `Makefile` if you remap it.

## Layout

```
docker-compose.yml          primary + replica + pgbouncer
infra/primary-init/         creates the replication role, opens pg_hba
infra/replica/              pg_basebackup bootstrap for the standby
sql/01_baseline_table.sql   under-indexed baseline (the "before")
sql/02_add_indexes.sql      ListImages composite partial index
sql/03_partitioned_table.sql HASH(id) partitioned variant
sql/queries.sql             EXPLAIN (ANALYZE, BUFFERS) for every query/state
scripts/seed.sh             chunked 20M-row generator
bench/                      Go/pgx closed-loop p50/p95/p99 benchmark
Makefile                    one target per experiment step
```

## Run it

```sh
make up                 # start the three nodes
make seed               # create baseline table + load 20M rows (minutes)
make explain            # capture query plans
make partition          # build + fill the partitioned table
make bench-all          # run all four experiments
```

Prerequisites: Docker, `psql`/`pgbench` (libpq), Go 1.26+.

## The four experiments

1. **Indexes** — `ListImages` with no secondary index (Seq Scan + Sort over 20M
   rows) vs a `(owner_id, id DESC) WHERE status<>3` partial index.
2. **Partitioning** — single 20M-row heap vs `HASH(id)` × 8 partitions
   (GetImage prunes to one partition; ListImages fans out via MergeAppend).
3. **Connection pooling** — connection-per-request vs a bounded pgx pool vs
   PgBouncer transaction pooling, under 50 concurrent clients.
4. **Read replica** — `GetImage` p99 on the primary while it also serves write
   load, vs the same reads routed to the streaming replica.

> Benchmarks run on loopback against local containers, so absolute µs reflect
> this machine; the **relative before/after** is the result.
