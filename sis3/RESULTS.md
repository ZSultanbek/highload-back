# SIS #3 — Captured Results

Raw benchmark output so the numbers can be shown without re-running. Regenerate
with `make up seed partition && ./scripts/run_experiments.sh` (plus
`./scripts/run_pool_replica.sh` for a clean pooling/replica pass — see the note
on experiment 3).

**Environment:** Apple M4 · PostgreSQL 18.7 (Debian) in Docker · primary :5440,
replica :5433, PgBouncer :6432 · Go 1.26 / pgx v5 client over loopback.
20M rows (`images`), 4.26 GB heap + 1.07 GB index; 8-way `HASH(id)` copy
(`images_part`). `shared_buffers=512MB`.

**Reading the harness line:** `pXX` are latency percentiles over the measurement
window; `thr` is completed req/s at 50 closed-loop workers (saturation, i.e. far
above the 2 000 RPS target — we push to expose differences); point reads use a
hot 2M-row key range so they are cache-warm and stable.

---

## Experiment 1 — Indexes · `ListImages`, full 20M, 50 workers

```
list  BEFORE no-index   n=77       p50=18.600s  p95=24.279s  p99=24.663s  thr=6 req/s
list  AFTER  index       n=131496   p50=4.031ms  p95=8.357ms  p99=12.193ms thr=10958 req/s
```

EXPLAIN (ANALYZE) — before: `Parallel Seq Scan` + `Sort`, `Rows Removed by
Filter: 20M`, exec 1.07 s warm / 5.16 s cold. After: `Index Scan using
images_owner_id_idx`, `Buffers: shared hit=3 read=21`, exec 2.5 ms.
Index `images_owner_id_idx` = **1066 MB** (partial, excludes 5% deleted).

| | p50 | p95 | p99 | throughput |
|-|----:|----:|----:|-----------:|
| before | 18.60 s | 24.28 s | 24.66 s | 6 req/s |
| after | 4.03 ms | 8.36 ms | 12.19 ms | 10 958 req/s |
| **gain** | **~4600×** | **~2900×** | **~2000×** | **~1800×** |

---

## Experiment 2 — Partitioning · `HASH(id)` × 8

Point reads on hot 2M set; `ListImages` on full table. 50 workers.

```
get   single-table   p50=1.179ms  p95=1.597ms  p99=2.089ms  thr=40995 req/s
get   partitioned    p50=1.320ms  p95=1.850ms  p99=2.494ms  thr=36362 req/s
list  single-table   p50=3.368ms  p95=6.961ms  p99=10.193ms thr=13013 req/s
list  partitioned    p50=29.182ms p95=43.514ms p99=68.019ms thr=1644 req/s
```

EXPLAIN: `GetImage` prunes to **1 of 8** partitions (`images_part_2_pkey`);
`ListImages` does a **Merge Append over all 8** per-partition indexes.
Sizes: owner index **1066 MB single vs 181 MB per partition**; heap 414 MB × 8.

**No latency win:** GetImage slightly worse (pruning < plan overhead on a cached
point lookup); ListImages much worse (8-way fan-out). Partitioning's value here
is operational (smaller per-partition indexes, per-partition maintenance), not
query speed. **Recommendation: keep the single table for now.**

---

## Experiment 3 — Connection pooling · `GetImage`, hot set

```
get   conn-per-request  p50=7.733ms  p95=10.824ms p99=14.433ms thr=785 req/s   errs=1384  (8 workers*)
get   pgx pool(20)       p50=1.285ms  p95=2.022ms  p99=2.867ms  thr=36339 req/s errs=0
get   via pgbouncer      p50=2.152ms  p95=4.801ms  p99=8.734ms  thr=19323 req/s errs=0
```

\* `conn-per-request` throttled to 8 workers; at 50 it collapses with ephemeral-
port exhaustion (`can't assign requested address`, p99 **1.8 s**, >7000 errors).

**Pooling vs no pooling: ~46× throughput, ~6× lower p50.** Confirmation reps
(pool vs pgbouncer, p50): pool 1.228 / 1.373 ms vs pgbouncer 2.013 / 1.773 ms —
**direct pool consistently faster at one client**; PgBouncer's win is many-client
fan-in, not latency (see REPORT §3).

---

## Experiment 4 — Read replica · `GetImage` under ~5 000 writes/s on primary

```
get   PRIMARY under write  p50=1.985ms  p95=3.767ms  p99=5.392ms  thr=22879 req/s
get   REPLICA under write  p50=1.611ms  p95=2.507ms  p99=3.424ms  thr=29371 req/s
(writer on primary)        p50=2.454ms              p99=13.823ms  thr=5065 upd/s
```

**Reading from the replica: ~36% tighter p99, ~28% more read throughput** — the
replica only applies WAL instead of executing writes + serving reads, so reads
contend less. Direction confirmed in a second rep (replica p99 2.695 vs primary
3.043). Gain grows with write pressure. Cost: async replication lag (reads a few
ms stale).

---

## Against the SIS #1 SLO (p99 < 100 ms)

| query / state | p99 | vs 100 ms SLO |
|---------------|----:|---------------|
| GetImage, pooled | ~2–3 ms | **~35× under** |
| ListImages, **with** index | 12 ms | **~8× under** |
| ListImages, **no** index | 24.7 s | **~247× OVER** |

The index is not an optimisation for `ListImages` — it's the difference between
**meeting and missing the SLO by 200×**. GetImage clears the SLO comfortably once
connections are pooled. Partitioning and PgBouncer don't change the p99 verdict
at this scale; the read replica adds read headroom for scaling the 2 000 RPS out.

---

## Consistency

- GetImage hot-set latency: stable across 3 back-to-back runs (p50 1.187–1.205 ms,
  p99 1.81–2.28 ms).
- pool < pgbouncer (median): 3/3 runs.
- replica p99 ≤ primary p99 under write: 2/2 runs.
- Index before/after and the partitioning regression are structural (plan shape),
  not sampling noise — they reproduce every run.
