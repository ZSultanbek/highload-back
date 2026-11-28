# SIS #3 — Database Tuning: before / after, and why every gain happens

**Service:** T9 Image Hosting — image *metadata* (same record as SIS #1/#2).
**Workload:** ~20M rows, **2 000 read RPS / 50 write RPS**, SLO **p99 < 100 ms**.
**Engine:** PostgreSQL 18, three real nodes (primary + streaming replica + PgBouncer) via `docker-compose`.

The four tuning levers the handout names — indexes, `EXPLAIN ANALYZE`,
partitioning, read replicas, connection pooling — are each run as an **isolated
before/after experiment** on the same 20M-row dataset, so every number has a
cause. As in SIS #2, the discipline is *measure first, claim second*: two of the
four levers are big wins, one is an operational-only win that does **not** help
query latency, and one (PgBouncer) is a deliberate non-win at this scale with a
clearly-stated reason. Nothing is overstated.

> **Measurement regime.** 50 closed-loop workers (offered load far above the
> 2 000 RPS target — we push to saturation to expose the differences). Point
> reads use a **hot 2M-row working set** (`-keyspace 2000000`) so they are
> cache-warm and stable (the 4 GB table + 1 GB index do not fit in the 512 MB
> `shared_buffers`; random reads over all 20M would be disk-bound and noisy —
> and in the real system Redis absorbs exactly that hot set). The index
> experiment uses the **full table**, because its point is the Seq-Scan-vs-Index
> difference, which dwarfs any cache effect. Absolute µs reflect this machine
> (Apple M4, local containers); the **before/after ratio** is the result.

Dataset shape (`scripts/seed.sh`): 20M rows, `id` a time-sortable `"<ms>-<seq>"`
string, spread over 1M owners (~20 images each), 5% soft-deleted (`status=3`).

---

## Experiment 1 — Indexes (the headline win)

`ListImages` = "newest page for one owner, keyset-paginated, excluding deleted":

```sql
SELECT ... FROM images
WHERE owner_id = $1 AND status <> 3
ORDER BY id DESC
LIMIT 20;
```

**Before** — no secondary index. The planner has nothing on `owner_id`, so it
reads the whole 20M-row heap and sorts it:

```
Limit
  ->  Gather Merge (Workers: 2)
        ->  Sort  (Sort Key: id DESC)
              ->  Parallel Seq Scan on images
                    Filter: ((status <> 3) AND (owner_id = 'owner-500001'))
                    Rows Removed by Filter: 6666660     -- ×3 workers = 20M
 Execution Time: 1074 ms         (single query, warm; 5155 ms cold)
```

**After** — a composite **partial** index:

```sql
CREATE INDEX images_owner_id_idx ON images (owner_id, id DESC) WHERE status <> 3;
```

```
Limit
  ->  Index Scan using images_owner_id_idx on images
        Index Cond: (owner_id = 'owner-500001')
        Buffers: shared hit=3 read=21                    -- 24 pages, not 424k
 Execution Time: 2.5 ms
```

Under 50-worker load (full table):

| state | p50 | p95 | p99 | throughput |
|-------|----:|----:|----:|-----------:|
| **before** (no index) | 18.60 s | 24.28 s | 24.66 s | **6 req/s** |
| **after** (index) | 4.03 ms | 8.36 ms | 12.19 ms | **10 958 req/s** |

**Why:** three separate costs collapse at once.
1. **Scan**: `(owner_id, id DESC)` lets Postgres seek straight to the owner's
   slice and walk 20 entries — `Buffers … read=21` instead of ~424 000 heap
   pages. O(log n + 20) vs O(n).
2. **Sort**: the index is *already* in `id DESC` order, so the `Sort` node
   disappears — the `LIMIT 20` is satisfied by reading 20 index tuples.
3. **Partial** (`WHERE status <> 3`): the 5% soft-deleted rows are simply not in
   the index, so they are never read or filtered, and the index is smaller.

This is the gain that makes the SLO *reachable at all* for `ListImages`: p99 goes
from **~247× over** the 100 ms budget to **~8× under** it. Index cost: 1066 MB,
built in ~40 s. **Every other experiment runs with this index in place.**

---

## Experiment 2 — Partitioning (an honest non-win for latency)

`HASH (id)` into 8 partitions (`sql/03_partitioned_table.sql`). The partition key
is the crux: a partitioned table's PK must contain the partition key, and only
one column can be it. We optimise the **2 000-RPS hot path** (`GetImage` by `id`),
so the PK stays `(id)` and GetImage prunes to one partition. The cost is that
`ListImages` (keyed by `owner_id`, not `id`) cannot prune and must fan out.

Plans confirm both:

```
GetImage:   Index Scan using images_part_2_pkey on images_part_2   -- 1 of 8, pruned
ListImages: Merge Append -> Index Scan on images_part_0 .. _7      -- all 8, fanned out
```

| query | table | p50 | p95 | p99 | throughput |
|-------|-------|----:|----:|----:|-----------:|
| GetImage  | single      | 1.179 ms | 1.597 ms | 2.089 ms | 40 995 req/s |
| GetImage  | partitioned | 1.320 ms | 1.850 ms | 2.494 ms | 36 362 req/s |
| ListImages| single      | 3.368 ms | 6.961 ms | 10.19 ms | 13 013 req/s |
| ListImages| partitioned | 29.18 ms | 43.51 ms | 68.02 ms | 1 644 req/s |

**Why there is no latency win — and I am not going to pretend there is:**
- **GetImage** is already an O(log n) PK probe. Partition pruning saves at most
  one B-tree level (20M → 2.5M rows ≈ one fewer level), which is swamped by the
  extra plan-time pruning work — so it comes out **slightly worse**, not better.
- **ListImages** gets **much worse**: the query that used one index scan now does
  **8** (MergeAppend across every partition) because `owner_id` can't prune a
  table hashed on `id`. 3.4 ms → 29 ms at p50.

**What partitioning *is* worth here — stated as what it is (operational):**
- **Index size per partition: 181 MB vs 1066 MB** (8×). Each partition's index is
  far likelier to stay hot in `shared_buffers`, and a corrupt/bloated index is
  1/8 the rebuild.
- **Maintenance**: `VACUUM`/`REINDEX`/`ANALYZE` run per partition (parallelisable,
  shorter locks); old data can be dropped with `DROP TABLE partition` (instant)
  instead of a 20M-row `DELETE`.

For a 20M-row metadata table these operational wins do **not** justify the
`ListImages` regression, so the recommendation is: **keep the single table + the
Exp-1 index; revisit partitioning only past ~100M rows or when a time-based
retention/drop policy appears** (at which point `RANGE (created_at)` — not
`HASH (id)` — becomes the right key).

---

## Experiment 3 — Connection pooling (the second real win)

`GetImage` on the hot set, 50 concurrent clients, three connection strategies.

| strategy | p50 | p95 | p99 | throughput | errors |
|----------|----:|----:|----:|-----------:|-------:|
| conn-per-request † | 7.73 ms | 10.82 ms | 14.43 ms | **785 req/s** | 1384 |
| **pgx pool (20)** | 1.29 ms | 2.02 ms | 2.87 ms | **36 339 req/s** | 0 |
| via PgBouncer (txn) | 2.15 ms | 4.80 ms | 8.73 ms | 19 323 req/s | 0 |

† measured at a throttled **8** workers; at the full 50 it collapses outright —
ephemeral-port exhaustion (`can't assign requested address`), p99 **1.8 s**,
thousands of failed connects. That collapse is itself the lesson.

**Why pooling wins (~46× throughput, ~6× lower p50):** every query in
conn-per-request mode pays a full TCP handshake + a **new backend process fork**
+ SCRAM auth before it can run — tens of millilliseconds and a kernel socket that
lingers in `TIME_WAIT`. A pool pays that **once per connection** and then reuses
warm backends, so the query cost is all that's left. This is the single most
cost-effective change after indexing: one client-side setting, no schema change.

**Why PgBouncer is *slower* here — and why we still want it in production.**
At one already-pooled client, PgBouncer is just an extra network hop, so its
median is higher (2.15 vs 1.29 ms) — confirmed across reps (pool 1.23–1.37 ms vs
PgBouncer 1.77–2.01 ms). Its value isn't latency at one client; it's **fan-in**:
the T9 service runs *many* app instances, and N instances × a 20-conn pool would
open far past Postgres's `max_connections`. PgBouncer in **transaction** mode
funnels all of them onto a small fixed set of server connections
(`default_pool_size=20`), bounding backend memory and protecting the primary.
(Its bounded server concurrency even gave a comparable-or-tighter p99 in one rep
— a smoother tail at the cost of median.) So: **PgBouncer is a scalability/
safety valve, not a latency optimisation** — reported as measured, not sold as a
speedup.

---

## Experiment 4 — Read replica (read offload win)

Streaming hot standby built by `pg_basebackup -R` (verified: primary shows
`walreceiver … streaming`, replica `pg_is_in_recovery = t`, rejects writes).
We run `GetImage` while a 16-worker **writer** hammers the primary (~5 000
updates/s), once against the primary, once against the replica.

| read target | p50 | p95 | p99 | read throughput |
|-------------|----:|----:|----:|---------------:|
| PRIMARY (also serving writes) | 1.985 ms | 3.767 ms | 5.392 ms | 22 879 req/s |
| **REPLICA** | 1.611 ms | 2.507 ms | **3.424 ms** | **29 371 req/s** |

**Why:** the primary is spending CPU, buffer space and lock/WAL bandwidth on the
write stream *and* the reads; the replica only **applies** the already-computed
WAL (much cheaper than executing the writes) and serves reads, so reads see less
contention — **~36% tighter p99, ~28% more read throughput**. The gain scales
with write pressure (bigger separation under heavier writes). For T9 this is the
right shape: 2 000 reads vs 50 writes means read traffic can be scaled out across
replicas while the primary owns the 50 writes/s, at the cost of **replication lag**
(async → reads can be a few ms stale; fine for image metadata, not for
read-your-own-write flows, which should pin to the primary).

---

## Verdict — what actually moves p99 for T9

| lever | effect on query latency | keep it? |
|-------|-------------------------|----------|
| **Index** (`owner_id, id DESC` partial) | `ListImages` p99 **24.7 s → 12 ms**; makes the SLO reachable | ✅ **essential** |
| **Connection pool** | GetImage **785 → 36 339 req/s**, p50 **7.7 → 1.3 ms** | ✅ **essential** |
| **Read replica** | read p99 **−36%** under write load, read throughput **+28%** | ✅ for read scale-out |
| **Partitioning** `HASH(id)` | GetImage ~neutral, `ListImages` **worse** (fan-out) | ❌ not yet — operational only |
| **PgBouncer** | +median at one client; enables many-client fan-in | ◻️ for scale, not speed |

**One-line takeaway:** the two changes that actually buy the p99 < 100 ms SLO at
20M rows are the **composite partial index** (turns a 20M-row Seq-Scan+Sort into a
24-page index read) and **connection pooling** (reuses warm backends instead of
forking one per query); a **read replica** adds headroom by offloading the 2 000
reads from the write primary; **`HASH(id)` partitioning does not help latency** at
this size and hurts `ListImages`, so it stays an operational tool for later; and
**PgBouncer** earns its place as a connection fan-in valve, not a speed-up — each
claim backed by its own before/after row, nothing rounded up.
