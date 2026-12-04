# highload-back

Backend / high-load coursework deliverables.

| Dir | Topic |
|-----|-------|
| [`sis2/`](./sis2) | SIS #2 — Protocol implementation (gRPC vs REST/JSON) in Go, with idempotency, timeouts, retries, and latency/payload-size measurements. |
| [`sis3/`](./sis3) | SIS #3 — Database tuning (PostgreSQL 18): indexes, `EXPLAIN ANALYZE`, partitioning, read replica, and connection pooling (pgxpool + PgBouncer). |
| [`sis4/`](./sis4) | SIS #4 — Scale-out and resilience: Redis caching, Kafka async processing + DLQ, circuit breakers/rate-limiting/bulkheads, Kubernetes + HPA deployment, load testing, and bottleneck analysis. |

Context topic: **T9 — Image Hosting (metadata)** — upload images to S3-compatible
storage, serve by link, with a metadata service (~2000 RPS read / 50 RPS upload,
20M files, p99 metadata < 100 ms).
