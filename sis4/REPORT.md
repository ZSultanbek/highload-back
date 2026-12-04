# SIS #4 — Scale-Out, Resilience, and Bottleneck Analysis

**Service:** T9 Image Hosting — image *metadata* service (continuing SIS #2 protocol/idempotency and SIS #3 Postgres indexing/pooling).
**Target workload:** ~20M metadata rows, **2 000 read RPS / 50 write RPS**, SLO **p99 < 100 ms**.
**Stack deployed on Kubernetes (Minikube v1.39 / K8s v1.37 + `metrics-server`):**
Go 1.26 `image-api` (HPA 1→6 pods) + Go `image-worker` (2 pods) + PostgreSQL 18 (SIS #3 partial composite index) + Redis 7 + Apache Kafka 3.9.0 (KRaft).

As in SIS #2 and SIS #3, every mechanism is **measured live inside the cluster** rather than assumed, and every trade-off or non-win is reported plainly with its root cause. Raw numbers live in [`RESULTS.md`](./RESULTS.md).

---

## 1. Architecture Overview

```text
                      ┌─────────────────────────────────────────────┐
                      │         Kubernetes Cluster (ns: sis4)       │
                      │                                             │
  loadtest-runner ────┼─► Service: image-api:8080 (L4 kube-proxy)   │
                      │          │                                  │
                      │          ▼  HPA (min 1, max 6, CPU 50%)     │
                      │   ┌────────────────────────────┐            │
                      │   │ image-api (1..6 pods)      │            │
                      │   │ • Token-bucket rate limit  │            │
                      │   │ • Read / Write bulkheads   │            │
                      │   │ • Singleflight + CBs       │            │
                      │   └───┬──────────┬──────────┬──┘            │
                      │       │          │          │               │
                      │  cache-aside   R/W SQL   publish            │
                      │  (fail-open)  (pgxpool) (idempotent)        │
                      │       ▼          ▼          ▼               │
                      │   ┌───────┐ ┌─────────┐ ┌───────────┐       │
                      │   │ Redis │ │Postgres │ │   Kafka   │       │
                      │   │  (7)  │ │  (18)   │ │  (KRaft)  │       │
                      │   └───▲───┘ └────▲────┘ │6p + 3p DLQ│       │
                      │       │          │      └─────┬─────┘       │
                      │   invalidate  MarkReady       │ consume     │
                      │       │          │            ▼             │
                      │   ┌───┴──────────┴───────────────┐          │
                      │   │ image-worker (2 pods, 16 thr)│          │
                      │   │ • Async EXIF / thumb work    │          │
                      │   │ • Retry + jitter → DLQ       │          │
                      │   └──────────────────────────────┘          │
                      └─────────────────────────────────────────────┘
```

---

## 2. Caching (Redis) — Where It Wins and Where It Doesn't

Implementation (`internal/cache/redis.go`):
- **Cache-aside** on `GetImage(id)` with **TTL jitter** (`60s ± 10s`) to prevent synchronized cache avalanches.
- **Negative caching** (`__NOT_FOUND__` sentinel, `10s` TTL) so repeated 404 probes (including the 5% soft-deleted rows) do not penetrate to Postgres. Verified: 1st request `X-Cache: MISS`, 2nd request `X-Cache: NEG_HIT`.
- **Singleflight** (`golang.org/x/sync/singleflight`) per-pod coalescing on cache misses to absorb stampedes when a hot key expires (`cache_singleflight_shared` coalesced 567 concurrent misses in the 10 s rotating cold-key test, and unit-tested 25→1 DB load).
- **Explicit invalidation** on `DELETE /v1/images/{id}` and when `image-worker` transitions `PENDING → READY`.

### Measured impact at T9 target rate (`2 000 RPS`, 1 pod, 80/20 hot-set)

| mode | throughput | p50 | p95 | p99 | hit rate | Postgres queries (incl. warmup) |
|------|-----------:|----:|----:|----:|---------:|--------------------------------:|
| **Cache OFF** (`bypass_cache=1`) | 1 999.0 RPS | 0.38 ms | 1.15 ms | 12.48 ms | 0.0% | **43 372** (100%) |
| **Cache ON** (Redis) | 1 999.5 RPS | **0.33 ms** | **1.04 ms** | **10.79 ms** | **80.4%** | **11 741** (−76.5% overall / **5.1× fewer** steady-state) |

### Honest nuance: why single-pod saturation looks flat — and why caching is still essential
At **1-pod saturation** (40 closed-loop workers), Cache ON achieved `5 699 RPS` vs Cache OFF `5 990 RPS` — slightly *slower*! That is not a bug; it is a real bottleneck insight:
1. With `200k` rows fitting inside Postgres `shared_buffers=256MB` on the same host, a single warm PK probe takes ~0.3 ms.
2. Inside a single `250m`-limited API pod, the CPU cost of a Redis round-trip + JSON unmarshal + fallback on 20% misses equals or slightly exceeds a direct `pgx` binary query — so **API pod CPU** is the single-pod ceiling.
3. **The win is horizontal scalability (Postgres offload).** When HPA scales `image-api` to 5 pods (~18–21k RPS in Experiment 4):
   - At **87.2% cache hit rate**, **Postgres used only `270m` CPU** (27% of its 1-core limit) while Redis handled ~15k hits/s in `167m` CPU.
   - In an earlier diagnostic pass where a 30 ms Redis timeout tripped under CFS throttling (dropping hit rate to ~33%), **Postgres spiked to `808m` CPU** (`3.0×` higher DB CPU) at the same throughput.
   - At production scale (20M rows / 4.3 GB heap from SIS #3, where the full table does *not* fit in `shared_buffers`), Redis absorbs the hot set so Postgres stays disk-quiet while stateless API pods scale out.

---

## 3. Asynchronous Processing (Apache Kafka)

Upload post-processing (EXIF parsing, dimension extraction, thumbnail/WebP generation, checksum verification) is CPU/IO-heavy and does not belong on the synchronous HTTP upload path.

- `POST /v1/images` persists the metadata row idempotently (`idempotency_keys` + `images`, `status=PENDING`), publishes an `image.uploaded` event keyed by `owner_id` to Kafka topic `image.events` (6 partitions, idempotent producer `acks=all`), and returns `201 Created`.
- Two `image-worker` pods in consumer group `image-processors` consume all 6 partitions (measured split: **29 630 vs 30 662 events — 49.1% / 50.9%**), simulate 25 ms of post-processing work, idempotently execute `UPDATE images SET status=READY, width=..., height=... WHERE id=$1 AND status=PENDING`, and invalidate Redis `img:<id>`.

### Measured sync vs async upload comparison

| mode | offered / achieved | HTTP p50 | HTTP p95 | HTTP p99 | async convergence (`PENDING → READY`) |
|------|-------------------:|---------:|---------:|---------:|--------------------------------------:|
| **Sync (`?sync=1`, 25 ms inline)** | 20 workers → **710.5 RPS** | 27.80 ms | 30.76 ms | 34.68 ms | immediate (inline) |
| **Async (Kafka, 200 RPS = 4× T9)** | 200.1 RPS (0% err) | **0.74 ms** (−37×) | **1.51 ms** (−20×) | **2.80 ms** (−12×) | **200/200 READY**, avg **65.3 ms** e2e |
| **Async (Kafka, 500 RPS = 10× T9, 1 pod)** | 500.2 RPS (see §4) | **0.73 ms** | **1.75 ms** | **7.13 ms** | **200/200 READY**, avg **65.7 ms** e2e |

### Retry + Dead-Letter Queue (DLQ) verification
Uploading a poisoned payload (`content_type: "image/corrupt"`) failed deterministically in `image-worker`, retried twice with exponential backoff + full jitter (3 attempts total, `worker_retries` incremented by 2 per poison event), and was routed to `image.events.dlq` (3 partitions) with failure reason, timestamp, and worker pod name — verified directly with `kafka-console-consumer.sh`. Bad payloads never block partition progress.

---

## 4. Resilience Patterns & Chaos Verification

| pattern | scope | verified behavior |
|---------|-------|-------------------|
| **Circuit Breaker** (Closed/Open/Half-Open) | Redis, Postgres, Kafka | Live Redis outage (`replicas=0`): tripped `open` after 5 errors, **fail-open to Postgres**, **0 HTTP 5xx across 26 955 requests** (`p99 = 1.93 ms`). Auto-recovered `half-open → closed` once Redis returned (`hit%` bounced back `0% → 27.3%` within one 5 s window). Postgres breaker also activated during 500 write RPS fsync stall on 1 pod, fast-failing excess calls (`503` in <1 ms) instead of letting goroutines pile up. |
| **Token-Bucket Rate Limiter** | Per-pod HTTP ingress | Configured at `400 RPS / burst 50` under 40 closed-loop workers (**14 018 RPS** offered): admitted **5 696 `2xx`** (~400 RPS incl. 5% 404s), shed **204 262 `429`** (`p50=0.29 ms`, `p95=1.45 ms`), **`0` 5xx**, **`0` DB errors**, Postgres saw only `1 464` queries. |
| **Bulkheads** | Read (`200`) vs Write (`50`) semaphores | Separate concurrency pools isolate upload bursts from the 2 000 RPS `GetImage` read path (`TestBulkheadIsolatesConcurrency`). |
| **Timeouts + Retry w/ Jitter** | Per-dependency deadlines + worker retries | Bounds tail stalls; full jitter avoids synchronized retry storms. |
| **Graceful Drain + Probes** | `/healthz`, `/readyz`, `preStop: sleep 2` | `/readyz` checks Postgres only (never evicts API pods during a Redis/Kafka degradation since both degrade gracefully); `preStop` + `srv.Shutdown` enables zero-error rolling restarts & HPA scale-down. |

---

## 5. Kubernetes HPA Scale-Out & Bottleneck Analysis

Experiment 4 ran a **150 s mixed T9 load test** (92% `GetImage`, 5% `ListImages`, 3% async `POST /v1/images`, 60 closed-loop workers — **1 771 037 total requests, `0` 5xx**) starting from 1 `image-api` pod (`requests: 100m`, `limits: 250m`, HPA target `50%` CPU, `min=1, max=6`).

### Observed scaling curve
- **`t=0..60s` (1 pod):** Throughput plateaued at **`4 565 – 5 230 RPS`**, `p50 = 1.44–1.57 ms`, **`p95 = 75.6–90.0 ms`**, **`p99 = 82.3–94.5 ms`**. Pod CPU was pegged at **`239m / 250m`**.
- **`t=60..80s` (HPA reacts: `1 → 4 → 5` pods):** Once `metrics-server` published the 60 s window (`239%/50%`), HPA scaled `1 → 4 → 5` pods (and later `6` at `maxReplicas`).
- **`t=80..140s` (5 pods active):**
  - Throughput surged **3.7×** from `~5 000 RPS` → **`18 700 RPS`** mixed (**`26 652 RPS`** pure GET in Exp 4b — **13× T9's 2 000 RPS target**).
  - Median latency dropped **6×** (`1.55 ms → 0.24 ms`).
  - **`p95` collapsed 10× (`76 ms → 7.1–15.7 ms`)**, moving comfortably inside the 100 ms SLO.

### Five Concrete Bottlenecks Identified (Ranked by Impact)

#### Bottleneck 1 — Container CPU Limit CFS Throttling (Primary Single-Pod Tail Latency Driver)
- **Evidence:** On 1 pod (`limits.cpu: 250m`), `p50` was `1.5 ms` while `p95/p99` sat rigidly at **`75–94 ms`** — matching Linux's **100 ms CFS quota period** (`25 ms` active CPU + `75 ms` forced sleep).
- **Secondary failure mode discovered live:** In our first run with `REDIS_TIMEOUT_MS=30`, those 75 ms CFS pauses starved goroutines mid-Redis-call, causing **false-positive Redis client timeouts** that tripped the Redis circuit breaker Open and dropped cache hit rate from 80% → 33%, spiking Postgres CPU 3× (`270m → 808m`). Raising `REDIS_TIMEOUT_MS=100` eliminated false trips immediately.
- **Mitigation:** In production, either remove hard CPU limits on latency-sensitive Go API pods (keep `requests.cpu` for scheduling + HPA, rely on CPU shares) or set `limits.cpu` ≥ 4× `requests.cpu` and keep downstream timeouts comfortably above one CFS period (100 ms).

#### Bottleneck 2 — HPA Scale-Up Reaction Lag (~60–70 seconds)
- **Evidence:** Load started at `t=0s`, but HPA showed `cpu: <unknown>/50%` until `t=60s` (default 60 s `metrics-server` metric resolution on a freshly started pod + 15 s HPA controller sync loop), leaving the single pod throttled at `p95 ~80 ms` for a full minute before new pods served traffic at `t=70s`.
- **Mitigation:** Never run `minReplicas: 1` in production (use `minReplicas: 2–3` for both HA and burst headroom), lower `metrics-server` `--metric-resolution=15s`, and for sharp traffic spikes scale on **request rate / in-flight concurrency** via Prometheus Adapter / KEDA rather than lagging CPU utilization alone.

#### Bottleneck 3 — L4 `kube-proxy` Keep-Alive Connection Pinning (Uneven Pod Load)
- **Evidence:** During the 150 s HPA ramp, the original pod (`lbrfl`) served **923 164 requests (`249m` CPU)** while newer pod `p2k2z` served only **84 902 requests (`114m` CPU)**. Even with 5 already-ready pods in Experiment 4b, persistent HTTP/1.1 keep-alive had a **`2.79×` max/min skew** (`112 554` vs `40 280` reqs). `CloseIdleConnections()` only partially reduced skew (`2.21×`) because busy closed-loop workers rarely leave sockets idle.
- **Root cause:** Kubernetes `ClusterIP` Services load-balance at **L4 (TCP connection setup)** via iptables/IPVS; once a keep-alive TCP socket connects to Pod A, every subsequent HTTP/1.1 (or HTTP/2 gRPC) request on that socket sticks to Pod A until the socket closes.
- **Mitigation:** Put an **L7 load balancer** (Envoy / NGINX Ingress / Gateway API / service mesh) in front of `image-api`, or enforce server-side `MaxRequestsPerConnection` / HTTP/2 `MaxConnectionAge` so clients rebalance onto newly scaled pods within seconds.

#### Bottleneck 4 — Single-Node Postgres Write & Cache-Miss Ceiling (Next Bottleneck Past 6 API Pods)
- **Evidence:** At 5 API pods (~18.5k mixed RPS, 87% cache hit rate), Postgres used `270m` CPU, Redis used `167m` CPU, and Kafka used `87m` CPU. When cache hit rate dropped to 33% (Pass 1), Postgres jumped to **`808m / 1000m` CPU** — hitting saturation before Redis or Kafka. On the write path (`upload-ASYNC-500`), 500 concurrent writes/s with `synchronous_commit=on` + worker `MarkReady` updates hit WAL fsync latency spikes >500 ms on 1 pod.
- **Mitigation:** Combine SIS #3 and SIS #4:
  1. Keep Redis hit rate high (cache `GetImage` + short-TTL owner list cache if `ListImages` grows).
  2. Route cache-miss reads and `ListImages` to **Postgres read replicas** (SIS #3 Exp 4: −36% read p99 under write load) behind **PgBouncer** transaction pooling so `6..50` API pods × `PG_MAX_CONNS=15` never exhaust `max_connections`.
  3. Batch worker `MarkReady` updates or tune `commit_delay` if write RPS climbs past ~500 RPS.

#### Bottleneck 5 — Async Worker Concurrency vs Burst Upload Rate & Partition Count
- **Evidence:** Two `image-worker` pods with `WORKER_CONCURRENCY=16` and `25 ms` work have a theoretical drain rate of `2 × 16 / 0.025 s = 1 280 msg/s` (25× T9's 50 write RPS). During the Pass-1 unthrottled 3 800 RPS burst, consumer lag briefly grew to ~1.5 s until the queue drained; with 6 partitions on `image.events`, `image-worker` can scale horizontally up to **6 replicas** (1 partition per pod) via KEDA on Kafka consumer lag before needing more partitions.

---

## 6. Summary Verdict

| requirement | implementation | measured proof |
|-------------|----------------|----------------|
| **Caching** | Redis 7 cache-aside, TTL jitter, negative caching, `singleflight`, invalidation | **80.4% hit rate** at 2k RPS (**5.1× fewer DB queries**); cuts Postgres CPU **3.0×** (`808m → 270m`) at ~19k RPS; 404 `NEG_HIT` verified; 567 concurrent cold misses coalesced. |
| **Async processing (Kafka)** | Apache Kafka 3.9 KRaft (`image.events` 6p + `image.events.dlq` 3p) + 2 `image-worker` pods | Upload HTTP **p50 `27.8 → 0.74 ms` (−37×)**, **p99 `34.7 → 2.80 ms` (−12×)**; **200/200** `PENDING→READY` in **65.3 ms** avg; poison pill retried & routed to DLQ; 49/51% partition balance. |
| **Resilience patterns** | Circuit breakers (Redis/DB/Kafka), token-bucket rate limiter, R/W bulkheads, timeouts, jittered retries | Live Redis outage (`replicas=0`): **0% 5xx** across 26 955 reqs, auto-recovery `open→closed`. Rate limiter shed 204k excess reqs at `p95=1.45 ms` with **0 DB errors**. |
| **Kubernetes + HPA** | Full K8s manifests + `metrics-server` + `autoscaling/v2` HPA (`1→6` pods, 50% CPU) | Live scale-out **`1 → 4 → 5 → 6` pods**: throughput **3.7×** (`~5k → 18.7k` mixed RPS, `26.6k` GET RPS), **`p95` 10× lower (`76 → 7.1 ms`)**, **0 HTTP 5xx** across 1.77M requests. |
| **Bottleneck analysis** | Correlated `loadtest`, `/stats`, `kubectl get hpa`, `kubectl top pods` | Quantified 5 ranked bottlenecks: CFS CPU throttling (and its cascading false-timeout effect on CBs), 60 s HPA reaction lag, L4 kube-proxy keep-alive skew (2.79×), Postgres miss/write ceiling, and Kafka worker partition scaling. |
