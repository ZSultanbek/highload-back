# SIS #4 — Scale-Out and Resilience (T9 Image-Hosting Metadata)

Extends the T9 image **metadata** service from SIS #2/#3 (~20M rows, **2 000 read RPS / 50 write RPS**, **p99 < 100 ms**) with:
- **Caching** — Redis 7 cache-aside with TTL jitter, negative 404 caching, `singleflight` stampede protection, explicit invalidation, and fail-open fallback
- **Asynchronous processing** — Apache Kafka 3.9 (KRaft, 6 partitions) decoupling image upload post-processing (`PENDING → READY`) via a horizontally scalable consumer group (`image-worker`) with retries + Dead-Letter Queue (`image.events.dlq`)
- **Resilience patterns** — per-dependency circuit breakers (Redis, Postgres, Kafka), token-bucket rate limiting, read/write concurrency bulkheads, bounded timeouts, exponential backoff with full jitter, graceful shutdown
- **Kubernetes + HPA** — full K8s manifests deployed on Minikube with `metrics-server` and `autoscaling/v2` Horizontal Pod Autoscaler (`min=1, max=6, targetCPU=50%`)
- **Load testing & bottleneck analysis** — in-cluster Go load generator measuring cache offload, sync vs async upload, live Redis chaos outage, HPA scale-out curve, and L4 kube-proxy load-balancing skew

See [`REPORT.md`](./REPORT.md) for the bottleneck analysis and architectural trade-offs, and [`RESULTS.md`](./RESULTS.md) for the raw captured numbers.

## Layout

```text
cmd/
  api/            HTTP metadata API server (cache, Kafka publish, resilience, /metrics, /stats)
  worker/         Kafka consumer group worker (async post-processing, retry+jitter, DLQ, cache invalidation)
  loadtest/       O(1)-memory in-cluster load generator (get, stampede, upload-sync, upload-async, mix)
internal/
  model/          T9 Image record, Kafka ImageEvent / DLQEvent, ULID-like IDs, keyset cursors
  db/             pgxpool Postgres store (idempotent Create, Get, keyset List, MarkReady, Delete) + CB
  cache/          Redis cache-aside, TTL jitter, negative caching, singleflight, fail-open CB
  kafka/          franz-go idempotent producer + consumer group + DLQ producer
  resilience/     CircuitBreaker, TokenBucket, Bulkhead, RetryPolicy + race-tested unit tests
  metrics/        Lock-free atomic counters exposed as Prometheus (/metrics) and JSON (/stats)
  httpapi/        REST handlers, resilience middleware, /healthz, /readyz
sql/schema.sql    images table + SIS #3 composite partial index + idempotency_keys
k8s/              namespace, configmap, postgres, redis, kafka (KRaft + topic Job), api, worker, hpa, loadtest-job
scripts/
  seed.sh         seeds 200k rows across 10k owners (5% soft-deleted) into k8s Postgres
  run_experiments.sh  reproduces all 4 experiments (cache, Kafka+DLQ, chaos+ratelimit, HPA scale-out)
Dockerfile        multi-stage static Go build (image-api, image-worker, loadtest)
Makefile          one target per lifecycle step (scoped to --context=sis4)
```

## Quick Start

Prerequisites: Go 1.26+, Docker, `kubectl`, `minikube`.

```sh
# 1. Run unit tests (with race detector)
make test

# 2. Start isolated local Minikube cluster + enable metrics-server
make k8s-up

# 3. Build multi-binary image and load into Minikube
make image

# 4. Deploy Postgres, Redis, Kafka (KRaft + topics), image-api, image-worker, HPA
make deploy

# 5. Seed 200 000 image metadata rows
make seed

# 6. Check cluster & HPA status
make status

# 7. Run all 4 experiments (caching, Kafka+DLQ, Redis chaos + rate limit, HPA scale-out)
./scripts/run_experiments.sh

# 8. Tear down local Minikube profile when finished
make k8s-down
```

> All `Makefile` and script commands explicitly pass `--context=sis4` so they never interfere with any other `kubectl` context.
