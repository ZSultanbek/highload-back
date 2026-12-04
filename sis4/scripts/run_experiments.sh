#!/usr/bin/env bash
set -euo pipefail

CTX="${KUBE_CONTEXT:-sis4}"
NS="${KUBE_NAMESPACE:-sis4}"
API_URL="http://image-api.${NS}.svc.cluster.local:8080"

k() { kubectl --context="$CTX" -n "$NS" "$@"; }

ensure_runner() {
  k delete pod loadtest-runner --ignore-not-found >/dev/null 2>&1 || true
  k run loadtest-runner \
    --image=sis4-image-service:latest \
    --image-pull-policy=Never \
    --restart=Never \
    --overrides='{"spec":{"containers":[{"name":"loadtest-runner","image":"sis4-image-service:latest","imagePullPolicy":"Never","command":["sleep","3600"],"resources":{"requests":{"cpu":"200m","memory":"128Mi"},"limits":{"cpu":"1500m","memory":"512Mi"}}}]}}'
  k wait --for=condition=Ready pod/loadtest-runner --timeout=60s
}

lt() {
  k exec loadtest-runner -- /usr/local/bin/loadtest -url="$API_URL" "$@"
}

echo "=== Ensuring fresh in-cluster loadtest-runner pod ==="
ensure_runner

echo "=== Pinning image-api to 1 replica for controlled Experiments 1-3 ==="
k delete hpa image-api-hpa --ignore-not-found >/dev/null
k scale deploy/image-api --replicas=1
k rollout restart deploy/image-api >/dev/null
k rollout status deploy/image-api --timeout=60s

echo ""
echo "================================================================"
echo "EXPERIMENT 1: CACHING (Redis Cache-Aside + Singleflight + NegCache)"
echo "================================================================"
k exec deploy/redis -- redis-cli FLUSHALL >/dev/null

echo "--- 1a. T9 target read rate (2000 RPS): Cache OFF vs Cache ON ---"
lt -mode=get -bypass-cache=true  -duration=20s -warmup=3s -concurrency=32 -rps=2000 -report-every=0 -label="get-2k-cache-OFF"
echo "Stats after Cache OFF:"
k exec loadtest-runner -- curl -s "${API_URL}/stats" ; echo ""

# Pre-warm hot keys (2000 keys) via 5s warmup then measure 20s at 2000 RPS
lt -mode=get -bypass-cache=false -duration=20s -warmup=5s -concurrency=32 -rps=2000 -report-every=0 -label="get-2k-cache-ON"
echo "Stats after Cache ON:"
k exec loadtest-runner -- curl -s "${API_URL}/stats" ; echo ""

echo "--- 1b. Saturation GET (40 closed-loop workers, 1 pod): Cache OFF vs Cache ON ---"
lt -mode=get -bypass-cache=true  -duration=15s -warmup=2s -concurrency=40 -report-every=0 -label="get-sat-cache-OFF"
lt -mode=get -bypass-cache=false -duration=15s -warmup=3s -concurrency=40 -report-every=0 -label="get-sat-cache-ON"

echo "--- 1c. Stampede protection (50 concurrent workers on rotating cold keys) ---"
k exec deploy/redis -- redis-cli FLUSHALL >/dev/null
lt -mode=stampede -duration=10s -warmup=1s -concurrency=50 -report-every=0 -label="get-stampede"
echo "Stats after Stampede:"
k exec loadtest-runner -- curl -s "${API_URL}/stats" ; echo ""

echo "--- 1d. Negative caching check (404 miss -> 404 NEG_HIT) ---"
k exec loadtest-runner -- curl -si "${API_URL}/v1/images/nonexistent-key-404" | grep -iE "HTTP/|X-Cache"
k exec loadtest-runner -- curl -si "${API_URL}/v1/images/nonexistent-key-404" | grep -iE "HTTP/|X-Cache"

echo ""
echo "================================================================"
echo "EXPERIMENT 2: ASYNC PROCESSING (Kafka) vs SYNC + DLQ"
echo "================================================================"
echo "--- 2a. Synchronous upload (?sync=1, 25ms inline work, 20 workers) ---"
lt -mode=upload-sync -duration=15s -warmup=2s -concurrency=20 -report-every=0 -label="upload-SYNC-20w"

echo "--- 2b. Asynchronous upload (Kafka image.events -> worker, 500 RPS = 10x T9 write spec) ---"
lt -mode=upload-async -duration=15s -warmup=2s -concurrency=20 -rps=500 -report-every=0 -label="upload-ASYNC-500"

echo "--- 2c. Poison-pill retry + DLQ verification ---"
k exec loadtest-runner -- curl -s -XPOST "${API_URL}/v1/images" \
  -H "Content-Type: application/json" \
  -d "{\"owner_id\":\"owner-000001\",\"content_type\":\"image/corrupt\",\"size_bytes\":12345,\"checksum\":\"bad\",\"idempotency_key\":\"poison-$(date +%s)\"}" ; echo ""
sleep 3
echo "Worker /stats across pods:"
for pod in $(k get pods -l app=image-worker -o jsonpath='{.items[*].metadata.name}'); do
  echo -n "$pod: "
  k exec "$pod" -- curl -s http://127.0.0.1:8081/stats ; echo ""
done
echo "Sample message from Kafka topic image.events.dlq:"
k exec deploy/kafka -- /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 --topic image.events.dlq \
  --from-beginning --max-messages 1 --timeout-ms 5000 2>/dev/null || true

echo ""
echo "================================================================"
echo "EXPERIMENT 3: RESILIENCE — LIVE REDIS OUTAGE & RATE LIMITING"
echo "================================================================"
echo "--- 3a. Live Redis outage (600 RPS; kill Redis at t=10s, restore at t=25s) ---"
lt -mode=get -duration=45s -warmup=4s -concurrency=30 -rps=600 -report-every=5s -label="chaos-redis-outage" &
LT_PID=$!
sleep 14
echo "[CHAOS t=10s] Scaling redis -> 0 replicas"
k scale deploy/redis --replicas=0
sleep 6
echo "[CHAOS t=16s] API /stats while Redis is down:"
k exec loadtest-runner -- curl -s "${API_URL}/stats" ; echo ""
sleep 9
echo "[CHAOS t=25s] Restoring redis -> 1 replica"
k scale deploy/redis --replicas=1
k rollout status deploy/redis --timeout=60s
wait $LT_PID
echo "[CHAOS end] API /stats after Redis recovery:"
k exec loadtest-runner -- curl -s "${API_URL}/stats" ; echo ""

echo "--- 3b. Overload shedding (Rate Limiter 400 RPS/pod under 40 closed-loop workers) ---"
k set env deploy/image-api RATE_LIMIT_RPS=400 RATE_LIMIT_BURST=50 >/dev/null
k rollout status deploy/image-api --timeout=60s
lt -mode=get -duration=15s -warmup=2s -concurrency=40 -report-every=0 -label="resilience-ratelimit"
k exec loadtest-runner -- curl -s "${API_URL}/stats" ; echo ""
k set env deploy/image-api RATE_LIMIT_RPS=0 RATE_LIMIT_BURST=0 >/dev/null
k rollout status deploy/image-api --timeout=60s

echo ""
echo "================================================================"
echo "EXPERIMENT 4: KUBERNETES HPA SCALE-OUT & BOTTLENECK ANALYSIS"
echo "================================================================"
k delete hpa image-api-hpa --ignore-not-found >/dev/null
k scale deploy/image-api --replicas=1
k rollout status deploy/image-api --timeout=60s
k apply -f "$(dirname "$0")/../k8s/hpa.yaml"
sleep 15

echo "Initial HPA and Pod resources:"
k get hpa
k top pods || true

(
  for i in $(seq 1 16); do
    sleep 10
    echo "--- TELEMETRY t=$((i*10))s ---"
    k get hpa --no-headers
    k top pods --no-headers 2>/dev/null || true
  done
) &
WATCH_PID=$!

lt -mode=mix -duration=150s -warmup=5s -concurrency=60 -report-every=10s -recycle-conns=3s -label="hpa-scaleout-mix"
wait $WATCH_PID || true

echo ""
echo "--- 4b. L4 kube-proxy keep-alive pinning check (multi-pod, recycle=0 vs recycle=2s) ---"
lt -mode=get -duration=15s -warmup=2s -concurrency=24 -report-every=0 -recycle-conns=0 -label="lb-sticky-keepalive"
lt -mode=get -duration=15s -warmup=2s -concurrency=24 -report-every=0 -recycle-conns=2s -label="lb-recycled-conns"

echo ""
echo "Final HPA & Pod distribution:"
k get hpa
k get pods -o wide
k top pods || true
