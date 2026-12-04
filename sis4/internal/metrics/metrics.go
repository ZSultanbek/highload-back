package metrics

import (
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"sync/atomic"
)

// Registry holds lock-free operational counters exposed at /metrics (Prometheus text)
// and /stats (JSON) for load-test telemetry and bottleneck analysis.
type Registry struct {
	PodName string

	HTTPRequestsTotal   atomic.Int64
	HTTP2xx             atomic.Int64
	HTTP4xx             atomic.Int64
	HTTP429             atomic.Int64
	HTTP5xx             atomic.Int64
	HTTP503             atomic.Int64
	InFlightReads       atomic.Int64
	InFlightWrites      atomic.Int64

	CacheHits           atomic.Int64
	CacheMisses         atomic.Int64
	CacheNegHits        atomic.Int64
	CacheErrors         atomic.Int64
	CacheSingleflight   atomic.Int64
	CacheBypassed       atomic.Int64

	DBQueries           atomic.Int64
	DBErrors            atomic.Int64

	KafkaProduced       atomic.Int64
	KafkaProduceErrors  atomic.Int64

	RateLimited         atomic.Int64
	BulkheadRejected    atomic.Int64
	CBRedisOpenRejects  atomic.Int64
	CBDBOpenRejects     atomic.Int64
	CBKafkaOpenRejects  atomic.Int64

	// Worker-side counters
	WorkerProcessed     atomic.Int64
	WorkerRetries       atomic.Int64
	WorkerDLQ           atomic.Int64
	WorkerLagMsSum      atomic.Int64
	WorkerLagSamples    atomic.Int64

	// Dynamic state snapshots updated by callers
	CBRedisState atomic.Int32 // 0=closed, 1=open, 2=half-open
	CBDBState    atomic.Int32
	CBKafkaState atomic.Int32
}

func New() *Registry {
	pod := os.Getenv("POD_NAME")
	if pod == "" {
		pod, _ = os.Hostname()
	}
	return &Registry{PodName: pod}
}

type Snapshot struct {
	PodName            string  `json:"pod_name"`
	HTTPRequestsTotal  int64   `json:"http_requests_total"`
	HTTP2xx            int64   `json:"http_2xx"`
	HTTP4xx            int64   `json:"http_4xx"`
	HTTP429            int64   `json:"http_429"`
	HTTP5xx            int64   `json:"http_5xx"`
	HTTP503            int64   `json:"http_503"`
	InFlightReads      int64   `json:"in_flight_reads"`
	InFlightWrites     int64   `json:"in_flight_writes"`
	CacheHits          int64   `json:"cache_hits"`
	CacheMisses        int64   `json:"cache_misses"`
	CacheNegHits       int64   `json:"cache_neg_hits"`
	CacheHitRatio      float64 `json:"cache_hit_ratio"`
	CacheErrors        int64   `json:"cache_errors"`
	CacheSingleflight  int64   `json:"cache_singleflight_shared"`
	CacheBypassed      int64   `json:"cache_bypassed"`
	DBQueries          int64   `json:"db_queries"`
	DBErrors           int64   `json:"db_errors"`
	KafkaProduced      int64   `json:"kafka_produced"`
	KafkaProduceErrors int64   `json:"kafka_produce_errors"`
	RateLimited        int64   `json:"rate_limited"`
	BulkheadRejected   int64   `json:"bulkhead_rejected"`
	CBRedisState       string  `json:"cb_redis_state"`
	CBDBState          string  `json:"cb_db_state"`
	CBKafkaState       string  `json:"cb_kafka_state"`
	WorkerProcessed    int64   `json:"worker_processed"`
	WorkerRetries      int64   `json:"worker_retries"`
	WorkerDLQ          int64   `json:"worker_dlq"`
	WorkerAvgLagMs     float64 `json:"worker_avg_lag_ms"`
}

func stateStr(v int32) string {
	switch v {
	case 1:
		return "open"
	case 2:
		return "half-open"
	default:
		return "closed"
	}
}

func (r *Registry) Snapshot() Snapshot {
	hits := r.CacheHits.Load() + r.CacheNegHits.Load()
	misses := r.CacheMisses.Load()
	var ratio float64
	if hits+misses > 0 {
		ratio = float64(hits) / float64(hits+misses)
	}
	var avgLag float64
	if samples := r.WorkerLagSamples.Load(); samples > 0 {
		avgLag = float64(r.WorkerLagMsSum.Load()) / float64(samples)
	}
	return Snapshot{
		PodName:            r.PodName,
		HTTPRequestsTotal:  r.HTTPRequestsTotal.Load(),
		HTTP2xx:            r.HTTP2xx.Load(),
		HTTP4xx:            r.HTTP4xx.Load(),
		HTTP429:            r.HTTP429.Load(),
		HTTP5xx:            r.HTTP5xx.Load(),
		HTTP503:            r.HTTP503.Load(),
		InFlightReads:      r.InFlightReads.Load(),
		InFlightWrites:     r.InFlightWrites.Load(),
		CacheHits:          r.CacheHits.Load(),
		CacheMisses:        r.CacheMisses.Load(),
		CacheNegHits:       r.CacheNegHits.Load(),
		CacheHitRatio:      ratio,
		CacheErrors:        r.CacheErrors.Load(),
		CacheSingleflight:  r.CacheSingleflight.Load(),
		CacheBypassed:      r.CacheBypassed.Load(),
		DBQueries:          r.DBQueries.Load(),
		DBErrors:           r.DBErrors.Load(),
		KafkaProduced:      r.KafkaProduced.Load(),
		KafkaProduceErrors: r.KafkaProduceErrors.Load(),
		RateLimited:        r.RateLimited.Load(),
		BulkheadRejected:   r.BulkheadRejected.Load(),
		CBRedisState:       stateStr(r.CBRedisState.Load()),
		CBDBState:          stateStr(r.CBDBState.Load()),
		CBKafkaState:       stateStr(r.CBKafkaState.Load()),
		WorkerProcessed:    r.WorkerProcessed.Load(),
		WorkerRetries:      r.WorkerRetries.Load(),
		WorkerDLQ:          r.WorkerDLQ.Load(),
		WorkerAvgLagMs:     avgLag,
	}
}

func (r *Registry) ServeJSON(w http.ResponseWriter, _ *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(r.Snapshot())
}

func (r *Registry) ServePrometheus(w http.ResponseWriter, _ *http.Request) {
	w.Header().Set("Content-Type", "text/plain; version=0.0.4")
	s := r.Snapshot()
	fmt.Fprintf(w, "image_http_requests_total{pod=%q} %d\n", s.PodName, s.HTTPRequestsTotal)
	fmt.Fprintf(w, "image_http_responses_total{pod=%q,class=\"2xx\"} %d\n", s.PodName, s.HTTP2xx)
	fmt.Fprintf(w, "image_http_responses_total{pod=%q,class=\"4xx\"} %d\n", s.PodName, s.HTTP4xx)
	fmt.Fprintf(w, "image_http_responses_total{pod=%q,class=\"429\"} %d\n", s.PodName, s.HTTP429)
	fmt.Fprintf(w, "image_http_responses_total{pod=%q,class=\"5xx\"} %d\n", s.PodName, s.HTTP5xx)
	fmt.Fprintf(w, "image_cache_hits_total{pod=%q} %d\n", s.PodName, s.CacheHits)
	fmt.Fprintf(w, "image_cache_misses_total{pod=%q} %d\n", s.PodName, s.CacheMisses)
	fmt.Fprintf(w, "image_cache_neg_hits_total{pod=%q} %d\n", s.PodName, s.CacheNegHits)
	fmt.Fprintf(w, "image_cache_errors_total{pod=%q} %d\n", s.PodName, s.CacheErrors)
	fmt.Fprintf(w, "image_cache_singleflight_shared_total{pod=%q} %d\n", s.PodName, s.CacheSingleflight)
	fmt.Fprintf(w, "image_db_queries_total{pod=%q} %d\n", s.PodName, s.DBQueries)
	fmt.Fprintf(w, "image_db_errors_total{pod=%q} %d\n", s.PodName, s.DBErrors)
	fmt.Fprintf(w, "image_kafka_produced_total{pod=%q} %d\n", s.PodName, s.KafkaProduced)
	fmt.Fprintf(w, "image_kafka_produce_errors_total{pod=%q} %d\n", s.PodName, s.KafkaProduceErrors)
	fmt.Fprintf(w, "image_resilience_rate_limited_total{pod=%q} %d\n", s.PodName, s.RateLimited)
	fmt.Fprintf(w, "image_resilience_bulkhead_rejected_total{pod=%q} %d\n", s.PodName, s.BulkheadRejected)
	fmt.Fprintf(w, "image_circuit_breaker_state{pod=%q,dep=\"redis\"} %d\n", s.PodName, r.CBRedisState.Load())
	fmt.Fprintf(w, "image_circuit_breaker_state{pod=%q,dep=\"postgres\"} %d\n", s.PodName, r.CBDBState.Load())
	fmt.Fprintf(w, "image_circuit_breaker_state{pod=%q,dep=\"kafka\"} %d\n", s.PodName, r.CBKafkaState.Load())
	fmt.Fprintf(w, "image_worker_processed_total{pod=%q} %d\n", s.PodName, s.WorkerProcessed)
	fmt.Fprintf(w, "image_worker_retries_total{pod=%q} %d\n", s.PodName, s.WorkerRetries)
	fmt.Fprintf(w, "image_worker_dlq_total{pod=%q} %d\n", s.PodName, s.WorkerDLQ)
	fmt.Fprintf(w, "image_worker_avg_lag_ms{pod=%q} %.2f\n", s.PodName, s.WorkerAvgLagMs)
}
