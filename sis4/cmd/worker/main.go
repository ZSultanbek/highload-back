package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"syscall"
	"time"

	"github.com/ZSultanbek/highload-back/sis4/internal/cache"
	"github.com/ZSultanbek/highload-back/sis4/internal/db"
	"github.com/ZSultanbek/highload-back/sis4/internal/kafka"
	"github.com/ZSultanbek/highload-back/sis4/internal/metrics"
	"github.com/ZSultanbek/highload-back/sis4/internal/model"
	"github.com/ZSultanbek/highload-back/sis4/internal/resilience"
	"github.com/twmb/franz-go/pkg/kgo"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	reg := metrics.New()

	dsn := envStr("POSTGRES_DSN", "postgres://images:images@postgres:5432/images?sslmode=disable")
	redisAddr := envStr("REDIS_ADDR", "redis:6379")
	kafkaBrokers := envStr("KAFKA_BROKERS", "kafka:9092")
	topic := envStr("KAFKA_TOPIC", "image.events")
	dlqTopic := envStr("KAFKA_DLQ_TOPIC", "image.events.dlq")
	group := envStr("KAFKA_GROUP", "image-processors")
	metricsAddr := envStr("METRICS_ADDR", ":8081")
	workDuration := time.Duration(envInt("WORKER_PROCESS_MS", 25)) * time.Millisecond
	maxRetries := envInt("WORKER_MAX_RETRIES", 3)
	concurrency := envInt("WORKER_CONCURRENCY", 8)

	store, err := db.New(ctx, db.Config{
		DSN:          dsn,
		MaxConns:     int32(envInt("PG_MAX_CONNS", 10)),
		MinConns:     2,
		QueryTimeout: 2 * time.Second,
	}, reg)
	if err != nil {
		log.Fatalf("postgres init: %v", err)
	}
	defer store.Close()

	imgCache := cache.New(cache.Config{
		Addr:    redisAddr,
		Enabled: true,
		Timeout: 50 * time.Millisecond,
	}, reg)
	defer func() { _ = imgCache.Close() }()

	dlqProd, err := kafka.NewProducer(kafkaBrokers, dlqTopic, 2*time.Second, reg)
	if err != nil {
		log.Fatalf("dlq producer init: %v", err)
	}
	defer dlqProd.Close()

	consumer, err := kafka.NewConsumer(kafkaBrokers, group, topic)
	if err != nil {
		log.Fatalf("kafka consumer init: %v", err)
	}
	defer consumer.Close()

	// Observability server for healthz + /metrics + /stats
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"status":"ok"}`))
	})
	mux.HandleFunc("GET /metrics", reg.ServePrometheus)
	mux.HandleFunc("GET /stats", reg.ServeJSON)
	msrv := &http.Server{Addr: metricsAddr, Handler: mux}
	go func() {
		log.Printf("image-worker metrics on %s (pod=%s group=%s topic=%s concurrency=%d)", metricsAddr, reg.PodName, group, topic, concurrency)
		if err := msrv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Printf("metrics server error: %v", err)
		}
	}()

	sem := make(chan struct{}, concurrency)
	retryPolicy := resilience.RetryPolicy{
		MaxAttempts: maxRetries,
		BaseDelay:   30 * time.Millisecond,
		MaxDelay:    300 * time.Millisecond,
	}

	log.Printf("image-worker consuming from %s (dlq=%s, work=%s)", topic, dlqTopic, workDuration)
	for {
		fetches := consumer.PollFetches(ctx)
		if errs := fetches.Errors(); len(errs) > 0 {
			for _, fe := range errs {
				if errors.Is(fe.Err, context.Canceled) {
					goto shutdown
				}
				log.Printf("kafka fetch error (topic=%s part=%d): %v", fe.Topic, fe.Partition, fe.Err)
			}
			time.Sleep(250 * time.Millisecond)
			continue
		}

		var records []*kgo.Record
		fetches.EachRecord(func(r *kgo.Record) {
			records = append(records, r)
		})
		if len(records) == 0 {
			continue
		}

		// Process batch concurrently with bounded worker slots.
		done := make(chan struct{}, len(records))
		for _, rec := range records {
			sem <- struct{}{}
			go func(r *kgo.Record) {
				defer func() {
					<-sem
					done <- struct{}{}
				}()
				processRecord(ctx, r, store, imgCache, dlqProd, dlqTopic, workDuration, retryPolicy, reg)
			}(rec)
		}
		for range records {
			<-done
		}

		if err := consumer.CommitUncommittedOffsets(ctx); err != nil && !errors.Is(err, context.Canceled) {
			log.Printf("commit offsets warning: %v", err)
		}
	}

shutdown:
	log.Printf("image-worker shutting down gracefully...")
	shutCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_ = msrv.Shutdown(shutCtx)
}

func processRecord(
	ctx context.Context,
	rec *kgo.Record,
	store *db.Store,
	imgCache *cache.ImageCache,
	dlqProd *kafka.Producer,
	dlqTopic string,
	workDuration time.Duration,
	retryPolicy resilience.RetryPolicy,
	reg *metrics.Registry,
) {
	var ev model.ImageEvent
	if err := json.Unmarshal(rec.Value, &ev); err != nil {
		log.Printf("poison json at offset %d: %v -> DLQ", rec.Offset, err)
		_ = dlqProd.PublishDLQ(ctx, dlqTopic, model.DLQEvent{
			Reason:    fmt.Sprintf("invalid json: %v", err),
			FailedMs:  time.Now().UnixMilli(),
			WorkerPod: reg.PodName,
		})
		reg.WorkerDLQ.Add(1)
		return
	}

	err := retryPolicy.Do(ctx, func(attempt int) error {
		if attempt > 1 {
			reg.WorkerRetries.Add(1)
		}
		// Poison-pill hook for verifying retry + DLQ behavior end-to-end.
		if ev.ContentType == "image/corrupt" {
			return fmt.Errorf("corrupt image payload cannot be decoded")
		}

		// Simulate thumbnail / EXIF dimension extraction work off the API hot path.
		if workDuration > 0 {
			t := time.NewTimer(workDuration)
			select {
			case <-t.C:
			case <-ctx.Done():
				t.Stop()
				return ctx.Err()
			}
		}

		nowMs := time.Now().UnixMilli()
		// Deterministic dimensions derived from size_bytes for realistic metadata enrichment.
		w := int32(1280 + (ev.SizeBytes % 640))
		h := int32(720 + (ev.SizeBytes % 360))

		_, dbErr := store.MarkReady(ctx, ev.ImageID, w, h, nowMs)
		if dbErr != nil {
			return dbErr
		}
		// Invalidate Redis so subsequent reads pick up READY + width/height.
		imgCache.Invalidate(ctx, ev.ImageID)

		if ev.ProducedMs > 0 {
			lag := nowMs - ev.ProducedMs
			if lag < 0 {
				lag = 0
			}
			reg.WorkerLagMsSum.Add(lag)
			reg.WorkerLagSamples.Add(1)
		}
		reg.WorkerProcessed.Add(1)
		return nil
	})

	if err != nil {
		log.Printf("image %s failed after retries: %v -> DLQ (%s)", ev.ImageID, err, dlqTopic)
		if derr := dlqProd.PublishDLQ(ctx, dlqTopic, model.DLQEvent{
			Original:  ev,
			Reason:    err.Error(),
			FailedMs:  time.Now().UnixMilli(),
			WorkerPod: reg.PodName,
		}); derr != nil {
			log.Printf("DLQ publish failed for %s: %v", ev.ImageID, derr)
		}
		reg.WorkerDLQ.Add(1)
	}
}

func envStr(k, def string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return def
}

func envInt(k string, def int) int {
	if v := os.Getenv(k); v != "" {
		if n, err := strconv.Atoi(v); err == nil {
			return n
		}
	}
	return def
}
