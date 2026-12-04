package main

import (
	"context"
	"log"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"syscall"
	"time"

	"github.com/ZSultanbek/highload-back/sis4/internal/cache"
	"github.com/ZSultanbek/highload-back/sis4/internal/db"
	"github.com/ZSultanbek/highload-back/sis4/internal/httpapi"
	"github.com/ZSultanbek/highload-back/sis4/internal/kafka"
	"github.com/ZSultanbek/highload-back/sis4/internal/metrics"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	reg := metrics.New()

	addr := envStr("HTTP_ADDR", ":8080")
	dsn := envStr("POSTGRES_DSN", "postgres://images:images@postgres:5432/images?sslmode=disable")
	redisAddr := envStr("REDIS_ADDR", "redis:6379")
	cacheEnabled := envBool("CACHE_ENABLED", true)
	kafkaBrokers := envStr("KAFKA_BROKERS", "kafka:9092")
	kafkaTopic := envStr("KAFKA_TOPIC", "image.events")

	store, err := db.New(ctx, db.Config{
		DSN:             dsn,
		MaxConns:        int32(envInt("PG_MAX_CONNS", 15)),
		MinConns:        int32(envInt("PG_MIN_CONNS", 2)),
		QueryTimeout:    time.Duration(envInt("PG_TIMEOUT_MS", 500)) * time.Millisecond,
		CBFailThreshold: envInt("CB_DB_FAILS", 10),
		CBOpenTimeout:   time.Duration(envInt("CB_OPEN_MS", 5000)) * time.Millisecond,
	}, reg)
	if err != nil {
		log.Fatalf("postgres init: %v", err)
	}
	defer store.Close()

	// Wait briefly for Postgres on cold start in Kubernetes.
	for i := 0; i < 30; i++ {
		if err := store.Ping(ctx); err == nil {
			break
		}
		time.Sleep(500 * time.Millisecond)
	}

	imgCache := cache.New(cache.Config{
		Addr:            redisAddr,
		Enabled:         cacheEnabled,
		TTL:             time.Duration(envInt("CACHE_TTL_SEC", 60)) * time.Second,
		TTLJitter:       time.Duration(envInt("CACHE_TTL_JITTER_SEC", 10)) * time.Second,
		NegativeTTL:     time.Duration(envInt("CACHE_NEG_TTL_SEC", 10)) * time.Second,
		Timeout:         time.Duration(envInt("REDIS_TIMEOUT_MS", 30)) * time.Millisecond,
		CBFailThreshold: envInt("CB_REDIS_FAILS", 5),
		CBOpenTimeout:   time.Duration(envInt("CB_OPEN_MS", 5000)) * time.Millisecond,
	}, reg)
	defer func() { _ = imgCache.Close() }()

	var prod *kafka.Producer
	if kafkaBrokers != "" {
		prod, err = kafka.NewProducer(
			kafkaBrokers,
			kafkaTopic,
			time.Duration(envInt("KAFKA_TIMEOUT_MS", 300))*time.Millisecond,
			reg,
		)
		if err != nil {
			log.Printf("kafka producer init warning (running degraded): %v", err)
		} else {
			defer prod.Close()
		}
	}

	api := httpapi.New(store, imgCache, prod, reg, httpapi.Config{
		PodName:          reg.PodName,
		RateLimitRPS:     envFloat("RATE_LIMIT_RPS", 0), // 0 = disabled unless configured
		RateLimitBurst:   envInt("RATE_LIMIT_BURST", 0),
		ReadBulkhead:     envInt("READ_BULKHEAD", 200),
		WriteBulkhead:    envInt("WRITE_BULKHEAD", 50),
		BulkheadWait:     time.Duration(envInt("BULKHEAD_WAIT_MS", 20)) * time.Millisecond,
		SyncWorkDuration: time.Duration(envInt("SYNC_WORK_MS", 25)) * time.Millisecond,
	})

	srv := &http.Server{
		Addr:              addr,
		Handler:           api.Handler(),
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       10 * time.Second,
		WriteTimeout:      15 * time.Second,
		IdleTimeout:       60 * time.Second,
	}

	go func() {
		log.Printf("image-api listening on %s (pod=%s cache=%v kafka=%s)", addr, reg.PodName, cacheEnabled, kafkaBrokers)
		if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Fatalf("http serve: %v", err)
		}
	}()

	<-ctx.Done()
	log.Printf("image-api shutting down gracefully...")
	shutCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	_ = srv.Shutdown(shutCtx)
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

func envFloat(k string, def float64) float64 {
	if v := os.Getenv(k); v != "" {
		if f, err := strconv.ParseFloat(v, 64); err == nil {
			return f
		}
	}
	return def
}

func envBool(k string, def bool) bool {
	if v := os.Getenv(k); v != "" {
		if b, err := strconv.ParseBool(v); err == nil {
			return b
		}
	}
	return def
}
