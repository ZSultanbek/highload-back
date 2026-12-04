package cache

import (
	"context"
	"encoding/json"
	"errors"
	"math/rand/v2"
	"time"

	"github.com/ZSultanbek/highload-back/sis4/internal/metrics"
	"github.com/ZSultanbek/highload-back/sis4/internal/model"
	"github.com/ZSultanbek/highload-back/sis4/internal/resilience"
	"github.com/redis/go-redis/v9"
	"golang.org/x/sync/singleflight"
)

const negCacheSentinel = "__NOT_FOUND__"

type Config struct {
	Addr            string
	Enabled         bool
	TTL             time.Duration
	TTLJitter       time.Duration
	NegativeTTL     time.Duration
	Timeout         time.Duration
	CBFailThreshold int
	CBOpenTimeout   time.Duration
}

// ImageCache implements cache-aside with TTL jitter, negative caching,
// singleflight stampede coalescing, and circuit-breaker fail-open degradation.
type ImageCache struct {
	client  *redis.Client
	cfg     Config
	cb      *resilience.CircuitBreaker
	sf      singleflight.Group
	metrics *metrics.Registry
}

func New(cfg Config, reg *metrics.Registry) *ImageCache {
	if cfg.TTL <= 0 {
		cfg.TTL = 60 * time.Second
	}
	if cfg.TTLJitter <= 0 {
		cfg.TTLJitter = 10 * time.Second
	}
	if cfg.NegativeTTL <= 0 {
		cfg.NegativeTTL = 10 * time.Second
	}
	if cfg.Timeout <= 0 {
		cfg.Timeout = 30 * time.Millisecond
	}
	if cfg.CBFailThreshold <= 0 {
		cfg.CBFailThreshold = 5
	}
	if cfg.CBOpenTimeout <= 0 {
		cfg.CBOpenTimeout = 5 * time.Second
	}

	var rdb *redis.Client
	if cfg.Addr != "" {
		rdb = redis.NewClient(&redis.Options{
			Addr:            cfg.Addr,
			DialTimeout:     cfg.Timeout,
			ReadTimeout:     cfg.Timeout,
			WriteTimeout:    cfg.Timeout,
			PoolSize:        40,
			MinIdleConns:    4,
			MaxRetries:      0, // fast fail; circuit breaker handles outages
		})
	}

	cb := resilience.NewCircuitBreaker(resilience.CBConfig{
		Name:             "redis",
		FailureThreshold: cfg.CBFailThreshold,
		SuccessThreshold: 2,
		OpenTimeout:      cfg.CBOpenTimeout,
		HalfOpenMax:      2,
		OnStateChange: func(st resilience.CBState) {
			if reg != nil {
				reg.CBRedisState.Store(int32(st))
			}
		},
	})

	return &ImageCache{
		client:  rdb,
		cfg:     cfg,
		cb:      cb,
		metrics: reg,
	}
}

func (c *ImageCache) Close() error {
	if c.client != nil {
		return c.client.Close()
	}
	return nil
}

func (c *ImageCache) Enabled() bool {
	return c != nil && c.cfg.Enabled && c.client != nil
}

func (c *ImageCache) Ping(ctx context.Context) error {
	if c.client == nil {
		return nil
	}
	pctx, cancel := context.WithTimeout(ctx, 200*time.Millisecond)
	defer cancel()
	return c.client.Ping(pctx).Err()
}

func keyFor(id string) string {
	return "img:" + id
}

// GetOrLoad checks Redis first (protected by circuit breaker); on miss it
// coalesces concurrent lookups for the same key via singleflight, loads from
// Postgres via loader, and populates Redis (including negative caching for 404).
// If Redis is unavailable or its breaker is Open, it fails open directly to loader.
func (c *ImageCache) GetOrLoad(
	ctx context.Context,
	id string,
	bypass bool,
	loader func(context.Context) (*model.Image, error),
) (*model.Image, string, error) {
	if bypass || !c.Enabled() {
		if c.metrics != nil {
			c.metrics.CacheBypassed.Add(1)
		}
		img, err := loader(ctx)
		return img, "BYPASS", err
	}

	// 1. Try Redis read under circuit breaker.
	if img, hitState, ok := c.tryGet(ctx, id); ok {
		if hitState == "NEG_HIT" {
			return nil, hitState, model.ErrNotFound
		}
		return img, hitState, nil
	}

	// 2. Cache miss (or Redis open/error) -> coalesce per-pod misses via singleflight.
	if c.metrics != nil {
		c.metrics.CacheMisses.Add(1)
	}

	v, err, shared := c.sf.Do(id, func() (any, error) {
		img, loadErr := loader(ctx)
		if errors.Is(loadErr, model.ErrNotFound) {
			c.trySetRaw(ctx, id, []byte(negCacheSentinel), c.cfg.NegativeTTL)
			return nil, model.ErrNotFound
		}
		if loadErr != nil {
			return nil, loadErr
		}
		if raw, merr := json.Marshal(img); merr == nil {
			c.trySetRaw(ctx, id, raw, c.jitteredTTL())
		}
		return img, nil
	})
	if shared && c.metrics != nil {
		c.metrics.CacheSingleflight.Add(1)
	}
	if err != nil {
		return nil, "MISS", err
	}
	return v.(*model.Image), "MISS", nil
}

func (c *ImageCache) tryGet(ctx context.Context, id string) (*model.Image, string, bool) {
	var raw string
	var redisHit bool

	err := c.cb.Execute(func() error {
		rctx, cancel := context.WithTimeout(ctx, c.cfg.Timeout)
		defer cancel()
		val, gerr := c.client.Get(rctx, keyFor(id)).Result()
		if errors.Is(gerr, redis.Nil) {
			return nil // cache miss is NOT a Redis error
		}
		if gerr != nil {
			if c.metrics != nil {
				c.metrics.CacheErrors.Add(1)
			}
			return gerr
		}
		raw = val
		redisHit = true
		return nil
	})

	if errors.Is(err, resilience.ErrCircuitOpen) {
		if c.metrics != nil {
			c.metrics.CBRedisOpenRejects.Add(1)
		}
		return nil, "CB_OPEN", false
	}
	if err != nil || !redisHit {
		return nil, "MISS", false
	}

	if raw == negCacheSentinel {
		if c.metrics != nil {
			c.metrics.CacheNegHits.Add(1)
		}
		return nil, "NEG_HIT", true
	}

	var img model.Image
	if uerr := json.Unmarshal([]byte(raw), &img); uerr != nil {
		return nil, "MISS", false
	}
	if c.metrics != nil {
		c.metrics.CacheHits.Add(1)
	}
	return &img, "HIT", true
}

func (c *ImageCache) trySetRaw(ctx context.Context, id string, val []byte, ttl time.Duration) {
	if !c.Enabled() {
		return
	}
	_ = c.cb.Execute(func() error {
		rctx, cancel := context.WithTimeout(ctx, c.cfg.Timeout)
		defer cancel()
		err := c.client.Set(rctx, keyFor(id), val, ttl).Err()
		if err != nil && c.metrics != nil {
			c.metrics.CacheErrors.Add(1)
		}
		return err
	})
}

// Invalidate removes a key from Redis (best-effort, fail-open).
func (c *ImageCache) Invalidate(ctx context.Context, id string) {
	if c == nil || c.client == nil {
		return
	}
	_ = c.cb.Execute(func() error {
		rctx, cancel := context.WithTimeout(ctx, c.cfg.Timeout)
		defer cancel()
		err := c.client.Del(rctx, keyFor(id)).Err()
		if err != nil && c.metrics != nil {
			c.metrics.CacheErrors.Add(1)
		}
		return err
	})
}

func (c *ImageCache) jitteredTTL() time.Duration {
	if c.cfg.TTLJitter <= 0 {
		return c.cfg.TTL
	}
	delta := rand.Int64N(int64(2*c.cfg.TTLJitter)) - int64(c.cfg.TTLJitter)
	ttl := c.cfg.TTL + time.Duration(delta)
	if ttl < time.Second {
		ttl = time.Second
	}
	return ttl
}
