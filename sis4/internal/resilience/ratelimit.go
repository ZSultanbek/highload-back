package resilience

import (
	"sync"
	"time"
)

// TokenBucket is a thread-safe per-pod rate limiter.
// A rate <= 0 disables rate limiting (allows all requests).
type TokenBucket struct {
	mu     sync.Mutex
	rate   float64 // tokens per second
	burst  float64
	tokens float64
	last   time.Time
}

func NewTokenBucket(rps float64, burst int) *TokenBucket {
	if burst <= 0 && rps > 0 {
		burst = int(rps)
		if burst < 1 {
			burst = 1
		}
	}
	return &TokenBucket{
		rate:   rps,
		burst:  float64(burst),
		tokens: float64(burst),
		last:   time.Now(),
	}
}

func (tb *TokenBucket) Allow() bool {
	if tb == nil || tb.rate <= 0 {
		return true
	}
	tb.mu.Lock()
	defer tb.mu.Unlock()

	now := time.Now()
	elapsed := now.Sub(tb.last).Seconds()
	tb.last = now

	tb.tokens += elapsed * tb.rate
	if tb.tokens > tb.burst {
		tb.tokens = tb.burst
	}
	if tb.tokens < 1.0 {
		return false
	}
	tb.tokens -= 1.0
	return true
}
