package resilience

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestCircuitBreakerTransitions(t *testing.T) {
	var states []CBState
	cb := NewCircuitBreaker(CBConfig{
		Name:             "test",
		FailureThreshold: 3,
		SuccessThreshold: 2,
		OpenTimeout:      60 * time.Millisecond,
		HalfOpenMax:      1,
		OnStateChange:    func(s CBState) { states = append(states, s) },
	})

	boom := errors.New("boom")

	// 3 consecutive failures open the breaker.
	for i := 0; i < 3; i++ {
		if err := cb.Execute(func() error { return boom }); !errors.Is(err, boom) {
			t.Fatalf("attempt %d: got %v, want boom", i, err)
		}
	}
	if cb.State() != StateOpen {
		t.Fatalf("expected Open, got %v", cb.State())
	}

	// Calls while Open fail fast without invoking fn.
	called := false
	err := cb.Execute(func() error {
		called = true
		return nil
	})
	if !errors.Is(err, ErrCircuitOpen) || called {
		t.Fatalf("expected ErrCircuitOpen without calling fn; err=%v called=%v", err, called)
	}

	// After OpenTimeout, transitions to HalfOpen; 2 successes close it.
	time.Sleep(70 * time.Millisecond)
	if cb.State() != StateHalfOpen {
		t.Fatalf("expected HalfOpen after cooldown, got %v", cb.State())
	}
	for i := 0; i < 2; i++ {
		if err := cb.Execute(func() error { return nil }); err != nil {
			t.Fatalf("half-open probe %d failed: %v", i, err)
		}
	}
	if cb.State() != StateClosed {
		t.Fatalf("expected Closed after recovery, got %v", cb.State())
	}
	if len(states) != 3 || states[0] != StateOpen || states[1] != StateHalfOpen || states[2] != StateClosed {
		t.Fatalf("unexpected state transition history: %v", states)
	}
}

func TestTokenBucketRateLimit(t *testing.T) {
	tb := NewTokenBucket(10, 3)
	for i := 0; i < 3; i++ {
		if !tb.Allow() {
			t.Fatalf("burst token %d should be allowed", i)
		}
	}
	if tb.Allow() {
		t.Fatalf("4th immediate request should be rate limited")
	}
	time.Sleep(120 * time.Millisecond) // >= 1 token refilled at 10 rps
	if !tb.Allow() {
		t.Fatalf("expected refill token after 120ms")
	}
}

func TestBulkheadIsolatesConcurrency(t *testing.T) {
	bh := NewBulkhead(2, 20*time.Millisecond)
	ctx := context.Background()

	rel1, err := bh.Acquire(ctx)
	if err != nil {
		t.Fatalf("acquire 1: %v", err)
	}
	rel2, err := bh.Acquire(ctx)
	if err != nil {
		t.Fatalf("acquire 2: %v", err)
	}

	// 3rd concurrent caller must be rejected after wait timeout.
	if _, err := bh.Acquire(ctx); !errors.Is(err, ErrBulkheadFull) {
		t.Fatalf("expected ErrBulkheadFull, got %v", err)
	}

	rel1()
	rel3, err := bh.Acquire(ctx)
	if err != nil {
		t.Fatalf("expected acquire after release: %v", err)
	}
	rel2()
	rel3()
	if bh.InUse() != 0 {
		t.Fatalf("expected 0 in use, got %d", bh.InUse())
	}
}

func TestRetryPolicyWithJitter(t *testing.T) {
	var attempts atomic.Int32
	p := RetryPolicy{
		MaxAttempts: 4,
		BaseDelay:   5 * time.Millisecond,
		MaxDelay:    20 * time.Millisecond,
	}
	err := p.Do(context.Background(), func(attempt int) error {
		attempts.Add(1)
		if attempt < 3 {
			return errors.New("transient")
		}
		return nil
	})
	if err != nil {
		t.Fatalf("expected success on attempt 3, got %v", err)
	}
	if attempts.Load() != 3 {
		t.Fatalf("expected 3 attempts, got %d", attempts.Load())
	}
}

func TestCircuitBreakerConcurrencySafe(t *testing.T) {
	cb := NewCircuitBreaker(CBConfig{
		Name:             "concurrent",
		FailureThreshold: 10,
		SuccessThreshold: 2,
		OpenTimeout:      20 * time.Millisecond,
		HalfOpenMax:      3,
	})
	var wg sync.WaitGroup
	for g := 0; g < 20; g++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for i := 0; i < 50; i++ {
				_ = cb.Execute(func() error {
					if (id+i)%3 == 0 {
						return errors.New("err")
					}
					return nil
				})
			}
		}(g)
	}
	wg.Wait()
}
