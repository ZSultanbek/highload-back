package resilience

import (
	"context"
	"errors"
	"time"
)

var ErrBulkheadFull = errors.New("bulkhead concurrency limit reached")

// Bulkhead bounds concurrent execution for a specific class of work (e.g. reads
// vs writes) so a slow or bursty traffic class cannot exhaust shared worker slots.
type Bulkhead struct {
	sem     chan struct{}
	timeout time.Duration
}

func NewBulkhead(maxConcurrent int, waitTimeout time.Duration) *Bulkhead {
	if maxConcurrent <= 0 {
		return nil
	}
	return &Bulkhead{
		sem:     make(chan struct{}, maxConcurrent),
		timeout: waitTimeout,
	}
}

func (b *Bulkhead) Acquire(ctx context.Context) (func(), error) {
	if b == nil {
		return func() {}, nil
	}
	// Fast path: non-blocking acquire.
	select {
	case b.sem <- struct{}{}:
		return func() { <-b.sem }, nil
	default:
	}

	if b.timeout <= 0 {
		return nil, ErrBulkheadFull
	}

	timer := time.NewTimer(b.timeout)
	defer timer.Stop()
	select {
	case b.sem <- struct{}{}:
		return func() { <-b.sem }, nil
	case <-timer.C:
		return nil, ErrBulkheadFull
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

func (b *Bulkhead) InUse() int {
	if b == nil {
		return 0
	}
	return len(b.sem)
}
