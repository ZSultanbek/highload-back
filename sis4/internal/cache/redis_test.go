package cache

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ZSultanbek/highload-back/sis4/internal/metrics"
	"github.com/ZSultanbek/highload-back/sis4/internal/model"
)

// TestSingleflightCoalescesConcurrentMisses verifies that even when Redis is
// unreachable (fail-open), 25 concurrent misses on the same key trigger only
// 1 Postgres load per flight instead of 25 (stampede protection).
func TestSingleflightCoalescesConcurrentMisses(t *testing.T) {
	reg := metrics.New()
	c := New(Config{
		Addr:            "127.0.0.1:1", // unreachable -> fails open immediately
		Enabled:         true,
		Timeout:         10 * time.Millisecond,
		CBFailThreshold: 3,
		CBOpenTimeout:   2 * time.Second,
	}, reg)
	defer func() { _ = c.Close() }()

	var dbCalls atomic.Int32
	var wg sync.WaitGroup
	const N = 25

	for i := 0; i < N; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			img, _, err := c.GetOrLoad(context.Background(), "hot-key-1", false, func(ctx context.Context) (*model.Image, error) {
				dbCalls.Add(1)
				time.Sleep(40 * time.Millisecond)
				return &model.Image{ID: "hot-key-1", OwnerID: "o1", Status: model.StatusReady}, nil
			})
			if err != nil || img == nil || img.ID != "hot-key-1" {
				t.Errorf("unexpected result: img=%v err=%v", img, err)
			}
		}()
	}
	wg.Wait()

	if calls := dbCalls.Load(); calls > 3 {
		t.Fatalf("expected singleflight to coalesce misses to ~1 DB call, got %d", calls)
	}
	if reg.CacheSingleflight.Load() == 0 {
		t.Fatalf("expected singleflight shared counter > 0")
	}
}
