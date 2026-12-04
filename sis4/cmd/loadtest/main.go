package main

import (
	"bytes"
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"math/rand/v2"
	"net"
	"net/http"
	"os"
	"slices"
	"sync"
	"sync/atomic"
	"time"
)

type bucketStats struct {
	mu     sync.Mutex
	dursMs []float32
	total  int
	c2xx   int
	c429   int
	c5xx   int
	cErr   int
	hits   int
	misses int
	pods   map[string]int
}

func newBucketStats(capHint int) *bucketStats {
	return &bucketStats{
		dursMs: make([]float32, 0, capHint),
		pods:   make(map[string]int),
	}
}

func (b *bucketStats) add(durMs float32, statusCode int, cacheHdr, podHdr string, isErr bool) {
	b.mu.Lock()
	b.total++
	// Cap stored latency samples per bucket at 500k (2 MB) via reservoir sampling to stay O(1) RAM.
	const maxSamples = 500000
	if len(b.dursMs) < maxSamples {
		b.dursMs = append(b.dursMs, durMs)
	} else {
		if j := rand.IntN(b.total); j < maxSamples {
			b.dursMs[j] = durMs
		}
	}
	if isErr {
		b.cErr++
	} else {
		switch {
		case statusCode >= 200 && statusCode < 300:
			b.c2xx++
		case statusCode == 429:
			b.c429++
		case statusCode >= 500:
			b.c5xx++
		}
		switch cacheHdr {
		case "HIT", "NEG_HIT":
			b.hits++
		case "MISS":
			b.misses++
		}
		if podHdr != "" {
			b.pods[podHdr]++
		}
	}
	b.mu.Unlock()
}

func (b *bucketStats) swap() *bucketStats {
	b.mu.Lock()
	snap := &bucketStats{
		dursMs: b.dursMs,
		total:  b.total,
		c2xx:   b.c2xx,
		c429:   b.c429,
		c5xx:   b.c5xx,
		cErr:   b.cErr,
		hits:   b.hits,
		misses: b.misses,
		pods:   b.pods,
	}
	b.dursMs = make([]float32, 0, 16384)
	b.total, b.c2xx, b.c429, b.c5xx, b.cErr, b.hits, b.misses = 0, 0, 0, 0, 0, 0, 0
	b.pods = make(map[string]int)
	b.mu.Unlock()
	return snap
}

func (b *bucketStats) percentiles() (p50, p95, p99 float32) {
	if len(b.dursMs) == 0 {
		return 0, 0, 0
	}
	slices.Sort(b.dursMs)
	n := len(b.dursMs)
	return b.dursMs[pIdx(n, 0.50)], b.dursMs[pIdx(n, 0.95)], b.dursMs[pIdx(n, 0.99)]
}

func pIdx(n int, p float64) int {
	idx := int(float64(n-1) * p)
	if idx < 0 {
		return 0
	}
	if idx >= n {
		return n - 1
	}
	return idx
}

func main() {
	baseURL := flag.String("url", "http://image-api.sis4.svc.cluster.local:8080", "Target API base URL")
	mode := flag.String("mode", "mix", "Workload mode: get | stampede | upload-sync | upload-async | mix")
	duration := flag.Duration("duration", 30*time.Second, "Test duration")
	warmup := flag.Duration("warmup", 3*time.Second, "Warmup duration (excluded from totals)")
	concurrency := flag.Int("concurrency", 40, "Concurrent worker goroutines")
	targetRPS := flag.Float64("rps", 0, "Optional global target RPS cap (0 = closed-loop max throughput)")
	bypassCache := flag.Bool("bypass-cache", false, "Pass ?bypass_cache=1 on GET requests")
	hotKeys := flag.Int("hot-keys", 2000, "Hot key working set size (80% of GET traffic)")
	totalKeys := flag.Int("total-keys", 200000, "Total seeded keyspace size")
	owners := flag.Int("owners", 10000, "Total seeded owner count")
	reportEvery := flag.Duration("report-every", 5*time.Second, "Per-window telemetry interval (0 = off)")
	disableKeepAlive := flag.Bool("disable-keepalive", false, "Disable HTTP keep-alives (forces per-request kube-proxy LB)")
	recycleInterval := flag.Duration("recycle-conns", 3*time.Second, "Periodically close idle connections so newly HPA-scaled pods receive traffic (0 = off)")
	timeout := flag.Duration("timeout", 3*time.Second, "Per-request HTTP timeout")
	label := flag.String("label", "", "Optional label for summary line")
	flag.Parse()

	transport := &http.Transport{
		DialContext: (&net.Dialer{
			Timeout:   2 * time.Second,
			KeepAlive: 15 * time.Second,
		}).DialContext,
		MaxIdleConns:        *concurrency * 2,
		MaxIdleConnsPerHost: *concurrency * 2,
		IdleConnTimeout:     10 * time.Second,
		DisableKeepAlives:   *disableKeepAlive,
	}
	client := &http.Client{
		Transport: transport,
		Timeout:   *timeout,
	}

	ctx, cancel := context.WithTimeout(context.Background(), *warmup+*duration)
	defer cancel()

	if *recycleInterval > 0 && !*disableKeepAlive {
		go func() {
			t := time.NewTicker(*recycleInterval)
			defer t.Stop()
			for {
				select {
				case <-ctx.Done():
					return
				case <-t.C:
					transport.CloseIdleConnections()
				}
			}
		}()
	}

	var paceCh chan struct{}
	if *targetRPS > 0 {
		paceCh = make(chan struct{}, max(16, int(*targetRPS/10)))
		go func() {
			tick := 5 * time.Millisecond
			perTick := *targetRPS * tick.Seconds()
			var acc float64
			ticker := time.NewTicker(tick)
			defer ticker.Stop()
			for {
				select {
				case <-ctx.Done():
					return
				case <-ticker.C:
					acc += perTick
					n := int(acc)
					acc -= float64(n)
					for i := 0; i < n; i++ {
						select {
						case paceCh <- struct{}{}:
						default:
						}
					}
				}
			}
		}()
	}

	allStats := newBucketStats(65536)
	winStats := newBucketStats(16384)

	var (
		measuring      atomic.Bool
		reqSeq         atomic.Int64
		createdIDsMu   sync.Mutex
		createdIDs     []string
		stampedeKeyIdx atomic.Int64
	)
	stampedeKeyIdx.Store(1)

	if *mode == "stampede" {
		go func() {
			t := time.NewTicker(2 * time.Second)
			defer t.Stop()
			for {
				select {
				case <-ctx.Done():
					return
				case <-t.C:
					stampedeKeyIdx.Store(int64(rand.IntN(*totalKeys) + 1))
				}
			}
		}()
	}

	var wg sync.WaitGroup
	for w := 0; w < *concurrency; w++ {
		wg.Add(1)
		go func(workerID int) {
			defer wg.Done()
			rng := rand.New(rand.NewPCG(uint64(time.Now().UnixNano()), uint64(workerID+1)))
			for {
				if ctx.Err() != nil {
					return
				}
				if paceCh != nil {
					select {
					case <-ctx.Done():
						return
					case <-paceCh:
					}
				}

				seq := reqSeq.Add(1)
				start := time.Now()
				var (
					resp *http.Response
					err  error
					id   string
				)

				switch *mode {
				case "get":
					keyNum := pickKey(rng, *hotKeys, *totalKeys)
					resp, err = doGet(ctx, client, *baseURL, fmt.Sprintf("img-%07d", keyNum), *bypassCache)
				case "stampede":
					k := stampedeKeyIdx.Load()
					resp, err = doGet(ctx, client, *baseURL, fmt.Sprintf("img-%07d", k), false)
				case "upload-sync":
					resp, id, err = doCreate(ctx, client, *baseURL, rng, *owners, seq, true)
				case "upload-async":
					resp, id, err = doCreate(ctx, client, *baseURL, rng, *owners, seq, false)
				case "mix":
					p := rng.IntN(100)
					switch {
					case p < 92:
						keyNum := pickKey(rng, *hotKeys, *totalKeys)
						resp, err = doGet(ctx, client, *baseURL, fmt.Sprintf("img-%07d", keyNum), *bypassCache)
					case p < 97:
						ownerNum := rng.IntN(*owners) + 1
						resp, err = doList(ctx, client, *baseURL, fmt.Sprintf("owner-%06d", ownerNum))
					default:
						resp, id, err = doCreate(ctx, client, *baseURL, rng, *owners, seq, false)
					}
				default:
					fmt.Fprintf(os.Stderr, "unknown mode: %s\n", *mode)
					os.Exit(2)
				}

				durMs := float32(time.Since(start).Microseconds()) / 1000.0
				var code int
				var cacheHdr, podHdr string
				isErr := err != nil
				if !isErr {
					code = resp.StatusCode
					cacheHdr = resp.Header.Get("X-Cache")
					podHdr = resp.Header.Get("X-Pod")
					_, _ = io.Copy(io.Discard, resp.Body)
					_ = resp.Body.Close()
				}

				if id != "" && len(createdIDs) < 200 {
					createdIDsMu.Lock()
					if len(createdIDs) < 200 {
						createdIDs = append(createdIDs, id)
					}
					createdIDsMu.Unlock()
				}

				if measuring.Load() {
					allStats.add(durMs, code, cacheHdr, podHdr, isErr)
					if *reportEvery > 0 {
						winStats.add(durMs, code, cacheHdr, podHdr, isErr)
					}
				}
			}
		}(w)
	}

	if *warmup > 0 {
		time.Sleep(*warmup)
	}
	measureStart := time.Now()
	measuring.Store(true)

	if *reportEvery > 0 {
		go func() {
			ticker := time.NewTicker(*reportEvery)
			defer ticker.Stop()
			winStart := time.Now()
			for {
				select {
				case <-ctx.Done():
					return
				case now := <-ticker.C:
					snap := winStats.swap()
					elapsed := now.Sub(winStart).Seconds()
					winStart = now
					if snap.total > 0 {
						printWindow(int(now.Sub(measureStart).Seconds()), elapsed, snap)
					}
				}
			}
		}()
	}

	wg.Wait()
	totalElapsed := time.Since(measureStart).Seconds()

	tag := *mode
	if *label != "" {
		tag = *label
	}
	printSummary(tag, totalElapsed, allStats)

	if *mode == "upload-async" && len(createdIDs) > 0 {
		time.Sleep(2500 * time.Millisecond)
		ready, pending, other := 0, 0, 0
		var lagSum int64
		var lagN int64
		for _, id := range createdIDs {
			rctx, rcancel := context.WithTimeout(context.Background(), 2*time.Second)
			resp, err := doGet(rctx, client, *baseURL, id, true)
			rcancel()
			if err != nil || resp.StatusCode != 200 {
				other++
				if resp != nil {
					_ = resp.Body.Close()
				}
				continue
			}
			var body struct {
				Status        string `json:"status"`
				CreatedAtMs   int64  `json:"created_at_unix_ms"`
				ProcessedAtMs int64  `json:"processed_at_unix_ms"`
			}
			_ = json.NewDecoder(resp.Body).Decode(&body)
			_ = resp.Body.Close()
			switch body.Status {
			case "READY":
				ready++
				if body.ProcessedAtMs >= body.CreatedAtMs {
					lagSum += body.ProcessedAtMs - body.CreatedAtMs
					lagN++
				}
			case "PENDING":
				pending++
			default:
				other++
			}
		}
		avgLag := 0.0
		if lagN > 0 {
			avgLag = float64(lagSum) / float64(lagN)
		}
		fmt.Printf("ASYNC_CONVERGENCE sampled=%d ready=%d pending=%d other=%d avg_e2e_ms=%.1f\n",
			len(createdIDs), ready, pending, other, avgLag)
	}
}

func pickKey(rng *rand.Rand, hotKeys, totalKeys int) int {
	if hotKeys > 0 && hotKeys < totalKeys && rng.IntN(100) < 80 {
		return rng.IntN(hotKeys) + 1
	}
	return rng.IntN(totalKeys) + 1
}

func doGet(ctx context.Context, cl *http.Client, baseURL, id string, bypass bool) (*http.Response, error) {
	u := fmt.Sprintf("%s/v1/images/%s", baseURL, id)
	if bypass {
		u += "?bypass_cache=1"
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u, nil)
	if err != nil {
		return nil, err
	}
	return cl.Do(req)
}

func doList(ctx context.Context, cl *http.Client, baseURL, ownerID string) (*http.Response, error) {
	u := fmt.Sprintf("%s/v1/images?owner_id=%s&limit=20", baseURL, ownerID)
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u, nil)
	if err != nil {
		return nil, err
	}
	return cl.Do(req)
}

func doCreate(ctx context.Context, cl *http.Client, baseURL string, rng *rand.Rand, owners int, seq int64, syncMode bool) (*http.Response, string, error) {
	u := baseURL + "/v1/images"
	if syncMode {
		u += "?sync=1"
	}
	payload := fmt.Sprintf(`{"owner_id":"owner-%06d","content_type":"image/jpeg","size_bytes":%d,"checksum":"sha256:loadtest","idempotency_key":"lt-%d-%d"}`,
		rng.IntN(owners)+1, 100000+rng.IntN(900000), time.Now().UnixNano(), seq)
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, u, bytes.NewBufferString(payload))
	if err != nil {
		return nil, "", err
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := cl.Do(req)
	if err != nil {
		return nil, "", err
	}
	if resp.StatusCode == http.StatusCreated {
		b, _ := io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		var out struct {
			ID string `json:"id"`
		}
		_ = json.Unmarshal(b, &out)
		resp.Body = io.NopCloser(bytes.NewReader(nil))
		return resp, out.ID, nil
	}
	return resp, "", nil
}

func printWindow(tSec int, elapsed float64, s *bucketStats) {
	p50, p95, p99 := s.percentiles()
	rps := float64(s.total) / elapsed
	hitPct := 0.0
	if s.hits+s.misses > 0 {
		hitPct = 100.0 * float64(s.hits) / float64(s.hits+s.misses)
	}
	fmt.Printf("t=%3ds  rps=%7.1f  p50=%6.2fms  p95=%6.2fms  p99=%6.2fms  2xx=%d 429=%d 5xx=%d err=%d  hit=%.1f%%  pods=%d\n",
		tSec, rps, p50, p95, p99, s.c2xx, s.c429, s.c5xx, s.cErr, hitPct, len(s.pods))
}

func printSummary(label string, elapsed float64, s *bucketStats) {
	p50, p95, p99 := s.percentiles()
	rps := float64(s.total) / elapsed
	hitPct := 0.0
	if s.hits+s.misses > 0 {
		hitPct = 100.0 * float64(s.hits) / float64(s.hits+s.misses)
	}
	fmt.Printf("SUMMARY %-20s n=%-8d dur=%5.1fs rps=%7.1f p50=%6.2fms p95=%6.2fms p99=%6.2fms 2xx=%d 429=%d 5xx=%d err=%d hit=%.1f%% pods=%d\n",
		label, s.total, elapsed, rps, p50, p95, p99, s.c2xx, s.c429, s.c5xx, s.cErr, hitPct, len(s.pods))
	if len(s.pods) > 0 {
		fmt.Printf("POD_DISTRIBUTION:")
		keys := make([]string, 0, len(s.pods))
		for k := range s.pods {
			keys = append(keys, k)
		}
		slices.Sort(keys)
		for _, k := range keys {
			fmt.Printf(" %s=%d", k, s.pods[k])
		}
		fmt.Println()
	}
}
