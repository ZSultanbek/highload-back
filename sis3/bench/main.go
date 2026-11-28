// Command bench is a closed-loop latency/throughput benchmark for the SIS #3
// database-tuning experiments. It drives one query type against one target
// (primary / replica / pgbouncer, table `images` or `images_part`) using a
// fixed number of concurrent workers for a fixed duration, then prints
// p50/p95/p99/max + throughput.
//
// It is deliberately small and flag-driven so the Makefile can run the same
// binary for every before/after cell in the report, changing only flags.
//
//	-dsn        postgres connection string (primary, replica or pgbouncer)
//	-query      get | list   (GetImage by id, or ListImages by owner)
//	-table      images | images_part
//	-conns      max pooled connections (the pool-size knob)
//	-mode       pool | fresh   (fresh = new connection per request: the
//	                            "no connection pooling" baseline)
//	-workers    concurrent clients (offered load / closed-loop concurrency)
//	-duration   measurement window, e.g. 15s
//	-warmup     warmup window before timing starts, e.g. 3s
//	-rows       id space the data was seeded with (to pick valid keys)
//	-label      free-text label echoed in the result line
package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"math/rand"
	"os"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

type config struct {
	dsn      string
	query    string
	table    string
	conns    int
	mode     string
	workers  int
	duration time.Duration
	warmup   time.Duration
	rows     int
	owners   int
	keyspace int
	label    string
}

const seedBaseMs = 1700000000000 // must match scripts/seed.sh

func main() {
	var c config
	flag.StringVar(&c.dsn, "dsn", "postgres://app:app@127.0.0.1:5440/images", "connection string")
	flag.StringVar(&c.query, "query", "get", "get | list")
	flag.StringVar(&c.table, "table", "images", "images | images_part")
	flag.IntVar(&c.conns, "conns", 20, "max pooled connections")
	flag.StringVar(&c.mode, "mode", "pool", "pool | fresh")
	flag.IntVar(&c.workers, "workers", 50, "concurrent workers")
	flag.DurationVar(&c.duration, "duration", 15*time.Second, "measurement window")
	flag.DurationVar(&c.warmup, "warmup", 3*time.Second, "warmup window")
	flag.IntVar(&c.rows, "rows", 20000000, "seeded row/id count")
	flag.IntVar(&c.keyspace, "keyspace", 0, "if >0, confine keys to the first N rows (hot working set); 0 = full table")
	flag.StringVar(&c.label, "label", "", "label for the result line")
	flag.Parse()
	if c.keyspace <= 0 || c.keyspace > c.rows {
		c.keyspace = c.rows
	}
	c.owners = c.keyspace / 20
	if c.owners < 1 {
		c.owners = 1
	}

	ctx := context.Background()
	if err := run(ctx, c); err != nil {
		log.Fatal(err)
	}
}

func run(ctx context.Context, c config) error {
	// Shared pool (used in mode=pool). In mode=fresh we still build it to fail
	// fast on a bad DSN, but each request opens its own connection instead.
	cfg, err := pgxpool.ParseConfig(c.dsn)
	if err != nil {
		return err
	}
	cfg.MaxConns = int32(c.conns)
	cfg.MinConns = int32(c.conns)
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		return err
	}
	defer pool.Close()
	if err := pool.Ping(ctx); err != nil {
		return fmt.Errorf("ping %s: %w", c.dsn, err)
	}

	sql := querySQL(c.query, c.table)

	// One latency slice per worker, merged at the end (no lock on the hot path).
	perWorker := make([][]time.Duration, c.workers)
	var errCount int64
	var timing atomic.Bool // flips true after warmup

	stop := make(chan struct{})
	var wg sync.WaitGroup
	for w := 0; w < c.workers; w++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			rng := rand.New(rand.NewSource(int64(id)*2862933555777941757 + 1))
			lat := make([]time.Duration, 0, 1<<16)
			for {
				select {
				case <-stop:
					perWorker[id] = lat
					return
				default:
				}
				arg := c.pickArg(rng)
				t0 := time.Now()
				err := c.exec(ctx, pool, sql, arg)
				d := time.Since(t0)
				if err != nil {
					atomic.AddInt64(&errCount, 1)
					continue
				}
				if timing.Load() {
					lat = append(lat, d)
				}
			}
		}(w)
	}

	time.Sleep(c.warmup)
	timing.Store(true)
	time.Sleep(c.duration)
	close(stop)
	wg.Wait()

	var all []time.Duration
	for _, s := range perWorker {
		all = append(all, s...)
	}
	report(c, all, c.duration, errCount)
	return nil
}

func querySQL(query, table string) string {
	cols := "id, owner_id, bucket, object_key, content_type, size_bytes, width, height, checksum, status, created_at_ms"
	switch query {
	case "get":
		return fmt.Sprintf("SELECT %s FROM %s WHERE id = $1", cols, table)
	case "list":
		return fmt.Sprintf("SELECT %s FROM %s WHERE owner_id = $1 AND status <> 3 ORDER BY id DESC LIMIT 20", cols, table)
	case "write":
		// A cheap idempotent touch used as background write load on the primary
		// for the read-replica experiment.
		return fmt.Sprintf("UPDATE %s SET status = 2 WHERE id = $1", table)
	default:
		log.Fatalf("unknown query %q", query)
		return ""
	}
}

// pickArg returns a valid key for the query type, reconstructed from the seed
// formula so we never need a lookup table.
func (c config) pickArg(rng *rand.Rand) string {
	switch c.query {
	case "get", "write":
		g := rng.Intn(c.keyspace) + 1
		return fmt.Sprintf("%014d-%010d", seedBaseMs+g, g)
	default: // list
		return fmt.Sprintf("owner-%d", rng.Intn(c.owners))
	}
}

func (c config) exec(ctx context.Context, pool *pgxpool.Pool, sql, arg string) error {
	if c.mode == "fresh" {
		// Connection-per-request: the "no pooling" baseline. Full TCP + auth +
		// backend fork on every single query.
		conn, err := pgx.Connect(ctx, c.dsn)
		if err != nil {
			return err
		}
		defer conn.Close(ctx)
		return drain(conn.Query(ctx, sql, arg))
	}
	return drain(pool.Query(ctx, sql, arg))
}

// drain consumes the rows so the full round-trip (including decode) is timed.
func drain(rows pgx.Rows, err error) error {
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
	}
	return rows.Err()
}

func report(c config, lat []time.Duration, window time.Duration, errs int64) {
	if len(lat) == 0 {
		fmt.Printf("%-28s NO SAMPLES (errors=%d)\n", c.label, errs)
		return
	}
	sort.Slice(lat, func(i, j int) bool { return lat[i] < lat[j] })
	p := func(q float64) time.Duration {
		idx := int(q * float64(len(lat)))
		if idx >= len(lat) {
			idx = len(lat) - 1
		}
		return lat[idx]
	}
	thr := float64(len(lat)) / window.Seconds()
	label := c.label
	if label == "" {
		label = fmt.Sprintf("%s/%s/%s/w%d/c%d", c.query, c.table, c.mode, c.workers, c.conns)
	}
	fmt.Printf("%-30s n=%-8d p50=%-8s p95=%-8s p99=%-8s max=%-9s thr=%.0f req/s errs=%d\n",
		label, len(lat), rnd(p(0.50)), rnd(p(0.95)), rnd(p(0.99)), rnd(p(0.999)), thr, errs)
	_ = os.Stdout
}

func rnd(d time.Duration) time.Duration { return d.Round(time.Microsecond) }
