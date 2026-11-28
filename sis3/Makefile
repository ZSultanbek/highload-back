# SIS #3 — Database tuning. One entry point per step of the experiment.
#
# Typical full run (from an empty stack):
#   make up seed bench-all
#
# Individual experiments are also runnable on their own once `make up seed`
# has populated the primary.

PRIMARY ?= postgres://app:app@127.0.0.1:5440/images
REPLICA ?= postgres://app:app@127.0.0.1:5433/images
PGB     ?= postgres://app:app@127.0.0.1:6432/images
ROWS    ?= 20000000

BENCH = ./bin/bench -rows $(ROWS)

.PHONY: up down logs ps psql build seed schema index partition \
        explain bench-all bench-index bench-partition bench-pool bench-replica clean

## ---- infra ----------------------------------------------------------------
up:            ## start primary + replica + pgbouncer
	docker compose up -d
	@echo "waiting for primary..."; until docker exec sis3-primary pg_isready -U app -d images >/dev/null 2>&1; do sleep 1; done
	@echo "stack up: primary :5440  replica :5433  pgbouncer :6432"

down:          ## stop and remove containers + volumes
	docker compose down -v

logs:
	docker compose logs -f --tail=50

ps:
	docker compose ps

psql:
	psql "$(PRIMARY)"

build:         ## build the benchmark binary
	mkdir -p bin && go build -o bin/bench ./bench

## ---- schema + data --------------------------------------------------------
schema:        ## (re)create the baseline (under-indexed) table
	psql "$(PRIMARY)" -v ON_ERROR_STOP=1 -f sql/01_baseline_table.sql

seed: schema   ## load ROWS rows (default 20M)
	DSN="$(PRIMARY)" ./scripts/seed.sh $(ROWS)

index:         ## apply the ListImages composite index
	psql "$(PRIMARY)" -v ON_ERROR_STOP=1 -f sql/02_add_indexes.sql

partition:     ## build the HASH-partitioned table and copy data in
	psql "$(PRIMARY)" -v ON_ERROR_STOP=1 -f sql/03_partitioned_table.sql
	@echo "copying 20M rows into images_part (a few minutes)..."
	psql "$(PRIMARY)" -v ON_ERROR_STOP=1 -c "SET synchronous_commit=off; INSERT INTO images_part SELECT * FROM images;"
	psql "$(PRIMARY)" -v ON_ERROR_STOP=1 -c "ANALYZE images_part;"

explain:       ## capture EXPLAIN (ANALYZE, BUFFERS) for every query/state
	psql "$(PRIMARY)" -f sql/queries.sql

## ---- benchmarks -----------------------------------------------------------
# Run the whole matrix. Assumes `make up seed partition` already ran.
# Order matters: the connection-per-request cell (bench-pool) can exhaust host
# ephemeral ports, so it runs LAST. These targets wrap scripts/*.sh, the exact
# commands that produced RESULTS.md.
bench-all: build
	./scripts/run_experiments.sh
	./scripts/run_pool_replica.sh

HOT = -keyspace 2000000
WARM = -warmup 4s -duration 12s -workers 50 -conns 20

bench-index: build   ## experiment 1: ListImages without vs with the index
	@echo "== Experiment 1: index (ListImages, full table) =="
	@psql "$(PRIMARY)" -c "DROP INDEX IF EXISTS images_owner_id_idx;" >/dev/null
	$(BENCH) $(WARM) -dsn "$(PRIMARY)" -query list -table images -label "list  NO-index"
	@$(MAKE) -s index >/dev/null
	$(BENCH) $(WARM) -dsn "$(PRIMARY)" -query list -table images -label "list  WITH-index"

bench-partition: build ## experiment 2: single heap vs HASH-partitioned
	@echo "== Experiment 2: partitioning =="
	$(BENCH) $(WARM) $(HOT) -dsn "$(PRIMARY)" -query get  -table images      -label "get   single-table"
	$(BENCH) $(WARM) $(HOT) -dsn "$(PRIMARY)" -query get  -table images_part -label "get   partitioned"
	$(BENCH) $(WARM)        -dsn "$(PRIMARY)" -query list -table images      -label "list  single-table"
	$(BENCH) $(WARM)        -dsn "$(PRIMARY)" -query list -table images_part -label "list  partitioned"

# Experiments 3 + 4 share a script so the destructive fresh-conn cell runs last.
bench-pool bench-replica: build ## experiments 3 & 4: pooling + read replica
	./scripts/run_pool_replica.sh

clean: down
	rm -rf bin
