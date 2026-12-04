package db

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/ZSultanbek/highload-back/sis4/internal/metrics"
	"github.com/ZSultanbek/highload-back/sis4/internal/model"
	"github.com/ZSultanbek/highload-back/sis4/internal/resilience"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

type Store struct {
	pool    *pgxpool.Pool
	cb      *resilience.CircuitBreaker
	metrics *metrics.Registry
	timeout time.Duration
}

type Config struct {
	DSN             string
	MaxConns        int32
	MinConns        int32
	QueryTimeout    time.Duration
	CBFailThreshold int
	CBOpenTimeout   time.Duration
}

func New(ctx context.Context, cfg Config, reg *metrics.Registry) (*Store, error) {
	pcfg, err := pgxpool.ParseConfig(cfg.DSN)
	if err != nil {
		return nil, fmt.Errorf("parse dsn: %w", err)
	}
	if cfg.MaxConns > 0 {
		pcfg.MaxConns = cfg.MaxConns
	} else {
		pcfg.MaxConns = 15
	}
	if cfg.MinConns > 0 {
		pcfg.MinConns = cfg.MinConns
	} else {
		pcfg.MinConns = 2
	}
	pcfg.MaxConnIdleTime = 5 * time.Minute
	pcfg.HealthCheckPeriod = 30 * time.Second

	pool, err := pgxpool.NewWithConfig(ctx, pcfg)
	if err != nil {
		return nil, fmt.Errorf("pgxpool new: %w", err)
	}

	timeout := cfg.QueryTimeout
	if timeout <= 0 {
		timeout = 500 * time.Millisecond
	}
	failThresh := cfg.CBFailThreshold
	if failThresh <= 0 {
		failThresh = 10
	}
	openTimeout := cfg.CBOpenTimeout
	if openTimeout <= 0 {
		openTimeout = 5 * time.Second
	}

	cb := resilience.NewCircuitBreaker(resilience.CBConfig{
		Name:             "postgres",
		FailureThreshold: failThresh,
		SuccessThreshold: 3,
		OpenTimeout:      openTimeout,
		HalfOpenMax:      3,
		OnStateChange: func(st resilience.CBState) {
			if reg != nil {
				reg.CBDBState.Store(int32(st))
			}
		},
	})

	return &Store{
		pool:    pool,
		cb:      cb,
		metrics: reg,
		timeout: timeout,
	}, nil
}

func (s *Store) Close() {
	if s.pool != nil {
		s.pool.Close()
	}
}

func (s *Store) Pool() *pgxpool.Pool {
	return s.pool
}

func (s *Store) Ping(ctx context.Context) error {
	qctx, cancel := context.WithTimeout(ctx, s.timeout)
	defer cancel()
	return s.pool.Ping(qctx)
}

func (s *Store) execCB(fn func() error) error {
	err := s.cb.Execute(fn)
	if errors.Is(err, resilience.ErrCircuitOpen) {
		if s.metrics != nil {
			s.metrics.CBDBOpenRejects.Add(1)
		}
		return model.ErrCircuitOpen
	}
	return err
}

func (s *Store) Get(ctx context.Context, id string) (*model.Image, error) {
	var img model.Image
	var notFound bool

	err := s.execCB(func() error {
		qctx, cancel := context.WithTimeout(ctx, s.timeout)
		defer cancel()
		if s.metrics != nil {
			s.metrics.DBQueries.Add(1)
		}
		row := s.pool.QueryRow(qctx, `
			SELECT id, owner_id, bucket, object_key, content_type,
			       size_bytes, width, height, checksum, status,
			       created_at_ms, processed_at_ms
			FROM images
			WHERE id = $1
		`, id)
		scanErr := row.Scan(
			&img.ID, &img.OwnerID, &img.Bucket, &img.ObjectKey, &img.ContentType,
			&img.SizeBytes, &img.Width, &img.Height, &img.Checksum, &img.Status,
			&img.CreatedAtMs, &img.ProcessedAtMs,
		)
		if errors.Is(scanErr, pgx.ErrNoRows) {
			// Domain not-found is NOT a DB failure for the circuit breaker.
			notFound = true
			return nil
		}
		if scanErr != nil && s.metrics != nil {
			s.metrics.DBErrors.Add(1)
		}
		return scanErr
	})
	if err != nil {
		return nil, err
	}
	if notFound || img.Status == model.StatusDeleted {
		return nil, model.ErrNotFound
	}
	return &img, nil
}

func (s *Store) List(ctx context.Context, ownerID, afterID string, limit int) ([]*model.Image, error) {
	var imgs []*model.Image
	err := s.execCB(func() error {
		qctx, cancel := context.WithTimeout(ctx, s.timeout)
		defer cancel()
		if s.metrics != nil {
			s.metrics.DBQueries.Add(1)
		}
		var (
			rows pgx.Rows
			qerr error
		)
		if afterID == "" {
			rows, qerr = s.pool.Query(qctx, `
				SELECT id, owner_id, bucket, object_key, content_type,
				       size_bytes, width, height, checksum, status,
				       created_at_ms, processed_at_ms
				FROM images
				WHERE owner_id = $1 AND status <> 3
				ORDER BY id DESC
				LIMIT $2
			`, ownerID, limit)
		} else {
			rows, qerr = s.pool.Query(qctx, `
				SELECT id, owner_id, bucket, object_key, content_type,
				       size_bytes, width, height, checksum, status,
				       created_at_ms, processed_at_ms
				FROM images
				WHERE owner_id = $1 AND status <> 3 AND id < $2
				ORDER BY id DESC
				LIMIT $3
			`, ownerID, afterID, limit)
		}
		if qerr != nil {
			if s.metrics != nil {
				s.metrics.DBErrors.Add(1)
			}
			return qerr
		}
		defer rows.Close()

		imgs = make([]*model.Image, 0, limit)
		for rows.Next() {
			var img model.Image
			if err := rows.Scan(
				&img.ID, &img.OwnerID, &img.Bucket, &img.ObjectKey, &img.ContentType,
				&img.SizeBytes, &img.Width, &img.Height, &img.Checksum, &img.Status,
				&img.CreatedAtMs, &img.ProcessedAtMs,
			); err != nil {
				if s.metrics != nil {
					s.metrics.DBErrors.Add(1)
				}
				return err
			}
			imgs = append(imgs, &img)
		}
		if err := rows.Err(); err != nil {
			if s.metrics != nil {
				s.metrics.DBErrors.Add(1)
			}
			return err
		}
		return nil
	})
	return imgs, err
}

// Create inserts a new image metadata row idempotently on idempotencyKey.
// Returns (image, createdNew, error).
func (s *Store) Create(ctx context.Context, img *model.Image, idempotencyKey string) (*model.Image, bool, error) {
	var out *model.Image
	var createdNew bool

	err := s.execCB(func() error {
		qctx, cancel := context.WithTimeout(ctx, s.timeout)
		defer cancel()
		if s.metrics != nil {
			s.metrics.DBQueries.Add(1)
		}

		tx, err := s.pool.Begin(qctx)
		if err != nil {
			if s.metrics != nil {
				s.metrics.DBErrors.Add(1)
			}
			return err
		}
		defer func() { _ = tx.Rollback(qctx) }()

		var existingID string
		err = tx.QueryRow(qctx, `
			INSERT INTO idempotency_keys (idempotency_key, image_id, created_at_ms)
			VALUES ($1, $2, $3)
			ON CONFLICT (idempotency_key) DO UPDATE SET idempotency_key = EXCLUDED.idempotency_key
			RETURNING image_id
		`, idempotencyKey, img.ID, img.CreatedAtMs).Scan(&existingID)
		if err != nil {
			if s.metrics != nil {
				s.metrics.DBErrors.Add(1)
			}
			return err
		}

		if existingID != img.ID {
			// Replay of an already-committed idempotency key.
			var existing model.Image
			err = tx.QueryRow(qctx, `
				SELECT id, owner_id, bucket, object_key, content_type,
				       size_bytes, width, height, checksum, status,
				       created_at_ms, processed_at_ms
				FROM images WHERE id = $1
			`, existingID).Scan(
				&existing.ID, &existing.OwnerID, &existing.Bucket, &existing.ObjectKey, &existing.ContentType,
				&existing.SizeBytes, &existing.Width, &existing.Height, &existing.Checksum, &existing.Status,
				&existing.CreatedAtMs, &existing.ProcessedAtMs,
			)
			if err != nil {
				if s.metrics != nil {
					s.metrics.DBErrors.Add(1)
				}
				return err
			}
			if err := tx.Commit(qctx); err != nil {
				return err
			}
			out = &existing
			createdNew = false
			return nil
		}

		_, err = tx.Exec(qctx, `
			INSERT INTO images (
				id, owner_id, bucket, object_key, content_type,
				size_bytes, width, height, checksum, status,
				created_at_ms, processed_at_ms
			) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12)
		`,
			img.ID, img.OwnerID, img.Bucket, img.ObjectKey, img.ContentType,
			img.SizeBytes, img.Width, img.Height, img.Checksum, img.Status,
			img.CreatedAtMs, img.ProcessedAtMs,
		)
		if err != nil {
			if s.metrics != nil {
				s.metrics.DBErrors.Add(1)
			}
			return err
		}

		if err := tx.Commit(qctx); err != nil {
			if s.metrics != nil {
				s.metrics.DBErrors.Add(1)
			}
			return err
		}
		out = img
		createdNew = true
		return nil
	})
	return out, createdNew, err
}

// MarkReady transitions a PENDING image to READY with extracted dimensions.
// Idempotent: safe under Kafka at-least-once redelivery.
func (s *Store) MarkReady(ctx context.Context, id string, width, height int32, processedAtMs int64) (bool, error) {
	var updated bool
	err := s.execCB(func() error {
		qctx, cancel := context.WithTimeout(ctx, s.timeout)
		defer cancel()
		if s.metrics != nil {
			s.metrics.DBQueries.Add(1)
		}
		tag, err := s.pool.Exec(qctx, `
			UPDATE images
			SET status = $2, width = $3, height = $4, processed_at_ms = $5
			WHERE id = $1 AND status = $6
		`, id, model.StatusReady, width, height, processedAtMs, model.StatusPending)
		if err != nil {
			if s.metrics != nil {
				s.metrics.DBErrors.Add(1)
			}
			return err
		}
		updated = tag.RowsAffected() > 0
		return nil
	})
	return updated, err
}

// Delete soft-deletes an image.
func (s *Store) Delete(ctx context.Context, id string) error {
	var notFound bool
	err := s.execCB(func() error {
		qctx, cancel := context.WithTimeout(ctx, s.timeout)
		defer cancel()
		if s.metrics != nil {
			s.metrics.DBQueries.Add(1)
		}
		tag, err := s.pool.Exec(qctx, `
			UPDATE images SET status = $2
			WHERE id = $1 AND status <> $2
		`, id, model.StatusDeleted)
		if err != nil {
			if s.metrics != nil {
				s.metrics.DBErrors.Add(1)
			}
			return err
		}
		if tag.RowsAffected() == 0 {
			notFound = true
		}
		return nil
	})
	if err != nil {
		return err
	}
	if notFound {
		return model.ErrNotFound
	}
	return nil
}
