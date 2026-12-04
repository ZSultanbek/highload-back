package httpapi

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"strconv"
	"time"

	"github.com/ZSultanbek/highload-back/sis4/internal/cache"
	"github.com/ZSultanbek/highload-back/sis4/internal/db"
	"github.com/ZSultanbek/highload-back/sis4/internal/kafka"
	"github.com/ZSultanbek/highload-back/sis4/internal/metrics"
	"github.com/ZSultanbek/highload-back/sis4/internal/model"
	"github.com/ZSultanbek/highload-back/sis4/internal/resilience"
)

type Config struct {
	PodName          string
	RateLimitRPS     float64
	RateLimitBurst   int
	ReadBulkhead     int
	WriteBulkhead    int
	BulkheadWait     time.Duration
	SyncWorkDuration time.Duration // simulated inline processing for ?sync=1 benchmark
}

type Server struct {
	store    *db.Store
	cache    *cache.ImageCache
	producer *kafka.Producer
	metrics  *metrics.Registry
	cfg      Config

	limiter       *resilience.TokenBucket
	readBulkhead  *resilience.Bulkhead
	writeBulkhead *resilience.Bulkhead
	mux           *http.ServeMux
}

func New(store *db.Store, c *cache.ImageCache, prod *kafka.Producer, reg *metrics.Registry, cfg Config) *Server {
	if cfg.SyncWorkDuration <= 0 {
		cfg.SyncWorkDuration = 25 * time.Millisecond
	}
	if cfg.BulkheadWait <= 0 {
		cfg.BulkheadWait = 15 * time.Millisecond
	}
	s := &Server{
		store:         store,
		cache:         c,
		producer:      prod,
		metrics:       reg,
		cfg:           cfg,
		limiter:       resilience.NewTokenBucket(cfg.RateLimitRPS, cfg.RateLimitBurst),
		readBulkhead:  resilience.NewBulkhead(cfg.ReadBulkhead, cfg.BulkheadWait),
		writeBulkhead: resilience.NewBulkhead(cfg.WriteBulkhead, cfg.BulkheadWait),
		mux:           http.NewServeMux(),
	}

	s.mux.HandleFunc("POST /v1/images", s.handleCreate)
	s.mux.HandleFunc("GET /v1/images/{id}", s.handleGet)
	s.mux.HandleFunc("GET /v1/images", s.handleList)
	s.mux.HandleFunc("DELETE /v1/images/{id}", s.handleDelete)

	s.mux.HandleFunc("GET /healthz", s.handleHealthz)
	s.mux.HandleFunc("GET /readyz", s.handleReadyz)
	s.mux.HandleFunc("GET /metrics", reg.ServePrometheus)
	s.mux.HandleFunc("GET /stats", reg.ServeJSON)

	return s
}

func (s *Server) Handler() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if s.cfg.PodName != "" {
			w.Header().Set("X-Pod", s.cfg.PodName)
		}
		s.mux.ServeHTTP(w, r)
	})
}

type createReq struct {
	OwnerID        string `json:"owner_id"`
	ContentType    string `json:"content_type"`
	SizeBytes      int64  `json:"size_bytes"`
	Checksum       string `json:"checksum"`
	IdempotencyKey string `json:"idempotency_key"`
}

type imageResp struct {
	ID            string `json:"id"`
	OwnerID       string `json:"owner_id"`
	Bucket        string `json:"bucket"`
	ObjectKey     string `json:"object_key"`
	ContentType   string `json:"content_type"`
	SizeBytes     int64  `json:"size_bytes"`
	Width         int32  `json:"width"`
	Height        int32  `json:"height"`
	Checksum      string `json:"checksum"`
	Status        string `json:"status"`
	CreatedAtMs   int64  `json:"created_at_unix_ms"`
	ProcessedAtMs int64  `json:"processed_at_unix_ms,omitempty"`
}

type listResp struct {
	Images     []imageResp `json:"images"`
	NextCursor string      `json:"next_cursor"`
}

func (s *Server) checkRateLimit(w http.ResponseWriter) bool {
	if !s.limiter.Allow() {
		s.metrics.RateLimited.Add(1)
		s.recordStatus(http.StatusTooManyRequests)
		w.Header().Set("Retry-After", "1")
		writeErr(w, http.StatusTooManyRequests, model.ErrRateLimited.Error())
		return false
	}
	return true
}

func (s *Server) handleCreate(w http.ResponseWriter, r *http.Request) {
	s.metrics.HTTPRequestsTotal.Add(1)
	if !s.checkRateLimit(w) {
		return
	}
	release, err := s.writeBulkhead.Acquire(r.Context())
	if err != nil {
		s.metrics.BulkheadRejected.Add(1)
		s.recordStatus(http.StatusServiceUnavailable)
		w.Header().Set("Retry-After", "1")
		writeErr(w, http.StatusServiceUnavailable, model.ErrBulkheadFull.Error())
		return
	}
	s.metrics.InFlightWrites.Add(1)
	defer func() {
		s.metrics.InFlightWrites.Add(-1)
		release()
	}()

	var req createReq
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		s.recordStatus(http.StatusBadRequest)
		writeErr(w, http.StatusBadRequest, "invalid json")
		return
	}
	if req.OwnerID == "" || req.ContentType == "" || req.IdempotencyKey == "" {
		s.recordStatus(http.StatusBadRequest)
		writeErr(w, http.StatusBadRequest, "owner_id, content_type and idempotency_key are required")
		return
	}

	id := model.NewID()
	nowMs := time.Now().UnixMilli()
	syncMode := r.URL.Query().Get("sync") == "1"

	img := &model.Image{
		ID:          id,
		OwnerID:     req.OwnerID,
		Bucket:      "img-prod",
		ObjectKey:   model.ObjectKey(id),
		ContentType: req.ContentType,
		SizeBytes:   req.SizeBytes,
		Checksum:    req.Checksum,
		Status:      model.StatusPending,
		CreatedAtMs: nowMs,
	}

	saved, createdNew, err := s.store.Create(r.Context(), img, req.IdempotencyKey)
	if err != nil {
		s.writeDomainErr(w, err)
		return
	}

	if syncMode && createdNew {
		// Baseline synchronous mode (for Experiment 2 before/after):
		// blocks the HTTP handler while simulating thumbnail + EXIF extraction.
		timer := time.NewTimer(s.cfg.SyncWorkDuration)
		select {
		case <-timer.C:
		case <-r.Context().Done():
			timer.Stop()
			s.recordStatus(http.StatusGatewayTimeout)
			writeErr(w, http.StatusGatewayTimeout, "request cancelled during sync processing")
			return
		}
		procMs := time.Now().UnixMilli()
		_, _ = s.store.MarkReady(r.Context(), saved.ID, 1920, 1080, procMs)
		saved.Status = model.StatusReady
		saved.Width = 1920
		saved.Height = 1080
		saved.ProcessedAtMs = procMs
		w.Header().Set("X-Processing-Mode", "sync")
	} else if createdNew {
		w.Header().Set("X-Processing-Mode", "async")
		ev := model.ImageEvent{
			EventID:     model.NewID(),
			Type:        "image.uploaded",
			ImageID:     saved.ID,
			OwnerID:     saved.OwnerID,
			Bucket:      saved.Bucket,
			ObjectKey:   saved.ObjectKey,
			ContentType: saved.ContentType,
			SizeBytes:   saved.SizeBytes,
			ProducedMs:  time.Now().UnixMilli(),
			Attempt:     1,
		}
		if s.producer != nil {
			if perr := s.producer.Publish(r.Context(), ev); perr != nil {
				// Graceful degradation: metadata is already durable in Postgres (PENDING);
				// report degraded async queue status without failing the user upload.
				w.Header().Set("X-Async-Queued", "false")
			} else {
				w.Header().Set("X-Async-Queued", "true")
			}
		}
	}

	s.recordStatus(http.StatusCreated)
	writeJSON(w, http.StatusCreated, toResp(saved))
}

func (s *Server) handleGet(w http.ResponseWriter, r *http.Request) {
	s.metrics.HTTPRequestsTotal.Add(1)
	if !s.checkRateLimit(w) {
		return
	}
	release, err := s.readBulkhead.Acquire(r.Context())
	if err != nil {
		s.metrics.BulkheadRejected.Add(1)
		s.recordStatus(http.StatusServiceUnavailable)
		w.Header().Set("Retry-After", "1")
		writeErr(w, http.StatusServiceUnavailable, model.ErrBulkheadFull.Error())
		return
	}
	s.metrics.InFlightReads.Add(1)
	defer func() {
		s.metrics.InFlightReads.Add(-1)
		release()
	}()

	id := r.PathValue("id")
	if id == "" {
		s.recordStatus(http.StatusBadRequest)
		writeErr(w, http.StatusBadRequest, "id is required")
		return
	}

	bypass := r.URL.Query().Get("bypass_cache") == "1"
	img, cacheState, err := s.cache.GetOrLoad(r.Context(), id, bypass, func(ctx context.Context) (*model.Image, error) {
		return s.store.Get(ctx, id)
	})
	w.Header().Set("X-Cache", cacheState)
	if err != nil {
		s.writeDomainErr(w, err)
		return
	}

	s.recordStatus(http.StatusOK)
	writeJSON(w, http.StatusOK, toResp(img))
}

func (s *Server) handleList(w http.ResponseWriter, r *http.Request) {
	s.metrics.HTTPRequestsTotal.Add(1)
	if !s.checkRateLimit(w) {
		return
	}
	release, err := s.readBulkhead.Acquire(r.Context())
	if err != nil {
		s.metrics.BulkheadRejected.Add(1)
		s.recordStatus(http.StatusServiceUnavailable)
		w.Header().Set("Retry-After", "1")
		writeErr(w, http.StatusServiceUnavailable, model.ErrBulkheadFull.Error())
		return
	}
	s.metrics.InFlightReads.Add(1)
	defer func() {
		s.metrics.InFlightReads.Add(-1)
		release()
	}()

	ownerID := r.URL.Query().Get("owner_id")
	if ownerID == "" {
		s.recordStatus(http.StatusBadRequest)
		writeErr(w, http.StatusBadRequest, "owner_id is required")
		return
	}
	limit, _ := strconv.Atoi(r.URL.Query().Get("limit"))
	if limit <= 0 || limit > 200 {
		limit = 20
	}
	after, err := model.DecodeCursor(r.URL.Query().Get("cursor"))
	if err != nil {
		s.recordStatus(http.StatusBadRequest)
		writeErr(w, http.StatusBadRequest, "bad cursor")
		return
	}

	imgs, err := s.store.List(r.Context(), ownerID, after, limit+1)
	if err != nil {
		s.writeDomainErr(w, err)
		return
	}
	next := ""
	if len(imgs) > limit {
		next = model.EncodeCursor(imgs[limit-1].ID)
		imgs = imgs[:limit]
	}

	out := listResp{
		Images:     make([]imageResp, 0, len(imgs)),
		NextCursor: next,
	}
	for _, img := range imgs {
		out.Images = append(out.Images, toResp(img))
	}
	s.recordStatus(http.StatusOK)
	writeJSON(w, http.StatusOK, out)
}

func (s *Server) handleDelete(w http.ResponseWriter, r *http.Request) {
	s.metrics.HTTPRequestsTotal.Add(1)
	if !s.checkRateLimit(w) {
		return
	}
	release, err := s.writeBulkhead.Acquire(r.Context())
	if err != nil {
		s.metrics.BulkheadRejected.Add(1)
		s.recordStatus(http.StatusServiceUnavailable)
		writeErr(w, http.StatusServiceUnavailable, model.ErrBulkheadFull.Error())
		return
	}
	s.metrics.InFlightWrites.Add(1)
	defer func() {
		s.metrics.InFlightWrites.Add(-1)
		release()
	}()

	id := r.PathValue("id")
	if id == "" {
		s.recordStatus(http.StatusBadRequest)
		writeErr(w, http.StatusBadRequest, "id is required")
		return
	}
	if err := s.store.Delete(r.Context(), id); err != nil {
		s.writeDomainErr(w, err)
		return
	}
	s.cache.Invalidate(r.Context(), id)
	s.recordStatus(http.StatusNoContent)
	w.WriteHeader(http.StatusNoContent)
}

func (s *Server) handleHealthz(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, map[string]string{"status": "ok", "pod": s.cfg.PodName})
}

func (s *Server) handleReadyz(w http.ResponseWriter, r *http.Request) {
	// Readiness depends on Postgres (source of truth). Redis & Kafka degrade gracefully,
	// so a cache or broker hiccup must not evict healthy API pods from Service endpoints.
	if err := s.store.Ping(r.Context()); err != nil {
		writeErr(w, http.StatusServiceUnavailable, "postgres not ready")
		return
	}
	writeJSON(w, http.StatusOK, map[string]string{"status": "ready", "pod": s.cfg.PodName})
}

func (s *Server) recordStatus(code int) {
	switch {
	case code >= 200 && code < 300:
		s.metrics.HTTP2xx.Add(1)
	case code == http.StatusTooManyRequests:
		s.metrics.HTTP429.Add(1)
		s.metrics.HTTP4xx.Add(1)
	case code >= 400 && code < 500:
		s.metrics.HTTP4xx.Add(1)
	case code == http.StatusServiceUnavailable:
		s.metrics.HTTP503.Add(1)
		s.metrics.HTTP5xx.Add(1)
	case code >= 500:
		s.metrics.HTTP5xx.Add(1)
	}
}

func (s *Server) writeDomainErr(w http.ResponseWriter, err error) {
	switch {
	case errors.Is(err, model.ErrNotFound):
		s.recordStatus(http.StatusNotFound)
		writeErr(w, http.StatusNotFound, err.Error())
	case errors.Is(err, model.ErrInvalidArgument):
		s.recordStatus(http.StatusBadRequest)
		writeErr(w, http.StatusBadRequest, err.Error())
	case errors.Is(err, model.ErrCircuitOpen):
		s.recordStatus(http.StatusServiceUnavailable)
		w.Header().Set("Retry-After", "2")
		writeErr(w, http.StatusServiceUnavailable, err.Error())
	default:
		s.recordStatus(http.StatusServiceUnavailable)
		writeErr(w, http.StatusServiceUnavailable, err.Error())
	}
}

func toResp(img *model.Image) imageResp {
	return imageResp{
		ID:            img.ID,
		OwnerID:       img.OwnerID,
		Bucket:        img.Bucket,
		ObjectKey:     img.ObjectKey,
		ContentType:   img.ContentType,
		SizeBytes:     img.SizeBytes,
		Width:         img.Width,
		Height:        img.Height,
		Checksum:      img.Checksum,
		Status:        img.Status.String(),
		CreatedAtMs:   img.CreatedAtMs,
		ProcessedAtMs: img.ProcessedAtMs,
	}
}

func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(v)
}

func writeErr(w http.ResponseWriter, code int, msg string) {
	writeJSON(w, code, map[string]string{"error": msg})
}
