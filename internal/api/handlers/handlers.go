package handlers

import (
	"encoding/json"
	"math"
	"net/http"
	"strconv"
	"time"

	"github.com/distributed-scheduler/scheduler/internal/model"
	"github.com/distributed-scheduler/scheduler/internal/observability"
	"github.com/distributed-scheduler/scheduler/internal/security"
	"github.com/distributed-scheduler/scheduler/internal/storage/postgres"
	"github.com/distributed-scheduler/scheduler/internal/storage/redis"
	"github.com/google/uuid"
	"github.com/gorilla/mux"
	"go.uber.org/zap"
)

type Handler struct {
	pgStore  *postgres.Store
	redisStore *redis.Store
	logger   *zap.Logger
	metrics  *observability.Metrics
}

func NewHandler(
	pgStore *postgres.Store,
	redisStore *redis.Store,
	logger *zap.Logger,
	metrics *observability.Metrics,
) *Handler {
	return &Handler{
		pgStore:    pgStore,
		redisStore: redisStore,
		logger:     logger,
		metrics:    metrics,
	}
}

// ============================================================================
// POST /jobs — Submit a new job
// ============================================================================
//
// Idempotency:
//   - Client provides an idempotency_key in the request body.
//   - If a job with that key already exists, the existing job is returned
//     (HTTP 200 OK with the existing job, not 201).
//   - This prevents duplicate submissions from network retries.
//
// Flow:
//   1. Validate request
//   2. Check for existing idempotency key in PostgreSQL
//   3. Insert job with status='queued'
//   4. Enqueue in Redis
//   5. Return job ID
func (h *Handler) SubmitJob(w http.ResponseWriter, r *http.Request) {
	var req model.SubmitJobRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeError(w, http.StatusBadRequest, "INVALID_JSON", "invalid request body")
		return
	}

	// Validation
	if req.IdempotencyKey == "" {
		writeError(w, http.StatusBadRequest, "MISSING_IDEMPOTENCY_KEY", "idempotency_key is required")
		return
	}
	if err := security.ValidatePayload(req.Payload, 1<<20); err != nil {
		writeError(w, http.StatusBadRequest, "INVALID_PAYLOAD", err.Error())
		return
	}
	if err := security.ValidateQueueName(req.Queue); err != nil {
		writeError(w, http.StatusBadRequest, "INVALID_QUEUE", err.Error())
		return
	}

	// Idempotency check
	existing, err := h.pgStore.GetJobByIdempotencyKey(r.Context(), req.IdempotencyKey)
	if err != nil {
		h.logger.Error("failed to check idempotency", zap.Error(err))
		writeError(w, http.StatusInternalServerError, "INTERNAL_ERROR", "failed to check idempotency")
		return
	}
	if existing != nil {
		writeJSON(w, http.StatusOK, model.SubmitJobResponse{
			ID:          existing.ID,
			Status:      existing.Status,
			CreatedAt:   existing.CreatedAt,
			ScheduledAt: existing.ScheduledAt,
		})
		return
	}

	// Set defaults
	if req.Queue == "" {
		req.Queue = "default"
	}
	if req.Priority == 0 {
		req.Priority = 5
	}
	if req.MaxRetries == 0 {
		req.MaxRetries = 3
	}
	if req.MaxRuntimeMs == 0 {
		req.MaxRuntimeMs = 300000
	}

	scheduledAt := time.Now()
	if req.ScheduledAt != nil {
		scheduledAt = *req.ScheduledAt
	}

	tags, _ := json.Marshal(req.Tags)

	job := &model.Job{
		ID:             uuid.New(),
		IdempotencyKey: req.IdempotencyKey,
		Payload:        req.Payload,
		Queue:          req.Queue,
		Priority:       req.Priority,
		Status:         model.JobStatusQueued,
		MaxRetries:     req.MaxRetries,
		MaxRuntimeMs:   req.MaxRuntimeMs,
		ScheduledAt:    scheduledAt,
		Tags:           tags,
	}

	// Insert into PostgreSQL
	if err := h.pgStore.CreateJob(r.Context(), job); err != nil {
		h.logger.Error("failed to create job", zap.Error(err))
		writeError(w, http.StatusInternalServerError, "INTERNAL_ERROR", "failed to create job")
		return
	}

	// Enqueue in Redis for scheduler pickup
	if scheduledAt.After(time.Now()) {
		// Delayed job — put in delayed ZSET
		if err := h.redisStore.ScheduleDelayed(r.Context(), job.ID, scheduledAt); err != nil {
			h.logger.Error("failed to schedule delayed job", zap.Error(err), zap.String("job_id", job.ID.String()))
		}
	} else {
		// Immediate job — push to queue
		if err := h.redisStore.EnqueueJob(r.Context(), job.Queue, job.ID); err != nil {
			h.logger.Error("failed to enqueue job", zap.Error(err), zap.String("job_id", job.ID.String()))
		}
	}

	if h.metrics != nil {
		h.metrics.TasksSubmitted.Inc()
	}

	h.logger.Info("job submitted",
		zap.String("job_id", job.ID.String()),
		zap.String("queue", job.Queue),
		zap.Int16("priority", job.Priority),
	)

	writeJSON(w, http.StatusCreated, model.SubmitJobResponse{
		ID:          job.ID,
		Status:      job.Status,
		CreatedAt:   job.CreatedAt,
		ScheduledAt: job.ScheduledAt,
	})
}

// ============================================================================
// GET /jobs/{id} — Get job details
// ============================================================================

func (h *Handler) GetJob(w http.ResponseWriter, r *http.Request) {
	id, err := uuid.Parse(mux.Vars(r)["id"])
	if err != nil {
		writeError(w, http.StatusBadRequest, "INVALID_ID", "invalid job ID")
		return
	}

	job, err := h.pgStore.GetJob(r.Context(), id)
	if err != nil {
		h.logger.Error("failed to get job", zap.Error(err))
		writeError(w, http.StatusInternalServerError, "INTERNAL_ERROR", "failed to get job")
		return
	}
	if job == nil {
		writeError(w, http.StatusNotFound, "NOT_FOUND", "job not found")
		return
	}

	execs, err := h.pgStore.GetExecutions(r.Context(), id)
	if err != nil {
		h.logger.Error("failed to get executions", zap.Error(err))
		execs = nil
	}

	writeJSON(w, http.StatusOK, model.JobDetailResponse{
		Job:            *job,
		ExecutionCount: len(execs),
		Executions:     execs,
	})
}

// ============================================================================
// DELETE /jobs/{id} — Cancel a job
// ============================================================================

func (h *Handler) CancelJob(w http.ResponseWriter, r *http.Request) {
	id, err := uuid.Parse(mux.Vars(r)["id"])
	if err != nil {
		writeError(w, http.StatusBadRequest, "INVALID_ID", "invalid job ID")
		return
	}

	if err := h.pgStore.CancelJob(r.Context(), id); err != nil {
		h.logger.Error("failed to cancel job", zap.Error(err))
		writeError(w, http.StatusConflict, "CANNOT_CANCEL", err.Error())
		return
	}

	// Remove from Redis queues
	h.redisStore.Client().Del(r.Context(),
		"scheduler:jobs:"+id.String(),
	)

	if h.metrics != nil {
		h.metrics.TasksCancelled.Inc()
	}

	w.WriteHeader(http.StatusNoContent)
}

// ============================================================================
// GET /jobs — List jobs with filtering and pagination
// ============================================================================

func (h *Handler) ListJobs(w http.ResponseWriter, r *http.Request) {
	page, _ := strconv.Atoi(r.URL.Query().Get("page"))
	pageSize, _ := strconv.Atoi(r.URL.Query().Get("page_size"))
	if page < 1 {
		page = 1
	}
	if pageSize < 1 || pageSize > 100 {
		pageSize = 20
	}

	var status *model.JobStatus
	if s := r.URL.Query().Get("status"); s != "" {
		st := model.JobStatus(s)
		status = &st
	}
	queue := r.URL.Query().Get("queue")

	jobs, total, err := h.pgStore.ListJobs(r.Context(), status, queue, page, pageSize)
	if err != nil {
		h.logger.Error("failed to list jobs", zap.Error(err))
		writeError(w, http.StatusInternalServerError, "INTERNAL_ERROR", "failed to list jobs")
		return
	}

	writeJSON(w, http.StatusOK, model.JobListResponse{
		Jobs:       jobs,
		TotalCount: total,
		Page:       page,
		PageSize:   pageSize,
	})
}

// ============================================================================
// GET /queues — Queue statistics
// ============================================================================

func (h *Handler) GetQueueStats(w http.ResponseWriter, r *http.Request) {
	stats, err := h.pgStore.GetQueueStats(r.Context())
	if err != nil {
		h.logger.Error("failed to get queue stats", zap.Error(err))
		writeError(w, http.StatusInternalServerError, "INTERNAL_ERROR", "failed to get queue stats")
		return
	}
	writeJSON(w, http.StatusOK, model.QueueStatsResponse{Queues: stats})
}

// ============================================================================
// GET /workers — List active workers
// ============================================================================

func (h *Handler) ListWorkers(w http.ResponseWriter, r *http.Request) {
	workers, err := h.pgStore.ListWorkers(r.Context())
	if err != nil {
		h.logger.Error("failed to list workers", zap.Error(err))
		writeError(w, http.StatusInternalServerError, "INTERNAL_ERROR", "failed to list workers")
		return
	}
	writeJSON(w, http.StatusOK, model.WorkerListResponse{Workers: workers})
}

// ============================================================================
// GET /dlq — Dead letter queue inspection
// ============================================================================

func (h *Handler) ListDLQ(w http.ResponseWriter, r *http.Request) {
	page, _ := strconv.Atoi(r.URL.Query().Get("page"))
	pageSize, _ := strconv.Atoi(r.URL.Query().Get("page_size"))
	if page < 1 {
		page = 1
	}
	if pageSize < 1 || pageSize > 100 {
		pageSize = 20
	}

	jobs, total, err := h.pgStore.ListDLQ(r.Context(), page, pageSize)
	if err != nil {
		h.logger.Error("failed to list DLQ", zap.Error(err))
		writeError(w, http.StatusInternalServerError, "INTERNAL_ERROR", "failed to list DLQ")
		return
	}
	writeJSON(w, http.StatusOK, model.DLQListResponse{
		Jobs:       jobs,
		TotalCount: total,
		Page:       page,
		PageSize:   pageSize,
	})
}

// ============================================================================
// POST /dlq/{id}/requeue — Requeue a DLQ job
// ============================================================================

func (h *Handler) RequeueDLQ(w http.ResponseWriter, r *http.Request) {
	id, err := uuid.Parse(mux.Vars(r)["id"])
	if err != nil {
		writeError(w, http.StatusBadRequest, "INVALID_ID", "invalid DLQ job ID")
		return
	}

	newJob, err := h.pgStore.RequeueDLQ(r.Context(), id)
	if err != nil {
		h.logger.Error("failed to requeue DLQ job", zap.Error(err))
		writeError(w, http.StatusConflict, "REQUEUE_FAILED", err.Error())
		return
	}

	// Enqueue the new job
	if err := h.redisStore.EnqueueJob(r.Context(), newJob.Queue, newJob.ID); err != nil {
		h.logger.Error("failed to enqueue requeued job", zap.Error(err))
	}

	writeJSON(w, http.StatusCreated, model.SubmitJobResponse{
		ID:          newJob.ID,
		Status:      newJob.Status,
		CreatedAt:   newJob.CreatedAt,
		ScheduledAt: newJob.ScheduledAt,
	})
}

// ============================================================================
// GET /health — Health check
// ============================================================================

func (h *Handler) HealthCheck(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, http.StatusOK, map[string]string{"status": "healthy"})
}

// ============================================================================
// Helpers
// ============================================================================

func writeJSON(w http.ResponseWriter, code int, data interface{}) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	json.NewEncoder(w).Encode(data)
}

func writeError(w http.ResponseWriter, code int, errCode string, details string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	json.NewEncoder(w).Encode(model.ErrorResponse{
		Error:   errCode,
		Code:    errCode,
		Details: details,
	})
}
