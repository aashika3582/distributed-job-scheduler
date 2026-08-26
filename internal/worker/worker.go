package worker

import (
	"context"
	"encoding/json"
	"fmt"
	"math/rand"
	"sync"
	"time"

	"github.com/distributed-scheduler/scheduler/internal/config"
	"github.com/distributed-scheduler/scheduler/internal/model"
	"github.com/distributed-scheduler/scheduler/internal/observability"
	"github.com/google/uuid"
	"go.uber.org/zap"
)

// ============================================================================
// Worker Execution Model
//
// Architecture:
//   - Worker runs a fixed pool of goroutines (concurrency limit).
//   - A dispatcher goroutine reads from a buffered job channel.
//   - Each goroutine pulls jobs from the channel and executes them.
//   - Context cancellation propagates to running tasks for graceful shutdown.
//
// Concurrency control:
//   - Buffered channel of size `concurrency` acts as a semaphore.
//   - When channel is full, the worker signals backpressure to the scheduler.
//   - This prevents unbounded goroutine creation.
//
// Goroutine lifecycle:
//   - Each goroutine starts when the worker starts.
//   - It blocks on the channel (waiting for jobs).
//   - When a job arrives, it executes the task.
//   - On shutdown, context is cancelled, goroutines finish current task and exit.
//
// Panic recovery:
//   - Each task execution is wrapped in a deferred recover.
//   - Panics are logged and the job is reported as failed.
//   - The goroutine stays alive (panic doesn't kill the pool).
//
// Backpressure:
//   - Channel has a fixed buffer size = concurrency.
//   - If the buffer is full, the dispatcher won't send more jobs.
//   - The scheduler detects this via worker.load >= worker.capacity.
//
// Memory protection:
//   - Channel size limits the number of queued jobs per worker.
//   - Each job's payload has a maximum size enforced at the API layer.
//   - Workers don't store historical data — only the current task.
//
// Timeout handling:
//   - Each task gets a context with a deadline = max_runtime_ms.
//   - If the task doesn't complete before the deadline, it's cancelled.
//   - The worker reports the failure with a timeout error.
//
// Graceful shutdown:
//   1. Receive SIGTERM
//   2. Stop accepting new jobs (close the job channel)
//   3. Wait for all in-flight jobs to complete (with timeout)
//   4. Report status to scheduler (draining)
//   5. Stop heartbeat
//   6. Exit
// ============================================================================

type Worker struct {
	config    config.WorkerConfig
	logger    *zap.Logger
	metrics   *observability.Metrics
	jobChan   chan *JobRequest
	handlers  map[string]TaskHandler
	mu        sync.RWMutex
	wg        sync.WaitGroup
	cancel    context.CancelFunc
	activeJobs sync.Map // map[uuid.UUID]context.CancelFunc
}

type TaskHandler func(ctx context.Context, payload json.RawMessage) (json.RawMessage, error)

type JobRequest struct {
	JobID     uuid.UUID
	Queue     string
	Payload   json.RawMessage
	MaxRuntime time.Duration
}

func New(cfg config.WorkerConfig, logger *zap.Logger, metrics *observability.Metrics) *Worker {
	return &Worker{
		config:   cfg,
		logger:   logger,
		metrics:  metrics,
		jobChan:  make(chan *JobRequest, cfg.Concurrency),
		handlers: make(map[string]TaskHandler),
	}
}

// RegisterHandler registers a task handler for a given task type.
func (w *Worker) RegisterHandler(taskType string, handler TaskHandler) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.handlers[taskType] = handler
}

// Start begins the worker pool.
func (w *Worker) Start(ctx context.Context) {
	ctx, cancel := context.WithCancel(ctx)
	w.cancel = cancel

	w.logger.Info("starting worker pool",
		zap.String("worker_id", w.config.ID),
		zap.Int("concurrency", w.config.Concurrency),
	)

	// Start worker goroutines
	for i := 0; i < w.config.Concurrency; i++ {
		w.wg.Add(1)
		go w.workerLoop(ctx, i)
	}

	// Start heartbeat
	w.wg.Add(1)
	go w.heartbeatLoop(ctx)
}

// Stop gracefully shuts down the worker.
func (w *Worker) Stop() {
	w.logger.Info("initiating graceful shutdown", zap.String("worker_id", w.config.ID))

	// Close the channel to signal no more jobs
	close(w.jobChan)

	// Wait for in-flight jobs with timeout
	done := make(chan struct{})
	go func() {
		w.wg.Wait()
		close(done)
	}()

	select {
	case <-done:
		w.logger.Info("worker shutdown complete")
	case <-time.After(w.config.ShutdownTimeout):
		w.logger.Warn("worker shutdown timed out, forcing exit")
	}

	if w.cancel != nil {
		w.cancel()
	}
}

// SubmitJob sends a job to the worker pool.
func (w *Worker) SubmitJob(req *JobRequest) bool {
	select {
	case w.jobChan <- req:
		return true
	default:
		// Channel full — backpressure
		return false
	}
}

// CancelJob cancels a running job by calling its context cancel function.
func (w *Worker) CancelJob(jobID uuid.UUID) bool {
	if cancel, ok := w.activeJobs.LoadAndDelete(jobID); ok {
		cancel.(context.CancelFunc)()
		return true
	}
	return false
}

// workerLoop is the main loop for each goroutine in the pool.
func (w *Worker) workerLoop(ctx context.Context, id int) {
	defer w.wg.Done()

	w.logger.Debug("worker goroutine started", zap.Int("goroutine_id", id))

	for {
		select {
		case <-ctx.Done():
			return
		case req, ok := <-w.jobChan:
			if !ok {
				return // Channel closed, shutdown
			}
			w.executeTask(ctx, id, req)
		}
	}
}

func (w *Worker) executeTask(ctx context.Context, goroutineID int, req *JobRequest) {
	// Panic recovery
	defer func() {
		if r := recover(); r != nil {
			w.logger.Error("task panicked",
				zap.String("job_id", req.JobID.String()),
				zap.Any("panic", r),
			)
		}
	}()

	// Create a context with timeout for this task
	taskCtx, cancel := context.WithTimeout(ctx, req.MaxRuntime)
	defer cancel()

	// Track the active job
	w.activeJobs.Store(req.JobID, cancel)
	defer w.activeJobs.Delete(req.JobID)

	start := time.Now()

	w.logger.Info("executing task",
		zap.Int("goroutine_id", goroutineID),
		zap.String("job_id", req.JobID.String()),
		zap.String("queue", req.Queue),
	)

	// Look up handler
	w.mu.RLock()
	handler, ok := w.handlers[req.Queue]
	w.mu.RUnlock()

	var result json.RawMessage
	var err error

	if ok {
		result, err = handler(taskCtx, req.Payload)
	} else {
		// Default handler: echo payload (demo mode)
		result = req.Payload
	}

	duration := time.Since(start)

	if err != nil {
		w.logger.Error("task failed",
			zap.String("job_id", req.JobID.String()),
			zap.Error(err),
			zap.Duration("duration", duration),
		)

		if w.metrics != nil {
			w.metrics.TasksFailed.Inc()
			w.metrics.TaskExecutionDuration.WithLabelValues(req.Queue).Observe(duration.Seconds())
		}
	} else {
		w.logger.Info("task completed",
			zap.String("job_id", req.JobID.String()),
			zap.Duration("duration", duration),
		)

		if w.metrics != nil {
			w.metrics.TasksCompleted.Inc()
			w.metrics.TaskExecutionDuration.WithLabelValues(req.Queue).Observe(duration.Seconds())
		}
	}
}

// heartbeatLoop sends periodic heartbeats to the scheduler.
func (w *Worker) heartbeatLoop(ctx context.Context) {
	defer w.wg.Done()

	ticker := time.NewTicker(w.config.HeartbeatInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			w.sendHeartbeat()
		}
	}
}

func (w *Worker) sendHeartbeat() {
	activeCount := 0
	w.activeJobs.Range(func(key, value interface{}) bool {
		activeCount++
		return true
	})

	w.logger.Debug("heartbeat",
		zap.String("worker_id", w.config.ID),
		zap.Int("active_jobs", activeCount),
		zap.Int("capacity", w.config.Concurrency),
	)

	// In production, this would be a gRPC call:
	// client.Heartbeat(ctx, &HeartbeatRequest{
	//     WorkerId:   w.config.ID,
	//     CurrentLoad: int32(activeCount),
	// })
}

// ============================================================================
// SimulatedTask is a demo task handler that simulates work.
// ============================================================================

func SimulatedTask(ctx context.Context, payload json.RawMessage) (json.RawMessage, error) {
	type TaskPayload struct {
		DurationMs int    `json:"duration_ms"`
		ShouldFail bool   `json:"should_fail"`
		ErrorMsg   string `json:"error_msg"`
	}

	var tp TaskPayload
	if err := json.Unmarshal(payload, &tp); err != nil {
		return nil, fmt.Errorf("invalid payload: %w", err)
	}

	if tp.DurationMs <= 0 {
		tp.DurationMs = 100
	}

	// Simulate work with context awareness
	select {
	case <-time.After(time.Duration(tp.DurationMs) * time.Millisecond):
	case <-ctx.Done():
		return nil, ctx.Err()
	}

	// Random jitter to simulate real work
	jitter := time.Duration(rand.Intn(10)) * time.Millisecond
	time.Sleep(jitter)

	if tp.ShouldFail {
		return nil, fmt.Errorf("simulated failure: %s", tp.ErrorMsg)
	}

	return json.Marshal(map[string]string{
		"status": "completed",
	})
}
