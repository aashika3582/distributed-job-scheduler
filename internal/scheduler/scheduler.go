package scheduler

import (
	"context"
	"encoding/json"
	"sync"
	"time"

	"github.com/distributed-scheduler/scheduler/internal/config"
	"github.com/distributed-scheduler/scheduler/internal/election"
	"github.com/distributed-scheduler/scheduler/internal/heartbeat"
	"github.com/distributed-scheduler/scheduler/internal/model"
	"github.com/distributed-scheduler/scheduler/internal/observability"
	"github.com/distributed-scheduler/scheduler/internal/retry"
	"github.com/distributed-scheduler/scheduler/internal/storage/postgres"
	"github.com/distributed-scheduler/scheduler/internal/storage/redis"
	"github.com/google/uuid"
	"go.uber.org/zap"
)

// ============================================================================
// Scheduler / Master Node
//
// Responsibilities:
//   1. Only active when leader (via leader election)
//   2. Polls PostgreSQL/Redis for ready jobs
//   3. Assigns jobs to workers with available capacity
//   4. Manages job state transitions (pending → queued → assigned)
//   5. Handles delayed job promotion
//   6. Reclaims expired leases
//   7. Routes failed jobs to retry or DLQ
//
// Multi-scheduler architecture:
//   - Multiple scheduler instances can run simultaneously.
//   - Leader election ensures only one actively schedules.
//   - On leader failure, the next scheduler acquires leadership
//     and resumes scheduling from where the previous left off.
//   - PostgreSQL is the source of truth; Redis is the scheduling queue.
//
// Scheduling algorithm:
//   1. Prometheus loop (200ms tick):
//      a. Poll delayed ZSET for jobs whose time has come → promote to queue
//      b. For each queue, SELECT FOR UPDATE SKIP LOCKED to claim a batch
//      c. For each claimed job, push to an available worker via gRPC
//      d. Update job status to 'assigned' with a lease
//
//   2. Lease management:
//      - Each assignment creates a lease (lease_id, lease_expires_at).
//      - Worker must heartbeat to renew the lease.
//      - If lease expires → job is reclaimed and retried/DLQ'd.
//
// Concurrency hazards:
//   - Two schedulers may try to assign the same job simultaneously.
//     Solved by SELECT FOR UPDATE SKIP LOCKED — the second scheduler
//     gets no rows and skips.
//   - Worker may receive two jobs while at capacity.
//     Solved by checking worker capacity before assignment.
//
// Recovery after leader failure:
//   1. Leader's lease expires in scheduler_leases table.
//   2. New leader acquires lease.
//   3. New leader starts the scheduling loop.
//   4. Jobs in 'assigned' status with expired leases are reclaimed.
//   5. Jobs in 'queued' status are picked up normally.
//   6. No jobs are lost because PostgreSQL persists everything.
// ============================================================================

type Scheduler struct {
	config     config.SchedulerConfig
	pgStore    *postgres.Store
	redisStore *redis.Store
	elector    *election.LeaderElector
	detector   *heartbeat.FailureDetector
	logger     *zap.Logger
	metrics    *observability.Metrics
	retrySched *retry.RetryScheduler

	// workerPool manages connections to available workers
	workerPool *WorkerPool

	cancel context.CancelFunc
	wg     sync.WaitGroup
}

func New(
	cfg config.SchedulerConfig,
	pgStore *postgres.Store,
	redisStore *redis.Store,
	elector *election.LeaderElector,
	detector *heartbeat.FailureDetector,
	logger *zap.Logger,
	metrics *observability.Metrics,
) *Scheduler {
	retryCfg := retry.DefaultConfig()
	retryCfg.MaxRetries = cfg.MaxConcurrentJobs // placeholder, per-job max is on the job itself

	return &Scheduler{
		config:     cfg,
		pgStore:    pgStore,
		redisStore: redisStore,
		elector:    elector,
		detector:   detector,
		logger:     logger,
		metrics:    metrics,
		retrySched: retry.New(retryCfg),
		workerPool: NewWorkerPool(),
	}
}

func (s *Scheduler) Start(ctx context.Context) {
	ctx, cancel := context.WithCancel(ctx)
	s.cancel = cancel

	// Start leader election
	s.elector.Start(ctx)

	// Start failure detector
	s.detector.Start(ctx)

	// Start scheduling loops
	s.wg.Add(3)
	go s.schedulingLoop(ctx)
	go s.delayedPromotionLoop(ctx)
	go s.leaseReclamationLoop(ctx)
}

func (s *Scheduler) Stop() {
	if s.cancel != nil {
		s.cancel()
	}
	s.wg.Wait()
	s.elector.Stop()
	s.detector.Stop()
}

// schedulingLoop is the main loop that assigns jobs to workers.
func (s *Scheduler) schedulingLoop(ctx context.Context) {
	defer s.wg.Done()

	ticker := time.NewTicker(s.config.PollInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			if !s.elector.IsLeader() {
				continue
			}
			s.scheduleBatch(ctx)
		}
	}
}

func (s *Scheduler) scheduleBatch(ctx context.Context) {
	workers, err := s.pgStore.ListWorkers(ctx)
	if err != nil {
		s.logger.Error("failed to list workers", zap.Error(err))
		return
	}

	if len(workers) == 0 {
		return
	}

	// Find workers with available capacity
	available := make([]model.Worker, 0)
	for _, w := range workers {
		if w.Status == model.WorkerStatusOnline && w.AvailableCapacity() > 0 {
			available = append(available, w)
		}
	}

	if len(available) == 0 {
		return
	}

	// Claim and assign jobs
	assigned := 0
	for _, worker := range available {
		for assigned < s.config.BatchSize {
			if worker.CurrentLoad >= worker.Capacity {
				break
			}

			leaseID := uuid.New()
			job, err := s.pgStore.ClaimNextJob(ctx, worker.ID, leaseID, "*", s.config.LeaseDuration)
			if err != nil {
				s.logger.Error("failed to claim job", zap.Error(err))
				break
			}
			if job == nil {
				break // No more jobs available
			}

			// Push to worker via gRPC (in production)
			// For now, track in Redis
			if err := s.redisStore.TrackProcessing(ctx, job.ID, time.Now().Add(s.config.LeaseDuration)); err != nil {
				s.logger.Error("failed to track processing", zap.Error(err))
			}
			if err := s.redisStore.TrackWorkerJob(ctx, worker.ID.String(), job.ID); err != nil {
				s.logger.Error("failed to track worker job", zap.Error(err))
			}
			if err := s.redisStore.CacheJobMetadata(ctx, job.ID, job.Queue, string(job.Status), job.Priority); err != nil {
				s.logger.Error("failed to cache job metadata", zap.Error(err))
			}

			s.logger.Info("assigned job to worker",
				zap.String("job_id", job.ID.String()),
				zap.String("worker_id", worker.ID.String()),
				zap.String("queue", job.Queue),
			)
			assigned++
		}
	}

	if assigned > 0 {
		s.logger.Debug("scheduled batch", zap.Int("assigned", assigned))
	}
}

// delayedPromotionLoop moves delayed jobs to the active queue when their time comes.
func (s *Scheduler) delayedPromotionLoop(ctx context.Context) {
	defer s.wg.Done()

	ticker := time.NewTicker(s.config.DelayedPollInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			if !s.elector.IsLeader() {
				continue
			}
			s.promoteDelayed(ctx)
		}
	}
}

func (s *Scheduler) promoteDelayed(ctx context.Context) {
	promoted, err := s.redisStore.PromoteDelayedJobs(ctx, s.config.BatchSize)
	if err != nil {
		s.logger.Error("failed to promote delayed jobs", zap.Error(err))
		return
	}

	for _, dj := range promoted {
		// Look up the job to get its queue
		job, err := s.pgStore.GetJob(ctx, dj.JobID)
		if err != nil || job == nil {
			s.logger.Error("failed to look up delayed job", zap.Error(err), zap.String("job_id", dj.JobID.String()))
			continue
		}

		if err := s.redisStore.EnqueueJob(ctx, job.Queue, job.ID); err != nil {
			s.logger.Error("failed to enqueue promoted job", zap.Error(err))
			continue
		}

		s.logger.Debug("promoted delayed job", zap.String("job_id", dj.JobID.String()))
	}
}

// leaseReclamationLoop periodically reclaims tasks from dead workers.
func (s *Scheduler) leaseReclamationLoop(ctx context.Context) {
	defer s.wg.Done()

	ticker := time.NewTicker(s.config.TaskReclaimInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			if !s.elector.IsLeader() {
				continue
			}
			s.reclaimExpired(ctx)
		}
	}
}

func (s *Scheduler) reclaimExpired(ctx context.Context) {
	jobs, err := s.detector.ReclaimExpiredLeases(ctx)
	if err != nil {
		s.logger.Error("failed to reclaim expired leases", zap.Error(err))
		return
	}

	for i := range jobs {
		job := &jobs[i]
		s.handleReclaimedJob(ctx, job)
	}
}

func (s *Scheduler) handleReclaimedJob(ctx context.Context, job *model.Job) {
	retryCfg := retry.DefaultConfig()
	action := s.retrySched.HandleFailure(job.RetryCount, nil, true)

	switch action.Type {
	case retry.ActionRetry:
		nextSchedule := time.Now().Add(action.Delay)
		currentRetry, maxRetries, err := s.pgStore.IncrementRetryAndSchedule(ctx, job.ID, nextSchedule)
		if err != nil {
			s.logger.Error("failed to schedule retry", zap.Error(err))
			return
		}
		if currentRetry <= maxRetries {
			if err := s.redisStore.ScheduleDelayed(ctx, job.ID, nextSchedule); err != nil {
				s.logger.Error("failed to enqueue retry", zap.Error(err))
			}
			if s.metrics != nil {
				s.metrics.TasksRetried.Inc()
			}
			s.logger.Info("scheduling retry",
				zap.String("job_id", job.ID.String()),
				zap.Int("attempt", currentRetry),
				zap.Duration("delay", action.Delay),
			)
		}

	case retry.ActionDLQ:
		errMsg := "max retries exhausted after lease reclaim"
		if job.ErrorMessage != nil {
			errMsg = *job.ErrorMessage
		}
		if err := s.pgStore.MoveToDLQ(ctx, job, errMsg, "lease_expired_max_retries"); err != nil {
			s.logger.Error("failed to move to DLQ", zap.Error(err))
			return
		}
		s.pgStore.UpdateJobStatus(ctx, job.ID, job.Status, model.JobStatusDeadLetter)

		if s.metrics != nil {
			s.metrics.TasksDeadLettered.Inc()
		}
		s.logger.Warn("job moved to DLQ after lease reclaim",
			zap.String("job_id", job.ID.String()),
			zap.Int("retry_count", job.RetryCount),
		)
	}
}

// HandleWorkerComplete is called when a worker reports job completion.
func (s *Scheduler) HandleWorkerComplete(ctx context.Context, jobID uuid.UUID, result json.RawMessage) error {
	job, err := s.pgStore.GetJob(ctx, jobID)
	if err != nil || job == nil {
		return err
	}

	if err := s.pgStore.CompleteJob(ctx, jobID, result); err != nil {
		return err
	}

	s.redisStore.UntrackProcessing(ctx, jobID)
	if job.AssignedWorker != nil {
		s.redisStore.UntrackWorkerJob(ctx, job.AssignedWorker.String(), jobID)
	}
	s.redisStore.InvalidateJobMetadata(ctx, jobID)

	if s.metrics != nil {
		s.metrics.TasksCompleted.Inc()
	}

	return nil
}

// HandleWorkerFailure is called when a worker reports job failure.
func (s *Scheduler) HandleWorkerFailure(ctx context.Context, jobID uuid.UUID, errMsg string, retryable bool) error {
	job, err := s.pgStore.GetJob(ctx, jobID)
	if err != nil || job == nil {
		return err
	}

	if err := s.pgStore.FailJob(ctx, jobID, errMsg); err != nil {
		return err
	}

	if s.metrics != nil {
		s.metrics.TasksFailed.Inc()
	}

	retryCfg := retry.DefaultConfig()
	action := s.retrySched.HandleFailure(job.RetryCount, err, retryable)

	switch action.Type {
	case retry.ActionRetry:
		nextSchedule := time.Now().Add(action.Delay)
		_, _, err := s.pgStore.IncrementRetryAndSchedule(ctx, jobID, nextSchedule)
		if err != nil {
			s.logger.Error("failed to schedule retry", zap.Error(err))
		}
		s.redisStore.ScheduleDelayed(ctx, jobID, nextSchedule)

		if s.metrics != nil {
			s.metrics.TasksRetried.Inc()
		}

	case retry.ActionDLQ:
		s.pgStore.MoveToDLQ(ctx, job, errMsg, "max_retries_exceeded")
		s.pgStore.UpdateJobStatus(ctx, jobID, job.Status, model.JobStatusDeadLetter)
		if s.metrics != nil {
			s.metrics.TasksDeadLettered.Inc()
		}
	}

	return nil
}
