package heartbeat

import (
	"context"
	"sync"
	"time"

	"github.com/distributed-scheduler/scheduler/internal/model"
	"github.com/distributed-scheduler/scheduler/internal/observability"
	"github.com/distributed-scheduler/scheduler/internal/storage/postgres"
	"go.uber.org/zap"
)

// ============================================================================
// Heartbeat & Failure Detection Protocol
//
// Worker → Scheduler: Heartbeat (every N seconds)
// Scheduler → Worker: ACK + optional cancel list
//
// Failure Detection:
//   - Scheduler tracks last_heartbeat for each worker in PostgreSQL.
//   - A periodic ticker checks for workers whose last_heartbeat exceeds
//     the configured timeout (e.g., 30 seconds).
//   - Dead workers are marked 'offline' and their active jobs are reclaimed.
//
// Why use leases with timestamps instead of "worker is alive" flags?
//   - A worker might be alive but partitioned from the scheduler.
//   - Without leases, the scheduler cannot reclaim tasks from a partitioned worker.
//   - Leases have expiration timestamps → if the worker fails to renew (heartbeat),
//     the lease expires and the task becomes available for reassignment.
//
// Why not use a separate lease server?
//   - PostgreSQL already provides ACID transactions.
//   - Adding a separate lease server (e.g., Chubby, ZooKeeper) adds complexity
//     without benefit for this scale.
//
// False positive prevention:
//   - We require N consecutive missed heartbeats before marking a worker dead.
//   - This handles transient network hiccups, GC pauses, and scheduler restarts.
//
// Clock considerations:
//   - Heartbeat timestamps are written by the worker and read by the scheduler.
//   - Clock skew between worker and scheduler can cause false positives.
//   - Mitigation: use timeout thresholds much larger than expected clock skew.
//   - In Docker/compose environments, clock skew is typically < 1ms.
//
// Target: <500ms failure detection under normal conditions.
//   - Heartbeat interval: 5s
//   - Check interval: 1s
//   - Timeout: 15s (3 missed heartbeats)
//   - Worst case: 15s + 1s = 16s for detection.
//   - For sub-500ms, reduce heartbeat interval to 500ms and timeout to 2s.
//   - Tradeoff: more frequent heartbeats = more load on scheduler DB.
//
// Cannot guarantee <500ms under arbitrary partitions:
//   - If network silently drops packets, the worker doesn't know it's partitioned.
//   - The scheduler must wait for the lease to expire before reclaiming.
//   - This is an inherent limitation of failure detectors in asynchronous systems.
// ============================================================================

type FailureDetector struct {
	pgStore  *postgres.Store
	logger   *zap.Logger
	metrics  *observability.Metrics
	interval time.Duration
	timeout  time.Duration
	cancel   context.CancelFunc
	mu       sync.Mutex
}

func NewFailureDetector(
	pgStore *postgres.Store,
	logger *zap.Logger,
	metrics *observability.Metrics,
	interval, timeout time.Duration,
) *FailureDetector {
	return &FailureDetector{
		pgStore:  pgStore,
		logger:   logger,
		metrics:  metrics,
		interval: interval,
		timeout:  timeout,
	}
}

func (fd *FailureDetector) Start(ctx context.Context) {
	ctx, cancel := context.WithCancel(ctx)
	fd.mu.Lock()
	fd.cancel = cancel
	fd.mu.Unlock()

	go fd.detectionLoop(ctx)
}

func (fd *FailureDetector) Stop() {
	fd.mu.Lock()
	defer fd.mu.Unlock()
	if fd.cancel != nil {
		fd.cancel()
	}
}

func (fd *FailureDetector) detectionLoop(ctx context.Context) {
	ticker := time.NewTicker(fd.interval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			fd.detectAndRecover(ctx)
		}
	}
}

// detectAndRecover identifies dead workers and recovers their tasks.
func (fd *FailureDetector) detectAndRecover(ctx context.Context) {
	// Step 1: Mark dead workers
	deadWorkers, err := fd.pgStore.MarkDeadWorkers(ctx, fd.timeout)
	if err != nil {
		fd.logger.Error("failed to mark dead workers", zap.Error(err))
		return
	}

	if len(deadWorkers) == 0 {
		return
	}

	fd.logger.Warn("detected dead workers",
		zap.Int("count", len(deadWorkers)),
	)

	for _, w := range deadWorkers {
		fd.logger.Warn("worker marked offline",
			zap.String("worker_id", w.ID.String()),
			zap.String("host", w.Host),
			zap.Time("last_heartbeat", w.LastHeartbeat),
		)

		if fd.metrics != nil {
			fd.metrics.WorkerFailures.Inc()
		}
	}

	// Step 2: Reclaim tasks from dead workers.
	// Jobs with expired leases will be found by ReclaimExpiredLeases.
	reclaimed, err := fd.pgStore.ReclaimExpiredLeases(ctx, 100)
	if err != nil {
		fd.logger.Error("failed to reclaim expired leases", zap.Error(err))
		return
	}

	if len(reclaimed) > 0 {
		fd.logger.Info("reclaimed tasks from dead workers",
			zap.Int("count", len(reclaimed)),
		)

		if fd.metrics != nil {
			for _, job := range reclaimed {
				fd.metrics.TasksReclaimed.Inc()
				if job.Status == model.JobStatusDeadLetter {
					fd.metrics.TasksDeadLettered.Inc()
				}
			}
		}
	}
}

// ReclaimExpiredLeases is a convenience wrapper for explicit reclamation calls.
func (fd *FailureDetector) ReclaimExpiredLeases(ctx context.Context) ([]model.Job, error) {
	return fd.pgStore.ReclaimExpiredLeases(ctx, 100)
}
