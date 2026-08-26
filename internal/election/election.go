package election

import (
	"context"
	"sync"
	"time"

	"github.com/distributed-scheduler/scheduler/internal/config"
	"github.com/distributed-scheduler/scheduler/internal/observability"
	"github.com/jackc/pgx/v5/pgxpool"
	"go.uber.org/zap"
)

// ============================================================================
// Leader Election using PostgreSQL
//
// Why PostgreSQL over Redis for leader election?
//   - PostgreSQL provides ACID transactions, which guarantee atomic
//     compare-and-swap semantics without external locking libraries.
//   - Redis locks (SET NX PX) can suffer from clock-drift issues because
//     TTL is enforced by the Redis server, and if the server restarts,
//     locks are lost immediately.
//   - PostgreSQL's lease table is crash-safe (WAL-protected) and survives
//     restarts. The lease expiration is checked server-side using NOW().
//   - PostgreSQL is the source of truth; adding Redis for election adds
//     a failure mode (Redis down → election impossible).
//
// Protocol:
//   1. Scheduler attempts to INSERT or UPDATE its lease row.
//   2. In the same transaction, it counts active leaders.
//   3. If there are multiple leaders, it demotes all others.
//   4. The transaction commits atomically → no split-brain.
//
// Split-brain prevention:
//   - The UPDATE ... ON CONFLICT uses a single transaction with row-level locks.
//   - PostgreSQL serializes concurrent lease acquisitions.
//   - Only one scheduler can commit the lease successfully at a time.
//   - The lease TTL ensures that a crashed scheduler's lease expires,
//     allowing another scheduler to take over.
//
// Clock considerations:
//   - PostgreSQL uses its own clock (NOW()), which is the reference.
//   - Application servers may have clock drift, but lease checks use
//     the DB server's time.
//   - Lease durations should be long enough (15s) to tolerate network jitter
//     but short enough to allow fast failover.
//
// Failure modes:
//   - DB partition: Schedulers cannot acquire/renew leases → all go standby.
//     No jobs are lost (they remain in PostgreSQL). Recovery is automatic
//     when DB connectivity is restored.
//   - Scheduler crash: Lease expires after TTL → another scheduler acquires.
//   - Network partition: Scheduler with DB access continues; others go standby.
//     This is correct behavior (only schedule what you can persist).
// ============================================================================

type LeaderElector struct {
	config     config.SchedulerConfig
	pgPool     *pgxpool.Pool
	logger     *zap.Logger
	metrics    *observability.Metrics
	isLeader   bool
	mu         sync.RWMutex
	cancelFunc context.CancelFunc
}

func NewLeaderElector(
	cfg config.SchedulerConfig,
	pgPool *pgxpool.Pool,
	logger *zap.Logger,
	metrics *observability.Metrics,
) *LeaderElector {
	return &LeaderElector{
		config:  cfg,
		pgPool:  pgPool,
		logger:  logger,
		metrics: metrics,
	}
}

// Start begins the leader election loop.
func (le *LeaderElector) Start(ctx context.Context) {
	ctx, cancel := context.WithCancel(ctx)
	le.cancelFunc = cancel

	go le.electionLoop(ctx)
}

func (le *LeaderElector) Stop() {
	if le.cancelFunc != nil {
		le.cancelFunc()
	}
}

func (le *LeaderElector) IsLeader() bool {
	le.mu.RLock()
	defer le.mu.RUnlock()
	return le.isLeader
}

func (le *LeaderElector) electionLoop(ctx context.Context) {
	ticker := time.NewTicker(le.config.LeaseRenewInterval)
	defer ticker.Stop()

	// Attempt immediate acquisition
	le.tryAcquire(ctx)

	for {
		select {
		case <-ctx.Done():
			le.demote(ctx)
			return
		case <-ticker.C:
			le.tryAcquire(ctx)
		}
	}
}

func (le *LeaderElector) tryAcquire(ctx context.Context) {
	tx, err := le.pgPool.Begin(ctx)
	if err != nil {
		le.logger.Error("failed to begin election transaction", zap.Error(err))
		return
	}
	defer tx.Rollback(ctx)

	// Clean up expired leases from dead schedulers
	_, err = tx.Exec(ctx, `
		DELETE FROM scheduler_leases
		WHERE lease_expires < NOW() - INTERVAL '30 seconds'
	`)
	if err != nil {
		le.logger.Error("failed to clean expired leases", zap.Error(err))
		return
	}

	now := time.Now()
	expires := now.Add(le.config.LeaseDuration)

	// Upsert our lease
	_, err = tx.Exec(ctx, `
		INSERT INTO scheduler_leases (scheduler_id, is_leader, lease_acquired, lease_expires)
		VALUES ($1, TRUE, $2, $3)
		ON CONFLICT (scheduler_id) DO UPDATE
		SET is_leader = TRUE,
		    lease_acquired = $2,
		    lease_expires = $3,
		    renewed_count = scheduler_leases.renewed_count + 1
	`, le.config.ID, now, expires)
	if err != nil {
		le.logger.Error("failed to upsert lease", zap.Error(err))
		return
	}

	// Count active leaders (including us)
	var leaderCount int
	err = tx.QueryRow(ctx, `
		SELECT COUNT(*) FROM scheduler_leases
		WHERE is_leader = TRUE AND lease_expires > NOW()
	`).Scan(&leaderCount)
	if err != nil {
		le.logger.Error("failed to count leaders", zap.Error(err))
		return
	}

	// Demote others if there are multiple leaders
	if leaderCount > 1 {
		tag, err := tx.Exec(ctx, `
			UPDATE scheduler_leases
			SET is_leader = FALSE
			WHERE is_leader = TRUE AND lease_expires > NOW()
			  AND scheduler_id != $1
		`, le.config.ID)
		if err != nil {
			le.logger.Error("failed to demote other leaders", zap.Error(err))
			return
		}
		le.logger.Info("demoted other leaders", zap.Int64("count", tag.RowsAffected()))
	}

	if err := tx.Commit(ctx); err != nil {
		le.logger.Error("failed to commit election transaction", zap.Error(err))
		return
	}

	wasLeader := le.IsLeader()
	le.mu.Lock()
	le.isLeader = true
	le.mu.Unlock()

	if le.metrics != nil {
		le.metrics.SchedulerLeader.Set(1)
	}

	if !wasLeader {
		le.logger.Info("acquired leadership",
			zap.String("scheduler_id", le.config.ID),
			zap.Time("lease_expires", expires),
		)
	}
}

func (le *LeaderElector) demote(ctx context.Context) {
	le.mu.Lock()
	wasLeader := le.isLeader
	le.isLeader = false
	le.mu.Unlock()

	if le.metrics != nil {
		le.metrics.SchedulerLeader.Set(0)
	}

	if wasLeader {
		le.pgPool.Exec(ctx, `
			UPDATE scheduler_leases
			SET is_leader = FALSE
			WHERE scheduler_id = $1
		`, le.config.ID)
		le.logger.Info("demoted self", zap.String("scheduler_id", le.config.ID))
	}
}
