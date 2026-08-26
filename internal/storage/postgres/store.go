package postgres

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/distributed-scheduler/scheduler/internal/config"
	"github.com/distributed-scheduler/scheduler/internal/model"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

type Store struct {
	pool *pgxpool.Pool
}

func New(ctx context.Context, cfg config.PostgresConfig) (*Store, error) {
	poolCfg, err := pgxpool.ParseConfig(cfg.DSN())
	if err != nil {
		return nil, fmt.Errorf("parse pg dsn: %w", err)
	}
	poolCfg.MaxConns = int32(cfg.MaxOpenConns)
	poolCfg.MinConns = int32(cfg.MaxIdleConns)
	poolCfg.MaxConnLifetime = cfg.ConnMaxLifetime
	poolCfg.MaxConnIdleTime = 30 * time.Second

	pool, err := pgxpool.NewWithConfig(ctx, poolCfg)
	if err != nil {
		return nil, fmt.Errorf("create pg pool: %w", err)
	}

	if err := pool.Ping(ctx); err != nil {
		pool.Close()
		return nil, fmt.Errorf("ping pg: %w", err)
	}

	return &Store{pool: pool}, nil
}

func (s *Store) Close() {
	s.pool.Close()
}

func (s *Store) Pool() *pgxpool.Pool {
	return s.pool
}

// ============================================================================
// Jobs
// ============================================================================

func (s *Store) CreateJob(ctx context.Context, job *model.Job) error {
	_, err := s.pool.Exec(ctx, `
		INSERT INTO jobs (id, idempotency_key, payload, queue, priority, status,
		                  max_retries, max_runtime_ms, scheduled_at, tags)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)
	`, job.ID, job.IdempotencyKey, job.Payload, job.Queue, job.Priority,
		job.Status, job.MaxRetries, job.MaxRuntimeMs, job.ScheduledAt, job.Tags)
	return err
}

func (s *Store) GetJob(ctx context.Context, id uuid.UUID) (*model.Job, error) {
	var job model.Job
	err := s.pool.QueryRow(ctx, `
		SELECT id, idempotency_key, payload, queue, priority, status,
		       retry_count, max_retries, max_runtime_ms, scheduled_at,
		       lease_id, lease_expires_at, assigned_worker, result,
		       error_message, tags, created_at, updated_at
		FROM jobs WHERE id = $1
	`, id).Scan(
		&job.ID, &job.IdempotencyKey, &job.Payload, &job.Queue, &job.Priority,
		&job.Status, &job.RetryCount, &job.MaxRetries, &job.MaxRuntimeMs,
		&job.ScheduledAt, &job.LeaseID, &job.LeaseExpiresAt,
		&job.AssignedWorker, &job.Result, &job.ErrorMessage, &job.Tags,
		&job.CreatedAt, &job.UpdatedAt,
	)
	if err == pgx.ErrNoRows {
		return nil, nil
	}
	return &job, err
}

func (s *Store) GetJobByIdempotencyKey(ctx context.Context, key string) (*model.Job, error) {
	var job model.Job
	err := s.pool.QueryRow(ctx, `
		SELECT id, idempotency_key, payload, queue, priority, status,
		       retry_count, max_retries, max_runtime_ms, scheduled_at,
		       lease_id, lease_expires_at, assigned_worker, result,
		       error_message, tags, created_at, updated_at
		FROM jobs WHERE idempotency_key = $1
	`, key).Scan(
		&job.ID, &job.IdempotencyKey, &job.Payload, &job.Queue, &job.Priority,
		&job.Status, &job.RetryCount, &job.MaxRetries, &job.MaxRuntimeMs,
		&job.ScheduledAt, &job.LeaseID, &job.LeaseExpiresAt,
		&job.AssignedWorker, &job.Result, &job.ErrorMessage, &job.Tags,
		&job.CreatedAt, &job.UpdatedAt,
	)
	if err == pgx.ErrNoRows {
		return nil, nil
	}
	return &job, err
}

func (s *Store) UpdateJobStatus(ctx context.Context, id uuid.UUID, oldStatus, newStatus model.JobStatus) error {
	tag, err := s.pool.Exec(ctx, `
		UPDATE jobs SET status = $1
		WHERE id = $2 AND status = $3
	`, newStatus, id, oldStatus)
	if err != nil {
		return err
	}
	if tag.RowsAffected() == 0 {
		return fmt.Errorf("concurrent modification: job %s not in status %s", id, oldStatus)
	}
	return nil
}

// ClaimJobForWorker uses SELECT FOR UPDATE SKIP LOCKED to atomically assign a job to a worker.
// This prevents two schedulers from assigning the same job concurrently.
func (s *Store) ClaimJobForWorker(ctx context.Context, jobID, workerID, leaseID uuid.UUID, leaseDuration time.Duration) (*model.Job, error) {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return nil, fmt.Errorf("begin tx: %w", err)
	}
	defer tx.Rollback(ctx)

	var job model.Job
	err = tx.QueryRow(ctx, `
		SELECT id, idempotency_key, payload, queue, priority, status,
		       retry_count, max_retries, max_runtime_ms, scheduled_at,
		       lease_id, lease_expires_at, assigned_worker, result,
		       error_message, tags, created_at, updated_at
		FROM jobs
		WHERE id = $1 AND status IN ('queued', 'scheduled')
		FOR UPDATE SKIP LOCKED
	`, jobID).Scan(
		&job.ID, &job.IdempotencyKey, &job.Payload, &job.Queue, &job.Priority,
		&job.Status, &job.RetryCount, &job.MaxRetries, &job.MaxRuntimeMs,
		&job.ScheduledAt, &job.LeaseID, &job.LeaseExpiresAt,
		&job.AssignedWorker, &job.Result, &job.ErrorMessage, &job.Tags,
		&job.CreatedAt, &job.UpdatedAt,
	)
	if err == pgx.ErrNoRows {
		return nil, fmt.Errorf("job %s not available for claiming", jobID)
	}
	if err != nil {
		return nil, fmt.Errorf("select for update: %w", err)
	}

	leaseExpires := time.Now().Add(leaseDuration)
	_, err = tx.Exec(ctx, `
		UPDATE jobs
		SET status = 'assigned', lease_id = $1, lease_expires_at = $2, assigned_worker = $3
		WHERE id = $4
	`, leaseID, leaseExpires, workerID, jobID)
	if err != nil {
		return nil, fmt.Errorf("update job assignment: %w", err)
	}

	if err := tx.Commit(ctx); err != nil {
		return nil, fmt.Errorf("commit: %w", err)
	}

	job.Status = model.JobStatusAssigned
	job.LeaseID = &leaseID
	job.LeaseExpiresAt = &leaseExpires
	job.AssignedWorker = &workerID
	return &job, nil
}

// ClaimNextJob uses SELECT FOR UPDATE SKIP LOCKED to atomically dequeue the highest-priority
// ready job and assign it to a worker in one transaction.
func (s *Store) ClaimNextJob(ctx context.Context, workerID, leaseID uuid.UUID, queue string, leaseDuration time.Duration) (*model.Job, error) {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return nil, fmt.Errorf("begin tx: %w", err)
	}
	defer tx.Rollback(ctx)

	var job model.Job
	err = tx.QueryRow(ctx, `
		SELECT id, idempotency_key, payload, queue, priority, status,
		       retry_count, max_retries, max_runtime_ms, scheduled_at,
		       lease_id, lease_expires_at, assigned_worker, result,
		       error_message, tags, created_at, updated_at
		FROM jobs
		WHERE status IN ('queued', 'scheduled')
		  AND scheduled_at <= NOW()
		  AND (queue = $1 OR $1 = '*')
		ORDER BY priority ASC, scheduled_at ASC
		LIMIT 1
		FOR UPDATE SKIP LOCKED
	`, queue).Scan(
		&job.ID, &job.IdempotencyKey, &job.Payload, &job.Queue, &job.Priority,
		&job.Status, &job.RetryCount, &job.MaxRetries, &job.MaxRuntimeMs,
		&job.ScheduledAt, &job.LeaseID, &job.LeaseExpiresAt,
		&job.AssignedWorker, &job.Result, &job.ErrorMessage, &job.Tags,
		&job.CreatedAt, &job.UpdatedAt,
	)
	if err == pgx.ErrNoRows {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("select for update: %w", err)
	}

	leaseExpires := time.Now().Add(leaseDuration)
	_, err = tx.Exec(ctx, `
		UPDATE jobs
		SET status = 'assigned', lease_id = $1, lease_expires_at = $2, assigned_worker = $3
		WHERE id = $4
	`, leaseID, leaseExpires, workerID, job.ID)
	if err != nil {
		return nil, fmt.Errorf("update job: %w", err)
	}

	if err := tx.Commit(ctx); err != nil {
		return nil, fmt.Errorf("commit: %w", err)
	}

	job.Status = model.JobStatusAssigned
	job.LeaseID = &leaseID
	job.LeaseExpiresAt = &leaseExpires
	job.AssignedWorker = &workerID
	return &job, nil
}

func (s *Store) CompleteJob(ctx context.Context, jobID uuid.UUID, result json.RawMessage) error {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)

	_, err = tx.Exec(ctx, `
		UPDATE jobs
		SET status = 'completed', result = $1, lease_id = NULL,
		    lease_expires_at = NULL, assigned_worker = NULL
		WHERE id = $2 AND status IN ('assigned', 'running')
	`, result, jobID)
	if err != nil {
		return err
	}
	return tx.Commit(ctx)
}

func (s *Store) FailJob(ctx context.Context, jobID uuid.UUID, errMsg string) error {
	_, err := s.pool.Exec(ctx, `
		UPDATE jobs
		SET status = 'failed', error_message = $1, lease_id = NULL,
		    lease_expires_at = NULL, assigned_worker = NULL
		WHERE id = $2 AND status IN ('assigned', 'running', 'failed')
	`, errMsg, jobID)
	return err
}

func (s *Store) IncrementRetryAndSchedule(ctx context.Context, jobID uuid.UUID, nextSchedule time.Time) (currentRetry, maxRetries int, err error) {
	err = s.pool.QueryRow(ctx, `
		UPDATE jobs
		SET retry_count = retry_count + 1,
		    status = 'scheduled',
		    scheduled_at = $1,
		    lease_id = NULL,
		    lease_expires_at = NULL,
		    assigned_worker = NULL
		WHERE id = $2 AND status = 'failed'
		RETURNING retry_count, max_retries
	`, nextSchedule, jobID).Scan(&currentRetry, &maxRetries)
	return
}

func (s *Store) CancelJob(ctx context.Context, id uuid.UUID) error {
	tag, err := s.pool.Exec(ctx, `
		UPDATE jobs
		SET status = 'cancelled', lease_id = NULL,
		    lease_expires_at = NULL, assigned_worker = NULL
		WHERE id = $1 AND status NOT IN ('completed', 'cancelled', 'dead_letter')
	`, id)
	if err != nil {
		return err
	}
	if tag.RowsAffected() == 0 {
		return fmt.Errorf("job %s cannot be cancelled (terminal state)", id)
	}
	return nil
}

func (s *Store) ListJobs(ctx context.Context, status *model.JobStatus, queue string, page, pageSize int) ([]model.Job, int, error) {
	offset := (page - 1) * pageSize
	var args []interface{}
	argIdx := 1

	query := `SELECT COUNT(*) FROM jobs WHERE 1=1`
	countQuery := query

	if status != nil {
		suffix := fmt.Sprintf(` AND status = $%d`, argIdx)
		query += suffix
		countQuery += suffix
		args = append(args, *status)
		argIdx++
	}
	if queue != "" {
		suffix := fmt.Sprintf(` AND queue = $%d`, argIdx)
		query += suffix
		countQuery += suffix
		args = append(args, queue)
		argIdx++
	}

	var total int
	err := s.pool.QueryRow(ctx, countQuery, args...).Scan(&total)
	if err != nil {
		return nil, 0, err
	}

	query += ` ORDER BY created_at DESC`
	query += fmt.Sprintf(` LIMIT $%d OFFSET $%d`, argIdx, argIdx+1)
	args = append(args, pageSize, offset)

	rows, err := s.pool.Query(ctx, query, args...)
	if err != nil {
		return nil, 0, err
	}
	defer rows.Close()

	var jobs []model.Job
	for rows.Next() {
		var job model.Job
		err := rows.Scan(
			&job.ID, &job.IdempotencyKey, &job.Payload, &job.Queue, &job.Priority,
			&job.Status, &job.RetryCount, &job.MaxRetries, &job.MaxRuntimeMs,
			&job.ScheduledAt, &job.LeaseID, &job.LeaseExpiresAt,
			&job.AssignedWorker, &job.Result, &job.ErrorMessage, &job.Tags,
			&job.CreatedAt, &job.UpdatedAt,
		)
		if err != nil {
			return nil, 0, err
		}
		jobs = append(jobs, job)
	}

	return jobs, total, nil
}

// ============================================================================
// ReclaimExpiredLeases finds jobs whose leases have expired and resets them
// for retry scheduling. Uses a transaction with row-level locking.
// ============================================================================

func (s *Store) ReclaimExpiredLeases(ctx context.Context, batchSize int) ([]model.Job, error) {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback(ctx)

	rows, err := tx.Query(ctx, `
		SELECT id, idempotency_key, payload, queue, priority, status,
		       retry_count, max_retries, max_runtime_ms, scheduled_at,
		       lease_id, lease_expires_at, assigned_worker, result,
		       error_message, tags, created_at, updated_at
		FROM jobs
		WHERE status = 'assigned'
		  AND lease_expires_at IS NOT NULL
		  AND lease_expires_at < NOW()
		ORDER BY lease_expires_at ASC
		LIMIT $1
		FOR UPDATE SKIP LOCKED
	`, batchSize)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var jobs []model.Job
	for rows.Next() {
		var job model.Job
		err := rows.Scan(
			&job.ID, &job.IdempotencyKey, &job.Payload, &job.Queue, &job.Priority,
			&job.Status, &job.RetryCount, &job.MaxRetries, &job.MaxRuntimeMs,
			&job.ScheduledAt, &job.LeaseID, &job.LeaseExpiresAt,
			&job.AssignedWorker, &job.Result, &job.ErrorMessage, &job.Tags,
			&job.CreatedAt, &job.UpdatedAt,
		)
		if err != nil {
			return nil, err
		}
		jobs = append(jobs, job)
	}

	for _, job := range jobs {
		newStatus := model.JobStatusFailed
		if job.RetryCount >= job.MaxRetries {
			newStatus = model.JobStatusDeadLetter
		}
		_, err := tx.Exec(ctx, `
			UPDATE jobs
			SET status = $1, lease_id = NULL, lease_expires_at = NULL,
			    assigned_worker = NULL,
			    error_message = COALESCE(error_message, 'lease expired: worker did not complete in time')
			WHERE id = $2
		`, newStatus, job.ID)
		if err != nil {
			return nil, err
		}
	}

	if err := tx.Commit(ctx); err != nil {
		return nil, err
	}
	return jobs, nil
}

// ============================================================================
// Job Executions
// ============================================================================

func (s *Store) CreateExecution(ctx context.Context, exec *model.JobExecution) error {
	_, err := s.pool.Exec(ctx, `
		INSERT INTO job_executions (id, job_id, worker_id, attempt, status, started_at, metadata)
		VALUES ($1, $2, $3, $4, $5, $6, $7)
	`, exec.ID, exec.JobID, exec.WorkerID, exec.Attempt, exec.Status, exec.StartedAt, exec.Metadata)
	return err
}

func (s *Store) CompleteExecution(ctx context.Context, execID uuid.UUID, status model.ExecutionStatus, errMsg *string, durationMs int64) error {
	_, err := s.pool.Exec(ctx, `
		UPDATE job_executions
		SET status = $1, completed_at = NOW(), duration_ms = $2, error_message = $3
		WHERE id = $4
	`, status, durationMs, errMsg, execID)
	return err
}

func (s *Store) GetExecutions(ctx context.Context, jobID uuid.UUID) ([]model.JobExecution, error) {
	rows, err := s.pool.Query(ctx, `
		SELECT id, job_id, worker_id, attempt, status, started_at, completed_at,
		       duration_ms, error_message, error_stack, metadata
		FROM job_executions
		WHERE job_id = $1
		ORDER BY attempt ASC
	`, jobID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var execs []model.JobExecution
	for rows.Next() {
		var e model.JobExecution
		err := rows.Scan(
			&e.ID, &e.JobID, &e.WorkerID, &e.Attempt, &e.Status,
			&e.StartedAt, &e.CompletedAt, &e.DurationMs,
			&e.ErrorMessage, &e.ErrorStack, &e.Metadata,
		)
		if err != nil {
			return nil, err
		}
		execs = append(execs, e)
	}
	return execs, nil
}

// ============================================================================
// Workers
// ============================================================================

func (s *Store) RegisterWorker(ctx context.Context, w *model.Worker) error {
	_, err := s.pool.Exec(ctx, `
		INSERT INTO workers (id, host, port, status, capacity, supported_queues, metadata)
		VALUES ($1, $2, $3, $4, $5, $6, $7)
		ON CONFLICT (host, port) DO UPDATE
		SET id = $1, status = $4, last_heartbeat = NOW(), metadata = $7
	`, w.ID, w.Host, w.Port, w.Status, w.Capacity, w.SupportedQueues, w.Metadata)
	return err
}

func (s *Store) UpdateWorkerHeartbeat(ctx context.Context, id uuid.UUID, load int) error {
	_, err := s.pool.Exec(ctx, `
		UPDATE workers
		SET last_heartbeat = NOW(), current_load = $1, status = 'online'
		WHERE id = $2
	`, load, id)
	return err
}

func (s *Store) SetWorkerStatus(ctx context.Context, id uuid.UUID, status model.WorkerStatus) error {
	_, err := s.pool.Exec(ctx, `
		UPDATE workers SET status = $1 WHERE id = $2
	`, status, id)
	return err
}

func (s *Store) GetWorker(ctx context.Context, id uuid.UUID) (*model.Worker, error) {
	var w model.Worker
	err := s.pool.QueryRow(ctx, `
		SELECT id, host, port, status, capacity, current_load,
		       supported_queues, last_heartbeat, registered_at, metadata
		FROM workers WHERE id = $1
	`, id).Scan(
		&w.ID, &w.Host, &w.Port, &w.Status, &w.Capacity, &w.CurrentLoad,
		&w.SupportedQueues, &w.LastHeartbeat, &w.RegisteredAt, &w.Metadata,
	)
	if err == pgx.ErrNoRows {
		return nil, nil
	}
	return &w, err
}

func (s *Store) ListWorkers(ctx context.Context) ([]model.Worker, error) {
	rows, err := s.pool.Query(ctx, `
		SELECT id, host, port, status, capacity, current_load,
		       supported_queues, last_heartbeat, registered_at, metadata
		FROM workers
		WHERE status != 'offline'
		ORDER BY registered_at ASC
	`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var workers []model.Worker
	for rows.Next() {
		var w model.Worker
		err := rows.Scan(
			&w.ID, &w.Host, &w.Port, &w.Status, &w.Capacity, &w.CurrentLoad,
			&w.SupportedQueues, &w.LastHeartbeat, &w.RegisteredAt, &w.Metadata,
		)
		if err != nil {
			return nil, err
		}
		workers = append(workers, w)
	}
	return workers, nil
}

func (s *Store) MarkDeadWorkers(ctx context.Context, timeout time.Duration) ([]model.Worker, error) {
	rows, err := s.pool.Query(ctx, `
		UPDATE workers
		SET status = 'offline'
		WHERE status = 'online'
		  AND last_heartbeat < NOW() - $1
		RETURNING id, host, port, status, capacity, current_load,
		          supported_queues, last_heartbeat, registered_at, metadata
	`, timeout)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var workers []model.Worker
	for rows.Next() {
		var w model.Worker
		err := rows.Scan(
			&w.ID, &w.Host, &w.Port, &w.Status, &w.Capacity, &w.CurrentLoad,
			&w.SupportedQueues, &w.LastHeartbeat, &w.RegisteredAt, &w.Metadata,
		)
		if err != nil {
			return nil, err
		}
		workers = append(workers, w)
	}
	return workers, nil
}

// ============================================================================
// Dead Letter Queue
// ============================================================================

func (s *Store) MoveToDLQ(ctx context.Context, job *model.Job, finalErr string, reason string) error {
	_, err := s.pool.Exec(ctx, `
		INSERT INTO dead_letter_jobs
		    (job_id, idempotency_key, queue, priority, payload,
		     final_error, retry_count, failure_reason, original_created_at)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)
		ON CONFLICT (job_id) DO NOTHING
	`, job.ID, job.IdempotencyKey, job.Queue, job.Priority, job.Payload,
		finalErr, job.RetryCount, reason, job.CreatedAt)
	return err
}

func (s *Store) ListDLQ(ctx context.Context, page, pageSize int) ([]model.DeadLetterJob, int, error) {
	offset := (page - 1) * pageSize

	var total int
	err := s.pool.QueryRow(ctx, `SELECT COUNT(*) FROM dead_letter_jobs WHERE requeued = FALSE`).Scan(&total)
	if err != nil {
		return nil, 0, err
	}

	rows, err := s.pool.Query(ctx, `
		SELECT id, job_id, idempotency_key, queue, priority, payload,
		       final_error, retry_count, failure_reason, original_created_at,
		       dlq_at, requeued, requeued_at
		FROM dead_letter_jobs
		WHERE requeued = FALSE
		ORDER BY dlq_at DESC
		LIMIT $1 OFFSET $2
	`, pageSize, offset)
	if err != nil {
		return nil, 0, err
	}
	defer rows.Close()

	var jobs []model.DeadLetterJob
	for rows.Next() {
		var j model.DeadLetterJob
		err := rows.Scan(
			&j.ID, &j.JobID, &j.IdempotencyKey, &j.Queue, &j.Priority,
			&j.Payload, &j.FinalError, &j.RetryCount, &j.FailureReason,
			&j.OriginalCreatedAt, &j.DLQAt, &j.Requeued, &j.RequeuedAt,
		)
		if err != nil {
			return nil, 0, err
		}
		jobs = append(jobs, j)
	}
	return jobs, total, nil
}

func (s *Store) RequeueDLQ(ctx context.Context, dlqJobID uuid.UUID) (*model.Job, error) {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback(ctx)

	var dlqJob model.DeadLetterJob
	err = tx.QueryRow(ctx, `
		SELECT id, job_id, idempotency_key, queue, priority, payload
		FROM dead_letter_jobs
		WHERE id = $1 AND requeued = FALSE
		FOR UPDATE
	`, dlqJobID).Scan(
		&dlqJob.ID, &dlqJob.JobID, &dlqJob.IdempotencyKey,
		&dlqJob.Queue, &dlqJob.Priority, &dlqJob.Payload,
	)
	if err == pgx.ErrNoRows {
		return nil, fmt.Errorf("dlq job not found or already requeued")
	}
	if err != nil {
		return nil, err
	}

	now := time.Now()
	newJob := &model.Job{
		ID:             uuid.New(),
		IdempotencyKey: fmt.Sprintf("requeue-%s-%d", dlqJob.IdempotencyKey, now.UnixNano()),
		Payload:        dlqJob.Payload,
		Queue:          dlqJob.Queue,
		Priority:       dlqJob.Priority,
		Status:         model.JobStatusQueued,
		RetryCount:     0,
		MaxRetries:     3,
		MaxRuntimeMs:   300000,
		ScheduledAt:    now,
		Tags:           json.RawMessage(`["requeued"]`),
	}

	_, err = tx.Exec(ctx, `
		INSERT INTO jobs (id, idempotency_key, payload, queue, priority, status,
		                  retry_count, max_retries, scheduled_at, tags)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)
	`, newJob.ID, newJob.IdempotencyKey, newJob.Payload, newJob.Queue,
		newJob.Priority, newJob.Status, newJob.RetryCount, newJob.MaxRetries,
		newJob.ScheduledAt, newJob.Tags)
	if err != nil {
		return nil, err
	}

	_, err = tx.Exec(ctx, `
		UPDATE dead_letter_jobs
		SET requeued = TRUE, requeued_at = $1
		WHERE id = $2
	`, now, dlqJobID)
	if err != nil {
		return nil, err
	}

	if err := tx.Commit(ctx); err != nil {
		return nil, err
	}
	return newJob, nil
}

// ============================================================================
// Scheduler Leases
// ============================================================================

func (s *Store) AcquireSchedulerLease(ctx context.Context, schedulerID string, leaseDuration time.Duration) (bool, error) {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return false, err
	}
	defer tx.Rollback(ctx)

	// Try to delete expired leases from other schedulers
	_, err = tx.Exec(ctx, `
		DELETE FROM scheduler_leases
		WHERE lease_expires < NOW() AND scheduler_id != $1
	`, schedulerID)
	if err != nil {
		return false, err
	}

	// Try to insert or update our lease
	now := time.Now()
	expires := now.Add(leaseDuration)

	_, err = tx.Exec(ctx, `
		INSERT INTO scheduler_leases (scheduler_id, is_leader, lease_acquired, lease_expires)
		VALUES ($1, TRUE, $2, $3)
		ON CONFLICT (scheduler_id) DO UPDATE
		SET is_leader = TRUE, lease_acquired = $2, lease_expires = $3,
		    renewed_count = scheduler_leases.renewed_count + 1
	`, schedulerID, now, expires)
	if err != nil {
		return false, err
	}

	// Check if we are the only active leader (split-brain prevention)
	var leaderCount int
	err = tx.QueryRow(ctx, `
		SELECT COUNT(*) FROM scheduler_leases
		WHERE is_leader = TRUE AND lease_expires > NOW()
	`).Scan(&leaderCount)
	if err != nil {
		return false, err
	}

	if leaderCount > 1 {
		// Demote all but the newest leader
		_, err = tx.Exec(ctx, `
			UPDATE scheduler_leases
			SET is_leader = FALSE
			WHERE is_leader = TRUE AND lease_expires > NOW()
			  AND scheduler_id != $1
		`, schedulerID)
		if err != nil {
			return false, err
		}
	}

	if err := tx.Commit(ctx); err != nil {
		return false, err
	}
	return true, nil
}

func (s *Store) IsLeader(ctx context.Context, schedulerID string) (bool, error) {
	var isLeader bool
	err := s.pool.QueryRow(ctx, `
		SELECT is_leader FROM scheduler_leases
		WHERE scheduler_id = $1 AND lease_expires > NOW()
	`, schedulerID).Scan(&isLeader)
	if err == pgx.ErrNoRows {
		return false, nil
	}
	return isLeader, err
}

// ============================================================================
// Queue Stats
// ============================================================================

func (s *Store) GetQueueStats(ctx context.Context) ([]model.QueueStats, error) {
	rows, err := s.pool.Query(ctx, `
		SELECT
			queue,
			COUNT(*) FILTER (WHERE status IN ('pending', 'queued')) AS pending_count,
			COUNT(*) FILTER (WHERE status = 'scheduled') AS scheduled_count,
			COUNT(*) FILTER (WHERE status IN ('assigned', 'running')) AS running_count,
			COUNT(*) FILTER (WHERE status = 'failed') AS failed_count
		FROM jobs
		WHERE created_at > NOW() - INTERVAL '1 hour'
		GROUP BY queue
		ORDER BY queue
	`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var stats []model.QueueStats
	for rows.Next() {
		var s model.QueueStats
		err := rows.Scan(&s.Name, &s.PendingCount, &s.ScheduledCount, &s.RunningCount, &s.FailedCount)
		if err != nil {
			return nil, err
		}
		stats = append(stats, s)
	}
	return stats, nil
}
