package model

import (
	"encoding/json"
	"time"

	"github.com/google/uuid"
)

// ============================================================================
// Job Status State Machine
//
//   pending → queued → scheduled → assigned → running → completed
//                                              ↓         ↓
//                                           failed     (terminal)
//                                              ↓
//                         max_retries exceeded?
//                          yes → dead_letter
//                          no  → scheduled (retry)
//
//   Any non-terminal state → cancelled (via client request)
// ============================================================================

type JobStatus string

const (
	JobStatusPending     JobStatus = "pending"
	JobStatusQueued      JobStatus = "queued"
	JobStatusScheduled   JobStatus = "scheduled"
	JobStatusAssigned    JobStatus = "assigned"
	JobStatusRunning     JobStatus = "running"
	JobStatusCompleted   JobStatus = "completed"
	JobStatusFailed      JobStatus = "failed"
	JobStatusCancelled   JobStatus = "cancelled"
	JobStatusDeadLetter  JobStatus = "dead_letter"
)

// ValidTransitions defines which state transitions are allowed.
var ValidTransitions = map[JobStatus][]JobStatus{
	JobStatusPending:   {JobStatusQueued, JobStatusCancelled},
	JobStatusQueued:    {JobStatusScheduled, JobStatusCancelled},
	JobStatusScheduled: {JobStatusAssigned, JobStatusCancelled},
	JobStatusAssigned:  {JobStatusRunning, JobStatusFailed, JobStatusCancelled, JobStatusPending},
	JobStatusRunning:   {JobStatusCompleted, JobStatusFailed, JobStatusCancelled},
	JobStatusFailed:    {JobStatusScheduled, JobStatusDeadLetter, JobStatusCancelled},
}

func (s JobStatus) CanTransitionTo(target JobStatus) bool {
	valid, ok := ValidTransitions[s]
	if !ok {
		return false
	}
	for _, v := range valid {
		if v == target {
			return true
		}
	}
	return false
}

func (s JobStatus) IsTerminal() bool {
	return s == JobStatusCompleted || s == JobStatusCancelled || s == JobStatusDeadLetter
}

// ============================================================================
// Job
// ============================================================================

type Job struct {
	ID             uuid.UUID       `json:"id" db:"id"`
	IdempotencyKey string          `json:"idempotency_key" db:"idempotency_key"`
	Payload        json.RawMessage `json:"payload" db:"payload"`
	Queue          string          `json:"queue" db:"queue"`
	Priority       int16           `json:"priority" db:"priority"`
	Status         JobStatus       `json:"status" db:"status"`
	RetryCount     int             `json:"retry_count" db:"retry_count"`
	MaxRetries     int             `json:"max_retries" db:"max_retries"`
	MaxRuntimeMs   int64           `json:"max_runtime_ms" db:"max_runtime_ms"`
	ScheduledAt    time.Time       `json:"scheduled_at" db:"scheduled_at"`
	LeaseID        *uuid.UUID      `json:"lease_id,omitempty" db:"lease_id"`
	LeaseExpiresAt *time.Time      `json:"lease_expires_at,omitempty" db:"lease_expires_at"`
	AssignedWorker *uuid.UUID      `json:"assigned_worker,omitempty" db:"assigned_worker"`
	Result         json.RawMessage `json:"result,omitempty" db:"result"`
	ErrorMessage   *string         `json:"error_message,omitempty" db:"error_message"`
	Tags           json.RawMessage `json:"tags" db:"tags"`
	CreatedAt      time.Time       `json:"created_at" db:"created_at"`
	UpdatedAt      time.Time       `json:"updated_at" db:"updated_at"`
}

// ============================================================================
// Worker
// ============================================================================

type WorkerStatus string

const (
	WorkerStatusOnline  WorkerStatus = "online"
	WorkerStatusDraining WorkerStatus = "draining"
	WorkerStatusOffline WorkerStatus = "offline"
)

type Worker struct {
	ID              uuid.UUID       `json:"id" db:"id"`
	Host            string          `json:"host" db:"host"`
	Port            int             `json:"port" db:"port"`
	Status          WorkerStatus    `json:"status" db:"status"`
	Capacity        int             `json:"capacity" db:"capacity"`
	CurrentLoad     int             `json:"current_load" db:"current_load"`
	SupportedQueues json.RawMessage `json:"supported_queues" db:"supported_queues"`
	LastHeartbeat   time.Time       `json:"last_heartbeat" db:"last_heartbeat"`
	RegisteredAt    time.Time       `json:"registered_at" db:"registered_at"`
	Metadata        json.RawMessage `json:"metadata" db:"metadata"`
}

func (w *Worker) AvailableCapacity() int {
	avail := w.Capacity - w.CurrentLoad
	if avail < 0 {
		return 0
	}
	return avail
}

// ============================================================================
// Job Execution
// ============================================================================

type ExecutionStatus string

const (
	ExecutionStatusRunning   ExecutionStatus = "running"
	ExecutionStatusCompleted ExecutionStatus = "completed"
	ExecutionStatusFailed    ExecutionStatus = "failed"
	ExecutionStatusTimeout   ExecutionStatus = "timeout"
)

type JobExecution struct {
	ID           uuid.UUID       `json:"id" db:"id"`
	JobID        uuid.UUID       `json:"job_id" db:"job_id"`
	WorkerID     uuid.UUID       `json:"worker_id" db:"worker_id"`
	Attempt      int             `json:"attempt" db:"attempt"`
	Status       ExecutionStatus `json:"status" db:"status"`
	StartedAt    time.Time       `json:"started_at" db:"started_at"`
	CompletedAt  *time.Time      `json:"completed_at,omitempty" db:"completed_at"`
	DurationMs   *int64          `json:"duration_ms,omitempty" db:"duration_ms"`
	ErrorMessage *string         `json:"error_message,omitempty" db:"error_message"`
	ErrorStack   *string         `json:"error_stack,omitempty" db:"error_stack"`
	Metadata     json.RawMessage `json:"metadata" db:"metadata"`
}

// ============================================================================
// Dead Letter Job
// ============================================================================

type DeadLetterJob struct {
	ID                 uuid.UUID       `json:"id" db:"id"`
	JobID              uuid.UUID       `json:"job_id" db:"job_id"`
	IdempotencyKey     string          `json:"idempotency_key" db:"idempotency_key"`
	Queue              string          `json:"queue" db:"queue"`
	Priority           int16           `json:"priority" db:"priority"`
	Payload            json.RawMessage `json:"payload" db:"payload"`
	FinalError         *string         `json:"final_error,omitempty" db:"final_error"`
	RetryCount         int             `json:"retry_count" db:"retry_count"`
	FailureReason      *string         `json:"failure_reason,omitempty" db:"failure_reason"`
	OriginalCreatedAt  time.Time       `json:"original_created_at" db:"original_created_at"`
	DLQAt              time.Time       `json:"dlq_at" db:"dlq_at"`
	Requeued           bool            `json:"requeued" db:"requeued"`
	RequeuedAt         *time.Time      `json:"requeued_at,omitempty" db:"requeued_at"`
}

// ============================================================================
// Scheduler Lease
// ============================================================================

type SchedulerLease struct {
	ID            uuid.UUID `json:"id" db:"id"`
	SchedulerID   string    `json:"scheduler_id" db:"scheduler_id"`
	IsLeader      bool      `json:"is_leader" db:"is_leader"`
	LeaseAcquired time.Time `json:"lease_acquired" db:"lease_acquired"`
	LeaseExpires  time.Time `json:"lease_expires" db:"lease_expires"`
	RenewedCount  int64     `json:"renewed_count" db:"renewed_count"`
	CreatedAt     time.Time `json:"created_at" db:"created_at"`
}

// ============================================================================
// API Request/Response Types
// ============================================================================

type SubmitJobRequest struct {
	IdempotencyKey string          `json:"idempotency_key"`
	Payload        json.RawMessage `json:"payload"`
	Queue          string          `json:"queue"`
	Priority       int16           `json:"priority"`
	MaxRetries     int             `json:"max_retries"`
	MaxRuntimeMs   int64           `json:"max_runtime_ms"`
	ScheduledAt    *time.Time      `json:"scheduled_at,omitempty"`
	Tags           []string        `json:"tags"`
}

type SubmitJobResponse struct {
	ID          uuid.UUID  `json:"id"`
	Status      JobStatus  `json:"status"`
	CreatedAt   time.Time  `json:"created_at"`
	ScheduledAt time.Time  `json:"scheduled_at"`
}

type JobDetailResponse struct {
	Job
	ExecutionCount int            `json:"execution_count"`
	Executions     []JobExecution `json:"executions,omitempty"`
}

type JobListResponse struct {
	Jobs       []Job `json:"jobs"`
	TotalCount int   `json:"total_count"`
	Page       int   `json:"page"`
	PageSize   int   `json:"page_size"`
}

type DLQListResponse struct {
	Jobs       []DeadLetterJob `json:"jobs"`
	TotalCount int             `json:"total_count"`
	Page       int             `json:"page"`
	PageSize   int             `json:"page_size"`
}

type WorkerListResponse struct {
	Workers []Worker `json:"workers"`
}

type QueueStats struct {
	Name           string `json:"name"`
	PendingCount   int64  `json:"pending_count"`
	ScheduledCount int64  `json:"scheduled_count"`
	RunningCount   int64  `json:"running_count"`
	FailedCount    int64  `json:"failed_count"`
}

type QueueStatsResponse struct {
	Queues []QueueStats `json:"queues"`
}

type ErrorResponse struct {
	Error   string `json:"error"`
	Code    string `json:"code"`
	Details string `json:"details,omitempty"`
}
