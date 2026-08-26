package retry

import (
	"math"
	"math/rand"
	"time"
)

// ============================================================================
// Exponential Backoff with Full Jitter
//
// Formula:
//   baseDelay × 2^attempt   (exponential growth)
//   randomDelay = random(0, baseDelay × 2^attempt)   (full jitter)
//
// Why Full Jitter?
//   - "Equal jitter" adds half the delay as a floor, then jitters the rest.
//   - "Full jitter" randomizes across the entire range [0, exponential_delay].
//   - Full jitter is preferred because it maximally decorrelates retry storms.
//   - When N workers fail simultaneously, full jitter spreads retries evenly
//     across the window, preventing thundering herd.
//
// Comparison table:
//   Strategy          | Min delay   | Max delay        | Thundering herd protection
//   ----------------- | ----------- | ---------------- | -------------------------
//   Fixed delay       | X           | X                | None
//   Linear backoff    | X           | X + N*X          | Poor
//   Exponential no    | 2^N * X     | 2^N * X          | None (all retry at same time)
//   Exponential + jitter | 0       | 2^N * X          | Excellent
//
// Why NOT reduce jitter?
//   In a distributed system with many workers failing at once (e.g., network partition),
//   without jitter all workers retry at exactly the same moment → thundering herd →
//   amplifies the original failure. Full jitter prevents this.
//
// Why cap at maxDelay?
//   Without a cap, exponential growth reaches astronomical delays very quickly:
//   2^10 × 100ms = 102.4 seconds, 2^20 × 100ms ≈ 29 hours.
//   A reasonable cap (e.g., 60s) prevents absurdly long waits while still
//   providing meaningful backoff.
//
// Consistency implications:
//   - The jitter is computed locally on the scheduler, so two schedulers may
//     compute slightly different delays for the same job. This is acceptable
//     because the scheduler is the single scheduling authority (via leader election).
//   - The delay is stored in PostgreSQL (scheduled_at), so it is durable.
//
// Failure modes:
//   - If scheduler crashes between computing delay and persisting scheduled_at,
//     the job remains in 'failed' status. The recovery routine will re-evaluate
//     and schedule it again (possibly with a different jitter, which is fine).
// ============================================================================

type Config struct {
	BaseDelay  time.Duration `json:"base_delay"`
	MaxDelay   time.Duration `json:"max_delay"`
	MaxRetries int           `json:"max_retries"`
}

func DefaultConfig() Config {
	return Config{
		BaseDelay:  1 * time.Second,
		MaxDelay:   60 * time.Second,
		MaxRetries: 3,
	}
}

// NextDelay computes the delay before the next retry attempt.
// attempt is 0-indexed (0 = first retry after first failure).
func NextDelay(cfg Config, attempt int) time.Duration {
	if attempt >= cfg.MaxRetries {
		return 0
	}

	// Exponential component: baseDelay × 2^attempt
	exponential := float64(cfg.BaseDelay) * math.Pow(2, float64(attempt))

	// Cap at maxDelay
	if exponential > float64(cfg.MaxDelay) {
		exponential = float64(cfg.MaxDelay)
	}

	// Full jitter: random value in [0, exponential]
	jittered := rand.Float64() * exponential

	return time.Duration(jittered)
}

// ShouldRetry determines if a failed job should be retried.
// Returns (shouldRetry bool, reason string).
func ShouldRetry(cfg Config, currentRetryCount int, err error, retryable bool) (bool, string) {
	// If the error is explicitly marked as non-retryable, send to DLQ
	if !retryable {
		return false, "non-retryable error"
	}

	// If we've exhausted retries, send to DLQ
	if currentRetryCount >= cfg.MaxRetries {
		return false, "max retries exhausted"
	}

	return true, ""
}

// ClassifyError determines if an error is retryable.
//
// Retryable errors (transient, may succeed on retry):
//   - Network timeouts
//   - Connection refused
//   - Service temporarily unavailable (503)
//   - Resource exhaustion (temporary)
//   - Deadlock detected
//
// Non-retryable errors (will not succeed on retry):
//   - Validation errors (400)
//   - Authentication/authorization errors (401, 403)
//   - Not found (404)
//   - Business logic errors
//   - Permanent infrastructure failures
//
// This classification is a policy decision. Different task types may need
// different classifications. We provide a default classifier and allow
// task-type-specific overrides.
func ClassifyError(err error) bool {
	if err == nil {
		return false
	}

	// In a production system, we would inspect error types/codes.
	// For now, all errors are considered retryable by default.
	// Callers can override this per-task-type.
	return true
}

// ============================================================================
// RetryScheduler manages retry state for a job.
// ============================================================================

type RetryScheduler struct {
	config Config
}

func New(config Config) *RetryScheduler {
	return &RetryScheduler{config: config}
}

// HandleFailure processes a failed job and returns the next action.
func (rs *RetryScheduler) HandleFailure(currentRetry int, err error, retryable bool) Action {
	shouldRetry, reason := ShouldRetry(rs.config, currentRetry, err, retryable)

	if !shouldRetry {
		return Action{
			Type:   ActionDLQ,
			Reason: reason,
		}
	}

	delay := NextDelay(rs.config, currentRetry)

	return Action{
		Type:       ActionRetry,
		Delay:      delay,
		NextAttempt: currentRetry + 1,
	}
}

type ActionType string

const (
	ActionRetry ActionType = "retry"
	ActionDLQ   ActionType = "dlq"
)

type Action struct {
	Type        ActionType
	Delay       time.Duration
	NextAttempt int
	Reason      string
}
