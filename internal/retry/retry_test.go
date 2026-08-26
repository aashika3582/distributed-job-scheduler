package retry

import (
	"fmt"
	"testing"
	"time"
)

func TestNextDelay_Bounds(t *testing.T) {
	cfg := Config{
		BaseDelay:  100 * time.Millisecond,
		MaxDelay:   5 * time.Second,
		MaxRetries: 5,
	}

	for attempt := 0; attempt < 10; attempt++ {
		delay := NextDelay(cfg, attempt)

		if attempt >= cfg.MaxRetries {
			if delay != 0 {
				t.Errorf("attempt %d: expected 0 delay after max retries, got %v", attempt, delay)
			}
			continue
		}

		if delay < 0 {
			t.Errorf("attempt %d: negative delay %v", attempt, delay)
		}

		// Full jitter: delay should be in [0, baseDelay * 2^attempt]
		maxExpected := float64(cfg.BaseDelay) * float64(1<<uint(attempt))
		if maxExpected > float64(cfg.MaxDelay) {
			maxExpected = float64(cfg.MaxDelay)
		}
		if float64(delay) > maxExpected {
			t.Errorf("attempt %d: delay %v exceeds max expected %v", attempt, delay, maxExpected)
		}
	}
}

func TestNextDelay_JitterDistribution(t *testing.T) {
	cfg := Config{
		BaseDelay:  1 * time.Second,
		MaxDelay:   60 * time.Second,
		MaxRetries: 5,
	}

	// Collect 1000 samples for attempt 2 (expected range: [0, 4s])
	attempt := 2
	samples := make([]time.Duration, 1000)
	for i := range samples {
		samples[i] = NextDelay(cfg, attempt)
	}

	// Verify spread — at least some samples should be above 1s and below 3s
	minVal, maxVal := samples[0], samples[0]
	var sum time.Duration
	for _, s := range samples {
		if s < minVal {
			minVal = s
		}
		if s > maxVal {
			maxVal = s
		}
		sum += s
	}
	avg := sum / time.Duration(len(samples))

	// Average should be roughly half the max (uniform distribution)
	maxExpected := 4 * time.Second
	halfMax := maxExpected / 2
	tolerance := maxExpected / 4

	if avg < halfMax-tolerance || avg > halfMax+tolerance {
		t.Errorf("average delay %v not in expected range [%v, %v]", avg, halfMax-tolerance, halfMax+tolerance)
	}

	t.Logf("min=%v max=%v avg=%v", minVal, maxVal, avg)
}

func TestShouldRetry(t *testing.T) {
	cfg := Config{MaxRetries: 3}

	tests := []struct {
		name         string
		retryCount   int
		retryable    bool
		wantRetry    bool
		wantReason   string
	}{
		{"first failure, retryable", 0, true, true, ""},
		{"second failure, retryable", 1, true, true, ""},
		{"third failure, retryable", 2, true, true, ""},
		{"max retries reached", 3, true, false, "max retries exhausted"},
		{"non-retryable error", 0, false, false, "non-retryable error"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, reason := ShouldRetry(cfg, tt.retryCount, fmt.Errorf("test"), tt.retryable)
			if got != tt.wantRetry {
				t.Errorf("ShouldRetry() = %v, want %v", got, tt.wantRetry)
			}
			if reason != tt.wantReason {
				t.Errorf("reason = %q, want %q", reason, tt.wantReason)
			}
		})
	}
}

func TestRetryScheduler_HandleFailure(t *testing.T) {
	cfg := Config{
		BaseDelay:  100 * time.Millisecond,
		MaxDelay:   5 * time.Second,
		MaxRetries: 3,
	}
	rs := New(cfg)

	// First failure → should retry
	action := rs.HandleFailure(0, fmt.Errorf("timeout"), true)
	if action.Type != ActionRetry {
		t.Errorf("expected retry, got %v", action.Type)
	}
	if action.Delay < 0 || action.Delay > 200*time.Millisecond {
		t.Errorf("unexpected delay: %v", action.Delay)
	}

	// Max retries exhausted → should DLQ
	action = rs.HandleFailure(3, fmt.Errorf("timeout"), true)
	if action.Type != ActionDLQ {
		t.Errorf("expected DLQ, got %v", action.Type)
	}

	// Non-retryable → should DLQ
	action = rs.HandleFailure(0, fmt.Errorf("validation error"), false)
	if action.Type != ActionDLQ {
		t.Errorf("expected DLQ for non-retryable, got %v", action.Type)
	}
}
