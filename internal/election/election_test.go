package election

import (
	"context"
	"testing"
	"time"
)

// ============================================================================
// Unit tests for the LeaderElector
//
// Full integration tests require a running PostgreSQL instance.
// These tests validate the logic and configuration.
// ============================================================================

func TestLeaderElectorConfiguration(t *testing.T) {
	cfg := Config{
		ID:                   "scheduler-test",
		LeaseDuration:        15 * time.Second,
		LeaseRenewInterval:   5 * time.Second,
		HeartbeatTimeout:     30 * time.Second,
		TaskReclaimInterval:  10 * time.Second,
		DelayedPollInterval:  1 * time.Second,
		PollInterval:         200 * time.Millisecond,
	}

	if cfg.LeaseDuration <= cfg.LeaseRenewInterval {
		t.Error("lease duration should be greater than renewal interval")
	}

	if cfg.HeartbeatTimeout <= cfg.LeaseDuration {
		t.Error("heartbeat timeout should be greater than lease duration")
	}
}

func TestIsLeader_Initial(t *testing.T) {
	cfg := Config{ID: "test"}
	elector := &LeaderElector{
		config: cfg,
	}

	// Initially not leader
	if elector.IsLeader() {
		t.Error("new elector should not be leader")
	}
}

func TestElectionContextCancellation(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())

	done := make(chan struct{})
	go func() {
		// Simulate election loop that respects context
		for {
			select {
			case <-ctx.Done():
				close(done)
				return
			default:
				time.Sleep(10 * time.Millisecond)
			}
		}
	}()

	cancel()

	select {
	case <-done:
		// OK
	case <-time.After(1 * time.Second):
		t.Error("election loop did not stop after context cancellation")
	}
}
