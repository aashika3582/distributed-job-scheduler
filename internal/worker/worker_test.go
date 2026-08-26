package worker

import (
	"context"
	"encoding/json"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/distributed-scheduler/scheduler/internal/config"
	"github.com/google/uuid"
)

func newTestWorker(concurrency int) *Worker {
	cfg := config.WorkerConfig{
		ID:                "test-worker",
		HeartbeatInterval: 1 * time.Hour, // Disable heartbeat for tests
		Concurrency:       concurrency,
		ShutdownTimeout:   5 * time.Second,
	}
	return New(cfg, nil, nil)
}

func TestWorker_SubmitJob(t *testing.T) {
	w := newTestWorker(2)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	w.Start(ctx)

	// Should accept jobs up to concurrency
	for i := 0; i < 2; i++ {
		req := &JobRequest{
			JobID:      uuid.New(),
			Queue:      "default",
			Payload:    json.RawMessage(`{"test": true}`),
			MaxRuntime: 5 * time.Second,
		}
		if !w.SubmitJob(req) {
			t.Errorf("expected SubmitJob to succeed at iteration %d", i)
		}
	}

	// Third job should be rejected (backpressure)
	req := &JobRequest{
		JobID:      uuid.New(),
		Queue:      "default",
		Payload:    json.RawMessage(`{"test": true}`),
		MaxRuntime: 5 * time.Second,
	}
	if w.SubmitJob(req) {
		t.Error("expected SubmitJob to fail (backpressure)")
	}

	w.Stop()
}

func TestWorker_CancelJob(t *testing.T) {
	w := newTestWorker(5)

	// Store a cancel function
	var cancelled atomic.Bool
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	jobID := uuid.New()
	w.activeJobs.Store(jobID, func() {
		cancelled.Store(true)
		cancel()
	})

	if !w.CancelJob(jobID) {
		t.Error("expected CancelJob to return true")
	}
	if !cancelled.Load() {
		t.Error("expected cancel function to be called")
	}

	// Cancel again — should return false (already deleted)
	if w.CancelJob(jobID) {
		t.Error("expected CancelJob to return false for non-existent job")
	}
}

func TestWorker_TaskExecution(t *testing.T) {
	w := newTestWorker(5)

	var executed atomic.Int32
	w.RegisterHandler("test-queue", func(ctx context.Context, payload json.RawMessage) (json.RawMessage, error) {
		executed.Add(1)
		return json.Marshal(map[string]string{"status": "ok"})
	})

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	w.Start(ctx)

	req := &JobRequest{
		JobID:      uuid.New(),
		Queue:      "test-queue",
		Payload:    json.RawMessage(`{"data": 42}`),
		MaxRuntime: 5 * time.Second,
	}

	if !w.SubmitJob(req) {
		t.Fatal("failed to submit job")
	}

	// Wait for execution
	time.Sleep(100 * time.Millisecond)

	if executed.Load() != 1 {
		t.Errorf("expected 1 execution, got %d", executed.Load())
	}

	w.Stop()
}

func TestWorker_GracefulShutdown(t *testing.T) {
	w := newTestWorker(5)

	var completed sync.WaitGroup
	completed.Add(3)

	w.RegisterHandler("slow-queue", func(ctx context.Context, payload json.RawMessage) (json.RawMessage, error) {
		defer completed.Done()
		time.Sleep(50 * time.Millisecond)
		return nil, nil
	})

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	w.Start(ctx)

	for i := 0; i < 3; i++ {
		w.SubmitJob(&JobRequest{
			JobID:      uuid.New(),
			Queue:      "slow-queue",
			Payload:    json.RawMessage(`{}`),
			MaxRuntime: 5 * time.Second,
		})
	}

	// Stop should wait for in-flight jobs
	w.Stop()

	// All jobs should have completed
	done := make(chan struct{})
	go func() {
		completed.Wait()
		close(done)
	}()

	select {
	case <-done:
		// OK
	case <-time.After(2 * time.Second):
		t.Error("shutdown did not wait for in-flight jobs")
	}
}

func TestWorker_PanicRecovery(t *testing.T) {
	w := newTestWorker(5)

	w.RegisterHandler("panic-queue", func(ctx context.Context, payload json.RawMessage) (json.RawMessage, error) {
		panic("task panic")
	})

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	w.Start(ctx)

	w.SubmitJob(&JobRequest{
		JobID:      uuid.New(),
		Queue:      "panic-queue",
		Payload:    json.RawMessage(`{}`),
		MaxRuntime: 5 * time.Second,
	})

	time.Sleep(100 * time.Millisecond)

	// Worker should still be alive — try another job
	var executed atomic.Bool
	w.RegisterHandler("after-panic", func(ctx context.Context, payload json.RawMessage) (json.RawMessage, error) {
		executed.Store(true)
		return nil, nil
	})

	w.SubmitJob(&JobRequest{
		JobID:      uuid.New(),
		Queue:      "after-panic",
		Payload:    json.RawMessage(`{}`),
		MaxRuntime: 5 * time.Second,
	})

	time.Sleep(100 * time.Millisecond)

	if !executed.Load() {
		t.Error("worker died after panic, could not execute subsequent job")
	}

	w.Stop()
}

func TestSimulatedTask(t *testing.T) {
	// Test successful execution
	result, err := SimulatedTask(context.Background(), json.RawMessage(`{"duration_ms": 10}`))
	if err != nil {
		t.Errorf("unexpected error: %v", err)
	}
	if result == nil {
		t.Error("expected non-nil result")
	}

	// Test failure
	_, err = SimulatedTask(context.Background(), json.RawMessage(`{"should_fail": true, "error_msg": "test error"}`))
	if err == nil {
		t.Error("expected error for should_fail task")
	}

	// Test context cancellation
	ctx, cancel := context.WithTimeout(context.Background(), 1*time.Millisecond)
	defer cancel()
	time.Sleep(2 * time.Millisecond)
	_, err = SimulatedTask(ctx, json.RawMessage(`{"duration_ms": 5000}`))
	if err == nil {
		t.Error("expected error for cancelled context")
	}
}
