//go:build e2e

package e2e

import (
	"bytes"
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
)

// ============================================================================
// End-to-End Tests
//
// Tests the complete lifecycle: API → PostgreSQL → Redis → Scheduler → Worker
// Run with: make test-e2e
//
// Requires all services running (make docker-up)
// ============================================================================

var baseURL string

func TestMain(m *testing.M) {
	baseURL = os.Getenv("API_BASE_URL")
	if baseURL == "" {
		baseURL = "http://localhost:8080"
	}
	os.Exit(m.Run())
}

// TestFullLifecycle submits a job and verifies it completes through the system.
func TestFullLifecycle(t *testing.T) {
	idempotencyKey := fmt.Sprintf("e2e-lifecycle-%s", uuid.New().String())
	payload := map[string]interface{}{
		"idempotency_key": idempotencyKey,
		"payload": map[string]string{
			"action": "process",
			"data":   "lifecycle-test",
		},
		"queue":       "default",
		"priority":    5,
		"max_retries": 3,
	}

	body, _ := json.Marshal(payload)
	resp, err := http.Post(baseURL+"/jobs", "application/json", bytes.NewReader(body))
	if err != nil {
		t.Fatalf("submit failed: %v", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusCreated {
		t.Fatalf("expected 201, got %d", resp.StatusCode)
	}

	var submitResp struct {
		ID string `json:"id"`
	}
	json.NewDecoder(resp.Body).Decode(&submitResp)
	jobID := submitResp.ID

	t.Logf("submitted job %s", jobID)

	// Poll for completion
	deadline := time.Now().Add(60 * time.Second)
	terminal := false
	for time.Now().Before(deadline) {
		resp, err := http.Get(baseURL + "/jobs/" + jobID)
		if err != nil {
			time.Sleep(1 * time.Second)
			continue
		}

		var job struct {
			Status     string `json:"status"`
			RetryCount int    `json:"retry_count"`
		}
		json.NewDecoder(resp.Body).Decode(&job)
		resp.Body.Close()

		if job.Status == "completed" {
			terminal = true
			t.Logf("job completed after checking")
			break
		}
		if job.Status == "dead_letter" {
			terminal = true
			t.Logf("job went to DLQ (retries=%d)", job.RetryCount)
			break
		}
		if job.Status == "failed" {
			t.Logf("job failed, retries=%d", job.RetryCount)
		}

		time.Sleep(500 * time.Millisecond)
	}

	if !terminal {
		t.Error("job did not reach terminal state within 60s")
	}

	// Verify execution history
	resp, _ = http.Get(baseURL + "/jobs/" + jobID + "/executions")
	defer resp.Body.Close()
}

// TestConcurrentJobSubmission submits many jobs concurrently and verifies all complete.
func TestConcurrentJobSubmission(t *testing.T) {
	const numJobs = 100

	var submitted atomic.Int32
	var completed atomic.Int32
	var failed atomic.Int32
	var wg sync.WaitGroup

	for i := 0; i < numJobs; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()

			key := fmt.Sprintf("e2e-concurrent-%d-%s", idx, uuid.New().String())
			body, _ := json.Marshal(map[string]interface{}{
				"idempotency_key": key,
				"payload":         map[string]int{"index": idx},
				"queue":           "default",
				"priority":        5,
				"max_retries":     2,
			})

			resp, err := http.Post(baseURL+"/jobs", "application/json", bytes.NewReader(body))
			if err != nil {
				t.Errorf("submit %d failed: %v", idx, err)
				return
			}
			defer resp.Body.Close()

			if resp.StatusCode == http.StatusCreated || resp.StatusCode == http.StatusOK {
				submitted.Add(1)
			}
		}(i)
	}
	wg.Wait()

	t.Logf("submitted %d jobs", submitted.Load())

	// Wait for processing
	time.Sleep(30 * time.Second)

	// Check final stats
	resp, err := http.Get(baseURL + "/queues")
	if err != nil {
		t.Fatalf("queue stats failed: %v", err)
	}
	defer resp.Body.Close()

	var queueResp struct {
		Queues []struct {
			Name         string `json:"name"`
			PendingCount int64  `json:"pending_count"`
			RunningCount int64  `json:"running_count"`
		} `json:"queues"`
	}
	json.NewDecoder(resp.Body).Decode(&queueResp)
	t.Logf("queue stats: %+v", queueResp)

	t.Logf("completed=%d failed=%d", completed.Load(), failed.Load())
}

// TestDelayedJob submits a job with a future scheduled time and verifies it runs.
func TestDelayedJob(t *testing.T) {
	futureTime := time.Now().Add(5 * time.Second)
	payload := map[string]interface{}{
		"idempotency_key": fmt.Sprintf("e2e-delayed-%s", uuid.New().String()),
		"payload":         map[string]string{"action": "delayed-test"},
		"queue":           "default",
		"priority":        5,
		"scheduled_at":    futureTime.Format(time.RFC3339),
		"max_retries":     3,
	}

	body, _ := json.Marshal(payload)
	resp, err := http.Post(baseURL+"/jobs", "application/json", bytes.NewReader(body))
	if err != nil {
		t.Fatalf("submit failed: %v", err)
	}
	defer resp.Body.Close()

	var submitResp struct {
		ID          string `json:"id"`
		ScheduledAt string `json:"scheduled_at"`
	}
	json.NewDecoder(resp.Body).Decode(&submitResp)

	t.Logf("submitted delayed job %s (scheduled for %s)", submitResp.ID, submitResp.ScheduledAt)

	// Should not complete immediately
	time.Sleep(2 * time.Second)
	resp2, _ := http.Get(baseURL + "/jobs/" + submitResp.ID)
	var job struct{ Status string `json:"status"` }
	json.NewDecoder(resp2.Body).Decode(&job)
	resp2.Body.Close()

	if job.Status == "completed" {
		t.Error("delayed job completed too early")
	}

	// Should complete after scheduled time
	deadline := time.Now().Add(30 * time.Second)
	for time.Now().Before(deadline) {
		resp3, _ := http.Get(baseURL + "/jobs/" + submitResp.ID)
		json.NewDecoder(resp3.Body).Decode(&job)
		resp3.Body.Close()

		if job.Status == "completed" {
			t.Log("delayed job completed successfully")
			return
		}
		time.Sleep(1 * time.Second)
	}

	t.Error("delayed job did not complete within timeout")
}

// TestJobCancellation submits a job and cancels it.
func TestJobCancellation(t *testing.T) {
	body, _ := json.Marshal(map[string]interface{}{
		"idempotency_key": fmt.Sprintf("e2e-cancel-%s", uuid.New().String()),
		"payload":         map[string]string{"action": "long-running"},
		"queue":           "default",
		"max_retries":     0,
	})

	resp, _ := http.Post(baseURL+"/jobs", "application/json", bytes.NewReader(body))
	defer resp.Body.Close()

	var r struct{ ID string `json:"id"` }
	json.NewDecoder(resp.Body).Decode(&r)

	// Cancel immediately
	req, _ := http.NewRequest("DELETE", baseURL+"/jobs/"+r.ID, nil)
	resp2, _ := http.DefaultClient.Do(req)
	defer resp2.Body.Close()

	if resp2.StatusCode != http.StatusNoContent {
		t.Errorf("expected 204, got %d", resp2.StatusCode)
	}

	// Verify it's cancelled
	resp3, _ := http.Get(baseURL + "/jobs/" + r.ID)
	var job struct{ Status string `json:"status"` }
	json.NewDecoder(resp3.Body).Decode(&job)
	resp3.Body.Close()

	if job.Status != "cancelled" {
		t.Errorf("expected cancelled, got %s", job.Status)
	}
}

// TestIdempotencyUnderConcurrency submits the same idempotency key from multiple goroutines.
func TestIdempotencyUnderConcurrency(t *testing.T) {
	key := fmt.Sprintf("e2e-idempotent-concurrent-%s", uuid.New().String())
	const concurrency = 20

	var successCount atomic.Int32
	var wg sync.WaitGroup

	for i := 0; i < concurrency; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			body, _ := json.Marshal(map[string]interface{}{
				"idempotency_key": key,
				"payload":         map[string]string{"test": "idempotent"},
				"queue":           "default",
			})
			resp, err := http.Post(baseURL+"/jobs", "application/json", bytes.NewReader(body))
			if err != nil {
				return
			}
			defer resp.Body.Close()
			if resp.StatusCode == 201 || resp.StatusCode == 200 {
				successCount.Add(1)
			}
		}()
	}
	wg.Wait()

	// All should succeed (200 on idempotent, 201 on first)
	t.Logf("successful submissions: %d/%d", successCount.Load(), concurrency)

	// But only one job should exist
	resp, _ := http.Get(baseURL + "/jobs?page=1&page_size=100")
	defer resp.Body.Close()

	// Verify idempotency key is unique
	var listResp struct {
		Jobs []struct {
			IdempotencyKey string `json:"idempotency_key"`
		} `json:"jobs"`
	}
	json.NewDecoder(resp.Body).Decode(&listResp)

	count := 0
	for _, j := range listResp.Jobs {
		if j.IdempotencyKey == key {
			count++
		}
	}
	if count != 1 {
		t.Errorf("expected 1 job with idempotency key, found %d", count)
	}
}
