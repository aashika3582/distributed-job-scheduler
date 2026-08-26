//go:build integration

package integration

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"testing"
	"time"

	"github.com/google/uuid"
)

// ============================================================================
// Integration Tests
//
// These tests require running PostgreSQL and Redis.
// Run with: make test-integration
//
// They test the full API → PostgreSQL → Redis → Scheduler flow.
// ============================================================================

var baseURL string

func TestMain(m *testing.M) {
	baseURL = os.Getenv("API_BASE_URL")
	if baseURL == "" {
		baseURL = "http://localhost:8080"
	}
	os.Exit(m.Run())
}

func TestSubmitAndGetJob(t *testing.T) {
	idempotencyKey := fmt.Sprintf("test-%s", uuid.New().String())
	payload := map[string]string{"action": "test", "data": "hello"}

	body, _ := json.Marshal(map[string]interface{}{
		"idempotency_key": idempotencyKey,
		"payload":         payload,
		"queue":           "default",
		"priority":        5,
		"max_retries":     3,
	})

	// Submit
	resp, err := http.Post(baseURL+"/jobs", "application/json", bytes.NewReader(body))
	if err != nil {
		t.Fatalf("failed to submit job: %v", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusCreated {
		t.Fatalf("expected 201, got %d", resp.StatusCode)
	}

	var submitResp struct {
		ID        string    `json:"id"`
		Status    string    `json:"status"`
		CreatedAt time.Time `json:"created_at"`
	}
	json.NewDecoder(resp.Body).Decode(&submitResp)

	if submitResp.ID == "" {
		t.Fatal("expected non-empty job ID")
	}
	if submitResp.Status != "queued" {
		t.Errorf("expected status 'queued', got %q", submitResp.Status)
	}

	t.Logf("submitted job %s", submitResp.ID)

	// Get
	resp2, err := http.Get(baseURL + "/jobs/" + submitResp.ID)
	if err != nil {
		t.Fatalf("failed to get job: %v", err)
	}
	defer resp2.Body.Close()

	if resp2.StatusCode != http.StatusOK {
		t.Fatalf("expected 200, got %d", resp2.StatusCode)
	}

	var jobResp struct {
		ID     string `json:"id"`
		Status string `json:"status"`
	}
	json.NewDecoder(resp2.Body).Decode(&jobResp)

	if jobResp.ID != submitResp.ID {
		t.Errorf("expected same job ID, got %q", jobResp.ID)
	}
}

func TestIdempotency(t *testing.T) {
	idempotencyKey := fmt.Sprintf("idempotent-%s", uuid.New().String())

	body, _ := json.Marshal(map[string]interface{}{
		"idempotency_key": idempotencyKey,
		"payload":         map[string]string{"test": "idempotency"},
		"queue":           "default",
	})

	// First submission
	resp1, err := http.Post(baseURL+"/jobs", "application/json", bytes.NewReader(body))
	if err != nil {
		t.Fatalf("first submit failed: %v", err)
	}
	defer resp1.Body.Close()

	var r1 struct{ ID string `json:"id"` }
	json.NewDecoder(resp1.Body).Decode(&r1)

	// Second submission with same idempotency key
	resp2, err := http.Post(baseURL+"/jobs", "application/json", bytes.NewReader(body))
	if err != nil {
		t.Fatalf("second submit failed: %v", err)
	}
	defer resp2.Body.Close()

	var r2 struct{ ID string `json:"id"` }
	json.NewDecoder(resp2.Body).Decode(&r2)

	if r1.ID != r2.ID {
		t.Errorf("idempotency broken: got different IDs %s vs %s", r1.ID, r2.ID)
	}
	if resp2.StatusCode != http.StatusOK {
		t.Errorf("expected 200 for idempotent request, got %d", resp2.StatusCode)
	}
}

func TestCancelJob(t *testing.T) {
	idempotencyKey := fmt.Sprintf("cancel-test-%s", uuid.New().String())

	body, _ := json.Marshal(map[string]interface{}{
		"idempotency_key": idempotencyKey,
		"payload":         map[string]string{"test": "cancel"},
		"queue":           "default",
	})

	resp, _ := http.Post(baseURL+"/jobs", "application/json", bytes.NewReader(body))
	defer resp.Body.Close()

	var r struct{ ID string `json:"id"` }
	json.NewDecoder(resp.Body).Decode(&r)

	// Cancel
	req, _ := http.NewRequest("DELETE", baseURL+"/jobs/"+r.ID, nil)
	resp2, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("cancel failed: %v", err)
	}
	defer resp2.Body.Close()

	if resp2.StatusCode != http.StatusNoContent {
		t.Errorf("expected 204, got %d", resp2.StatusCode)
	}
}

func TestListJobs(t *testing.T) {
	resp, err := http.Get(baseURL + "/jobs?page=1&page_size=10")
	if err != nil {
		t.Fatalf("list jobs failed: %v", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		t.Errorf("expected 200, got %d", resp.StatusCode)
	}
}

func TestQueueStats(t *testing.T) {
	resp, err := http.Get(baseURL + "/queues")
	if err != nil {
		t.Fatalf("queue stats failed: %v", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		t.Errorf("expected 200, got %d", resp.StatusCode)
	}
}

func TestWorkersList(t *testing.T) {
	resp, err := http.Get(baseURL + "/workers")
	if err != nil {
		t.Fatalf("list workers failed: %v", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		t.Errorf("expected 200, got %d", resp.StatusCode)
	}
}

func TestDLQEmpty(t *testing.T) {
	resp, err := http.Get(baseURL + "/dlq")
	if err != nil {
		t.Fatalf("DLQ list failed: %v", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		t.Errorf("expected 200, got %d", resp.StatusCode)
	}
}

func TestHealthCheck(t *testing.T) {
	resp, err := http.Get(baseURL + "/health")
	if err != nil {
		t.Fatalf("health check failed: %v", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		t.Errorf("expected 200, got %d", resp.StatusCode)
	}
}

func TestInvalidPayload(t *testing.T) {
	resp, err := http.Post(baseURL+"/jobs", "application/json", bytes.NewReader([]byte("not json")))
	if err != nil {
		t.Fatalf("request failed: %v", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusBadRequest {
		t.Errorf("expected 400, got %d", resp.StatusCode)
	}
}

func TestConcurrentSubmissions(t *testing.T) {
	const concurrency = 50
	results := make(chan int, concurrency)

	for i := 0; i < concurrency; i++ {
		go func(idx int) {
			idempotencyKey := fmt.Sprintf("concurrent-%d-%s", idx, uuid.New().String())
			body, _ := json.Marshal(map[string]interface{}{
				"idempotency_key": idempotencyKey,
				"payload":         map[string]string{"index": fmt.Sprintf("%d", idx)},
				"queue":           "default",
			})

			resp, err := http.Post(baseURL+"/jobs", "application/json", bytes.NewReader(body))
			if err != nil {
				results <- http.StatusInternalServerError
				return
			}
			defer resp.Body.Close()
			results <- resp.StatusCode
		}(i)
	}

	for i := 0; i < concurrency; i++ {
		code := <-results
		if code != http.StatusCreated {
			t.Errorf("concurrent submission %d: expected 201, got %d", i, code)
		}
	}
}

// TestEndToEndFlow submits a job and waits for it to be processed.
func TestEndToEndFlow(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping e2e in short mode")
	}

	idempotencyKey := fmt.Sprintf("e2e-%s", uuid.New().String())
	body, _ := json.Marshal(map[string]interface{}{
		"idempotency_key": idempotencyKey,
		"payload":         map[string]string{"action": "process", "duration_ms": "100"},
		"queue":           "default",
	})

	resp, _ := http.Post(baseURL+"/jobs", "application/json", bytes.NewReader(body))
	defer resp.Body.Close()

	var r struct{ ID string `json:"id"` }
	json.NewDecoder(resp.Body).Decode(&r)

	// Poll for completion
	deadline := time.Now().Add(30 * time.Second)
	for time.Now().Before(deadline) {
		resp, err := http.Get(baseURL + "/jobs/" + r.ID)
		if err != nil {
			time.Sleep(500 * time.Millisecond)
			continue
		}

		var job struct {
			Status string `json:"status"`
		}
		json.NewDecoder(resp.Body).Decode(&job)
		resp.Body.Close()

		if job.Status == "completed" || job.Status == "dead_letter" {
			t.Logf("job reached terminal state: %s", job.Status)
			return
		}

		time.Sleep(500 * time.Millisecond)
	}

	t.Error("job did not reach terminal state within timeout")
}
