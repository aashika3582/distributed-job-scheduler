package security

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestAuthenticator_Validate(t *testing.T) {
	auth := NewAuthenticator(map[string]string{
		"test-user": "test-api-key-123",
	})

	tests := []struct {
		name     string
		apiKey   string
		wantOk   bool
	}{
		{"valid key", "test-api-key-123", true},
		{"invalid key", "wrong-key", false},
		{"empty key", "", false},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			req := httptest.NewRequest("GET", "/jobs", nil)
			if tt.apiKey != "" {
				req.Header.Set("X-API-Key", tt.apiKey)
			}
			ok, _, _ := auth.Validate(req.Context(), req)
			if ok != tt.wantOk {
				t.Errorf("Validate() = %v, want %v", ok, tt.wantOk)
			}
		})
	}
}

func TestRateLimiter_Allow(t *testing.T) {
	limiter := NewRateLimiter(5, 10)

	// Should allow burst
	for i := 0; i < 10; i++ {
		if !limiter.Allow("client1") {
			t.Errorf("expected Allow at iteration %d", i)
		}
	}

	// After burst, should reject
	if limiter.Allow("client1") {
		t.Error("expected reject after burst exhausted")
	}

	// Different client should be allowed
	if !limiter.Allow("client2") {
		t.Error("expected Allow for different client")
	}
}

func TestValidatePayload(t *testing.T) {
	tests := []struct {
		name    string
		payload []byte
		maxSize int64
		wantErr bool
	}{
		{"valid", []byte(`{"key":"value"}`), 1024, false},
		{"empty", []byte{}, 1024, true},
		{"too large", make([]byte, 2048), 1024, true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := ValidatePayload(tt.payload, tt.maxSize)
			if (err != nil) != tt.wantErr {
				t.Errorf("ValidatePayload() error = %v, wantErr %v", err, tt.wantErr)
			}
		})
	}
}

func TestValidateQueueName(t *testing.T) {
	tests := []struct {
		name    string
		queue   string
		wantErr bool
	}{
		{"valid", "default", false},
		{"valid with dash", "my-queue", false},
		{"valid with underscore", "my_queue", false},
		{"empty (ok)", "", false},
		{"too long", string(make([]byte, 200)), true},
		{"invalid char", "queue with spaces", true},
		{"invalid special", "queue@name", true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := ValidateQueueName(tt.queue)
			if (err != nil) != tt.wantErr {
				t.Errorf("ValidateQueueName() error = %v, wantErr %v", err, tt.wantErr)
			}
		})
	}
}

func TestSanitizeError(t *testing.T) {
	input := "connection failed: password=secret123 host=localhost"
	got := SanitizeError(nil)
	if got != "" {
		t.Errorf("SanitizeError(nil) should be empty, got %q", got)
	}

	sanitized := SanitizeError(fmt.Errorf(input))
	if strings.Contains(sanitized, "secret123") {
		t.Errorf("SanitizeError should mask password, got %q", sanitized)
	}
}
