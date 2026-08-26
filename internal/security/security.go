package security

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/distributed-scheduler/scheduler/internal/config"
)

// ============================================================================
// Security Architecture
//
// Layers:
//   1. API Authentication (API keys or JWT tokens)
//   2. Rate limiting (token bucket per client)
//   3. mTLS between Scheduler ↔ Workers (production)
//   4. Input validation and payload size limits
//   5. Docker container isolation
//
// API Authentication:
//   - API key in X-API-Key header
//   - Keys are stored in a map (in production, use a vault or DB)
//   - Keys are rotated by updating the map; no restart needed
//
// Rate Limiting:
//   - Token bucket algorithm per API key
//   - Allows burst traffic up to bucket size
//   - Returns 429 Too Many Requests when exhausted
//   - Respects Retry-After header convention
//
// mTLS (production):
//   - Scheduler and workers authenticate via client certificates
//   - Prevents unauthorized nodes from joining the cluster
//   - Certificates are generated per-node; CA is internal
//   - Configured via TLS_CERT_FILE, TLS_KEY_FILE, TLS_CA_FILE env vars
//
// Attack vectors and mitigations:
//   - Replay attacks: API keys are validated per-request; add nonce+timestamp for JWT
//   - Payload bombs: PAYLOAD_MAX_BYTES limits request body size
//   - Resource exhaustion: rate limiting + concurrency limits
//   - Worker impersonation: mTLS prevents unauthorized workers
//   - Queue poisoning: all payloads are validated before enqueueing
//   - Information leakage: error messages don't expose internals
// ============================================================================

type Authenticator struct {
	apiKeys map[string]*APIKeyInfo
	mu      sync.RWMutex
}

type APIKeyInfo struct {
	Key         string
	Name        string
	RateLimit   int // requests per second
	CreatedAt   time.Time
	LastUsedAt  time.Time
}

func NewAuthenticator(apiKeys map[string]string) *Authenticator {
	keys := make(map[string]*APIKeyInfo)
	for name, key := range apiKeys {
		keys[key] = &APIKeyInfo{
			Key:       key,
			Name:      name,
			RateLimit: 1000,
			CreatedAt: time.Now(),
		}
	}
	return &Authenticator{apiKeys: keys}
}

func (a *Authenticator) Validate(ctx context.Context, r *http.Request) (bool, string, error) {
	apiKey := r.Header.Get("X-API-Key")
	if apiKey == "" {
		return false, "", fmt.Errorf("missing API key")
	}

	a.mu.RLock()
	defer a.mu.RUnlock()

	info, ok := a.apiKeys[apiKey]
	if !ok {
		return false, "", fmt.Errorf("invalid API key")
	}

	info.LastUsedAt = time.Now()
	return true, info.Name, nil
}

func GenerateAPIKey() (string, error) {
	bytes := make([]byte, 32)
	if _, err := rand.Read(bytes); err != nil {
		return "", err
	}
	return hex.EncodeToString(bytes), nil
}

// ============================================================================
// Rate Limiter (Token Bucket)
// ============================================================================

type RateLimiter struct {
	buckets map[string]*TokenBucket
	mu      sync.Mutex
	rate    int
	burst   int
}

type TokenBucket struct {
	tokens    float64
	lastTime  time.Time
	rate      float64
	burst     float64
}

func NewRateLimiter(ratePerSecond, burstSize int) *RateLimiter {
	return &RateLimiter{
		buckets: make(map[string]*TokenBucket),
		rate:    ratePerSecond,
		burst:   burstSize,
	}
}

func (rl *RateLimiter) Allow(key string) bool {
	rl.mu.Lock()
	defer rl.mu.Unlock()

	bucket, exists := rl.buckets[key]
	if !exists {
		bucket = &TokenBucket{
			tokens:   float64(rl.burst),
			lastTime: time.Now(),
			rate:     float64(rl.rate),
			burst:    float64(rl.burst),
		}
		rl.buckets[key] = bucket
	}

	now := time.Now()
	elapsed := now.Sub(bucket.lastTime).Seconds()
	bucket.tokens += elapsed * bucket.rate
	if bucket.tokens > bucket.burst {
		bucket.tokens = bucket.burst
	}
	bucket.lastTime = now

	if bucket.tokens >= 1 {
		bucket.tokens--
		return true
	}
	return false
}

// ============================================================================
// Input Validation
// ============================================================================

func ValidatePayload(payload []byte, maxSize int64) error {
	if int64(len(payload)) > maxSize {
		return fmt.Errorf("payload exceeds maximum size of %d bytes", maxSize)
	}
	if len(payload) == 0 {
		return fmt.Errorf("payload cannot be empty")
	}
	return nil
}

func ValidateQueueName(queue string) error {
	if queue == "" {
		return nil // Default queue is allowed
	}
	if len(queue) > 128 {
		return fmt.Errorf("queue name exceeds 128 characters")
	}
	for _, c := range queue {
		if !isAlphanumeric(c) && c != '_' && c != '-' && c != '.' {
			return fmt.Errorf("queue name contains invalid character: %c", c)
		}
	}
	return nil
}

func isAlphanumeric(c rune) bool {
	return (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9')
}

func SanitizeError(err error) string {
	if err == nil {
		return ""
	}
	msg := err.Error()
	// Remove internal details that could leak sensitive information
	msg = strings.ReplaceAll(msg, "password=", "password=***")
	msg = strings.ReplaceAll(msg, "Authorization", "Authorization***")
	return msg
}
