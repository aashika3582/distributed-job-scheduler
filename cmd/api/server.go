package api

import (
	"context"
	"fmt"
	"net/http"
	"time"

	"github.com/distributed-scheduler/scheduler/internal/api/handlers"
	"github.com/distributed-scheduler/scheduler/internal/api/middleware"
	"github.com/distributed-scheduler/scheduler/internal/config"
	"github.com/distributed-scheduler/scheduler/internal/observability"
	"github.com/distributed-scheduler/scheduler/internal/security"
	"github.com/distributed-scheduler/scheduler/internal/storage/postgres"
	"github.com/distributed-scheduler/scheduler/internal/storage/redis"
	"github.com/gorilla/mux"
	"go.uber.org/zap"
)

// ============================================================================
// API Server
//
// Responsibilities:
//   - REST API for job submission, status, cancellation, DLQ management
//   - Request validation, authentication, rate limiting
//   - Middleware chain: recovery → logging → CORS → auth → rate limit → payload limit
//
// Does NOT directly schedule jobs. Job submission writes to PostgreSQL + Redis.
// The Scheduler goroutine picks them up.
// ============================================================================

type Server struct {
	config     config.Config
	httpServer *http.Server
	pgStore    *postgres.Store
	redisStore *redis.Store
	logger     *zap.Logger
}

func NewServer(cfg config.Config, pgStore *postgres.Store, redisStore *redis.Store, logger *zap.Logger) *Server {
	return &Server{
		config:  cfg,
		pgStore: pgStore,
		redisStore: redisStore,
		logger: logger,
	}
}

func (s *Server) Start(ctx context.Context) error {
	metrics := observability.NewMetrics(nil)

	// Initialize auth
	apiKeys := map[string]string{
		"default": "changeme",
	}
	auth := security.NewAuthenticator(apiKeys)
	limiter := security.NewRateLimiter(s.config.Security.RateLimitRPS, s.config.Security.RateLimitRPS*2)

	// Initialize handler
	h := handlers.NewHandler(s.pgStore, s.redisStore, s.logger, metrics)

	// Build router
	router := mux.NewRouter()

	// Health
	router.HandleFunc("/health", h.HealthCheck).Methods("GET")

	// Jobs API
	router.HandleFunc("/jobs", h.SubmitJob).Methods("POST")
	router.HandleFunc("/jobs", h.ListJobs).Methods("GET")
	router.HandleFunc("/jobs/{id}", h.GetJob).Methods("GET")
	router.HandleFunc("/jobs/{id}", h.CancelJob).Methods("DELETE")

	// Queues API
	router.HandleFunc("/queues", h.GetQueueStats).Methods("GET")

	// Workers API
	router.HandleFunc("/workers", h.ListWorkers).Methods("GET")

	// DLQ API
	router.HandleFunc("/dlq", h.ListDLQ).Methods("GET")
	router.HandleFunc("/dlq/{id}/requeue", h.RequeueDLQ).Methods("POST")

	// Apply middleware
	wrapped := middleware.Chain(
		router,
		middleware.RecoveryMiddleware(s.logger),
		middleware.RequestIDMiddleware(),
		middleware.LoggingMiddleware(s.logger),
		middleware.CORSMiddleware(),
		middleware.AuthMiddleware(auth, s.config.Security.AuthEnabled),
		middleware.RateLimitMiddleware(limiter),
		middleware.PayloadLimitMiddleware(s.config.Security.PayloadMaxBytes),
	)

	s.httpServer = &http.Server{
		Addr:         fmt.Sprintf("%s:%d", s.config.Server.Host, s.config.Server.HTTPPort),
		Handler:      wrapped,
		ReadTimeout:  s.config.Server.HTTPTimeout,
		WriteTimeout: s.config.Server.HTTPTimeout,
		IdleTimeout:  120 * time.Second,
	}

	// Start metrics server
	observability.StartMetricsServer(ctx, s.config.Observability.MetricsPort, s.logger)

	s.logger.Info("API server starting", zap.String("addr", s.httpServer.Addr))

	go func() {
		<-ctx.Done()
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		s.httpServer.Shutdown(shutdownCtx)
	}()

	if err := s.httpServer.ListenAndServe(); err != http.ErrServerClosed {
		return fmt.Errorf("http server error: %w", err)
	}
	return nil
}
