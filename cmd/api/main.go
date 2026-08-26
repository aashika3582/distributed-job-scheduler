package main

import (
	"context"
	"os"
	"os/signal"
	"syscall"

	"github.com/distributed-scheduler/scheduler/cmd/api"
	"github.com/distributed-scheduler/scheduler/internal/config"
	"github.com/distributed-scheduler/scheduler/internal/storage/postgres"
	"github.com/distributed-scheduler/scheduler/internal/storage/redis"
	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
)

func main() {
	// Load configuration
	cfg, err := config.Load()
	if err != nil {
		panic("failed to load config: " + err.Error())
	}

	// Initialize logger
	var logger *zap.Logger
	if cfg.Observability.LogFormat == "console" {
		logger, _ = zap.NewDevelopment()
	} else {
		logCfg := zap.NewProductionConfig()
		logCfg.Level = zap.NewAtomicLevelAt(zapcore.InfoLevel)
		logger, _ = logCfg.Build()
	}
	defer logger.Sync()

	// Root context with cancellation
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	// Signal handling for graceful shutdown
	sigChan := make(chan os.Signal, 1)
	signal.Notify(sigChan, syscall.SIGINT, syscall.SIGTERM)
	go func() {
		<-sigChan
		logger.Info("received shutdown signal")
		cancel()
	}()

	// Connect to PostgreSQL
	pgStore, err := postgres.New(ctx, cfg.Postgres)
	if err != nil {
		logger.Fatal("failed to connect to PostgreSQL", zap.Error(err))
	}
	defer pgStore.Close()

	// Connect to Redis
	redisStore, err := redis.New(ctx, cfg.Redis.Addr, cfg.Redis.Password, cfg.Redis.DB)
	if err != nil {
		logger.Fatal("failed to connect to Redis", zap.Error(err))
	}
	defer redisStore.Close()

	// Start API server
	server := api.NewServer(*cfg, pgStore, redisStore, logger)
	if err := server.Start(ctx); err != nil {
		logger.Fatal("API server failed", zap.Error(err))
	}
}
