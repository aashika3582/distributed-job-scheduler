package main

import (
	"context"
	"os"
	"os/signal"
	"syscall"

	"github.com/distributed-scheduler/scheduler/internal/config"
	"github.com/distributed-scheduler/scheduler/internal/election"
	"github.com/distributed-scheduler/scheduler/internal/heartbeat"
	"github.com/distributed-scheduler/scheduler/internal/observability"
	"github.com/distributed-scheduler/scheduler/internal/scheduler"
	"github.com/distributed-scheduler/scheduler/internal/storage/postgres"
	"github.com/distributed-scheduler/scheduler/internal/storage/redis"
	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
)

func main() {
	cfg, err := config.Load()
	if err != nil {
		panic("failed to load config: " + err.Error())
	}

	var logger *zap.Logger
	if cfg.Observability.LogFormat == "console" {
		logger, _ = zap.NewDevelopment()
	} else {
		logCfg := zap.NewProductionConfig()
		logCfg.Level = zap.NewAtomicLevelAt(zapcore.InfoLevel)
		logger, _ = logCfg.Build()
	}
	defer logger.Sync()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	sigChan := make(chan os.Signal, 1)
	signal.Notify(sigChan, syscall.SIGINT, syscall.SIGTERM)
	go func() {
		<-sigChan
		logger.Info("received shutdown signal")
		cancel()
	}()

	pgStore, err := postgres.New(ctx, cfg.Postgres)
	if err != nil {
		logger.Fatal("failed to connect to PostgreSQL", zap.Error(err))
	}
	defer pgStore.Close()

	redisStore, err := redis.New(ctx, cfg.Redis.Addr, cfg.Redis.Password, cfg.Redis.DB)
	if err != nil {
		logger.Fatal("failed to connect to Redis", zap.Error(err))
	}
	defer redisStore.Close()

	metrics := observability.NewMetrics(nil)
	observability.StartMetricsServer(ctx, cfg.Observability.MetricsPort, logger)

	elector := election.NewLeaderElector(cfg.Scheduler, pgStore.Pool(), logger, metrics)
	detector := heartbeat.NewFailureDetector(pgStore, logger, metrics,
		cfg.Scheduler.PollInterval, cfg.Scheduler.HeartbeatTimeout)

	sched := scheduler.New(cfg.Scheduler, pgStore, redisStore, elector, detector, logger, metrics)
	sched.Start(ctx)

	logger.Info("scheduler started", zap.String("id", cfg.Scheduler.ID))

	<-ctx.Done()
	sched.Stop()
	logger.Info("scheduler stopped")
}
