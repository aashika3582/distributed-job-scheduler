package observability

import (
	"context"
	"fmt"
	"net/http"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/exporters/prometheus"
	"go.opentelemetry.io/otel/sdk/metric"
	"go.uber.org/zap"
)

// ============================================================================
// Metrics (Prometheus)
//
// All metrics follow Prometheus naming conventions:
//   - _total suffix for counters
//   - _seconds suffix for durations
//   - Labels for dimensional data
//
// Key metric groups:
//   1. Task lifecycle: submitted, completed, failed, retried, DLQ
//   2. Queue health: depth, wait time
//   3. Worker health: utilization, failures
//   4. Scheduler health: failovers, elections
//   5. Infrastructure: Redis/PG latency
// ============================================================================

type Metrics struct {
	// Task lifecycle
	TasksSubmitted   prometheus.Counter
	TasksCompleted   prometheus.Counter
	TasksFailed      prometheus.Counter
	TasksRetried     prometheus.Counter
	TasksCancelled   prometheus.Counter
	TasksDeadLettered prometheus.Counter
	TasksReclaimed   prometheus.Counter

	// Task timing
	TaskExecutionDuration *prometheus.HistogramVec
	TaskWaitTime          *prometheus.HistogramVec

	// Queue
	QueueDepth *prometheus.GaugeVec

	// Workers
	WorkerUtilization  *prometheus.GaugeVec
	WorkerFailures     prometheus.Counter
	WorkerActiveGauge  *prometheus.GaugeVec

	// Scheduler
	SchedulerLeader       prometheus.Gauge
	SchedulerFailovers    prometheus.Counter
	SchedulerElectionsWon prometheus.Counter

	// DLQ
	DLQSize prometheus.Gauge

	// Infrastructure
	PostgresQueryDuration *prometheus.HistogramVec
	RedisCommandDuration  *prometheus.HistogramVec
}

func NewMetrics(reg prometheus.Registerer) *Metrics {
	if reg == nil {
		reg = prometheus.DefaultRegisterer
	}

	m := &Metrics{
		TasksSubmitted: promauto(reg).NewCounter(prometheus.CounterOpts{
			Namespace: "scheduler",
			Subsystem: "tasks",
			Name:      "submitted_total",
			Help:      "Total number of tasks submitted",
		}),
		TasksCompleted: promauto(reg).NewCounter(prometheus.CounterOpts{
			Namespace: "scheduler",
			Subsystem: "tasks",
			Name:      "completed_total",
			Help:      "Total number of tasks completed successfully",
		}),
		TasksFailed: promauto(reg).NewCounter(prometheus.CounterOpts{
			Namespace: "scheduler",
			Subsystem: "tasks",
			Name:      "failed_total",
			Help:      "Total number of tasks that failed",
		}),
		TasksRetried: promauto(reg).NewCounter(prometheus.CounterOpts{
			Namespace: "scheduler",
			Subsystem: "tasks",
			Name:      "retried_total",
			Help:      "Total number of tasks retried",
		}),
		TasksCancelled: promauto(reg).NewCounter(prometheus.CounterOpts{
			Namespace: "scheduler",
			Subsystem: "tasks",
			Name:      "cancelled_total",
			Help:      "Total number of tasks cancelled",
		}),
		TasksDeadLettered: promauto(reg).NewCounter(prometheus.CounterOpts{
			Namespace: "scheduler",
			Subsystem: "tasks",
			Name:      "dead_lettered_total",
			Help:      "Total number of tasks sent to dead letter queue",
		}),
		TasksReclaimed: promauto(reg).NewCounter(prometheus.CounterOpts{
			Namespace: "scheduler",
			Subsystem: "tasks",
			Name:      "reclaimed_total",
			Help:      "Total number of tasks reclaimed from dead workers",
		}),
		TaskExecutionDuration: promauto(reg).NewHistogramVec(prometheus.HistogramOpts{
			Namespace: "scheduler",
			Subsystem: "tasks",
			Name:      "execution_duration_seconds",
			Help:      "Task execution duration in seconds",
			Buckets:   []float64{0.01, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30, 60},
		}, []string{"queue"}),
		TaskWaitTime: promauto(reg).NewHistogramVec(prometheus.HistogramOpts{
			Namespace: "scheduler",
			Subsystem: "tasks",
			Name:      "wait_time_seconds",
			Help:      "Time tasks spend waiting in queue before execution",
			Buckets:   []float64{0.001, 0.005, 0.01, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30},
		}, []string{"queue"}),
		QueueDepth: promauto(reg).NewGaugeVec(prometheus.GaugeOpts{
			Namespace: "scheduler",
			Subsystem: "queue",
			Name:      "depth",
			Help:      "Current number of pending jobs in queue",
		}, []string{"queue"}),
		WorkerUtilization: promauto(reg).NewGaugeVec(prometheus.GaugeOpts{
			Namespace: "scheduler",
			Subsystem: "worker",
			Name:      "utilization_ratio",
			Help:      "Worker utilization ratio (0.0 to 1.0)",
		}, []string{"worker_id"}),
		WorkerFailures: promauto(reg).NewCounter(prometheus.CounterOpts{
			Namespace: "scheduler",
			Subsystem: "worker",
			Name:      "failures_total",
			Help:      "Total number of worker failures detected",
		}),
		WorkerActiveGauge: promauto(reg).NewGaugeVec(prometheus.GaugeOpts{
			Namespace: "scheduler",
			Subsystem: "worker",
			Name:      "active_jobs",
			Help:      "Number of active jobs per worker",
		}, []string{"worker_id"}),
		SchedulerLeader: promauto(reg).NewGauge(prometheus.GaugeOpts{
			Namespace: "scheduler",
			Name:      "is_leader",
			Help:      "1 if this scheduler instance is the current leader",
		}),
		SchedulerFailovers: promauto(reg).NewCounter(prometheus.CounterOpts{
			Namespace: "scheduler",
			Name:      "failovers_total",
			Help:      "Total number of scheduler failovers",
		}),
		SchedulerElectionsWon: promauto(reg).NewCounter(prometheus.CounterOpts{
			Namespace: "scheduler",
			Name:      "elections_won_total",
			Help:      "Total number of elections won by this scheduler",
		}),
		DLQSize: promauto(reg).NewGauge(prometheus.GaugeOpts{
			Namespace: "scheduler",
			Subsystem: "dlq",
			Name:      "size",
			Help:      "Current number of jobs in dead letter queue",
		}),
		PostgresQueryDuration: promauto(reg).NewHistogramVec(prometheus.HistogramOpts{
			Namespace: "scheduler",
			Subsystem: "postgres",
			Name:      "query_duration_seconds",
			Help:      "PostgreSQL query duration in seconds",
			Buckets:   []float64{0.001, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1},
		}, []string{"operation"}),
		RedisCommandDuration: promauto(reg).NewHistogramVec(prometheus.HistogramOpts{
			Namespace: "scheduler",
			Subsystem: "redis",
			Name:      "command_duration_seconds",
			Help:      "Redis command duration in seconds",
			Buckets:   []float64{0.0005, 0.001, 0.002, 0.005, 0.01, 0.025, 0.05, 0.1},
		}, []string{"operation"}),
	}

	return m
}

func promauto(reg prometheus.Registerer) prometheusauto {
	return prometheusauto{reg: reg}
}

type prometheusauto struct {
	reg prometheus.Registerer
}

func (p prometheusauto) NewCounter(opts prometheus.CounterOpts) prometheus.Counter {
	c := prometheus.NewCounter(opts)
	p.reg.MustRegister(c)
	return c
}

func (p prometheusauto) NewGauge(opts prometheus.GaugeOpts) prometheus.Gauge {
	g := prometheus.NewGauge(opts)
	p.reg.MustRegister(g)
	return g
}

func (p prometheusauto) NewGaugeVec(opts prometheus.GaugeOpts, labels []string) *prometheus.GaugeVec {
	gv := prometheus.NewGaugeVec(opts, labels)
	p.reg.MustRegister(gv)
	return gv
}

func (p prometheusauto) NewCounterVec(opts prometheus.CounterOpts, labels []string) *prometheus.CounterVec {
	cv := prometheus.NewCounterVec(opts, labels)
	p.reg.MustRegister(cv)
	return cv
}

func (p prometheusauto) NewHistogramVec(opts prometheus.HistogramOpts, labels []string) *prometheus.HistogramVec {
	hv := prometheus.NewHistogramVec(opts, labels)
	p.reg.MustRegister(hv)
	return hv
}

// ============================================================================
// Metrics HTTP Server
// ============================================================================

func StartMetricsServer(ctx context.Context, port int, logger *zap.Logger) *http.Server {
	mux := http.NewServeMux()
	mux.Handle("/metrics", promhttp.Handler())

	server := &http.Server{
		Addr:    fmt.Sprintf(":%d", port),
		Handler: mux,
	}

	go func() {
		<-ctx.Done()
		server.Close()
	}()

	go func() {
		logger.Info("metrics server starting", zap.Int("port", port))
		if err := server.ListenAndServe(); err != http.ErrServerClosed {
			logger.Error("metrics server error", zap.Error(err))
		}
	}()

	return server
}

// ============================================================================
// OpenTelemetry Tracing
// ============================================================================

func InitTracing(ctx context.Context, serviceName, tracingURL string, enabled bool) (func(), error) {
	if !enabled {
		return func() {}, nil
	}

	// Prometheus exporter for metrics
	// In production, you'd also add OTLP exporter for traces
	exporter, err := prometheus.New()
	if err != nil {
		return func() {}, fmt.Errorf("create prometheus exporter: %w", err)
	}

	provider := metric.NewMeterProvider(
		metric.WithReader(exporter),
	)
	otel.SetMeterProvider(provider)

	return func() {
		provider.Shutdown(ctx)
	}, nil
}
