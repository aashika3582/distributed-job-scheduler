# Distributed Task Scheduler

A production-grade distributed task scheduler and asynchronous job queue built from scratch in Go. Designed to demonstrate genuine systems engineering involving concurrency, distributed coordination, fault tolerance, scheduling, retries, idempotency, persistence, failure recovery, observability, and horizontal scalability.

## Architecture

```
                         ┌─────────────────────────────────────────┐
                         │              API Gateway                 │
                         │  REST: POST /jobs, GET /jobs/{id}, ...  │
                         │  Rate limiting, Auth, Validation        │
                         └──────────────┬──────────────────────────┘
                                        │
                         ┌──────────────▼──────────────────────────┐
                         │            PostgreSQL                    │
                         │  jobs, workers, executions, dlq,        │
                         │  scheduler_leases, audit_log             │
                         └──────┬───────────────────┬──────────────┘
                                │                   │
                 ┌──────────────▼──────┐  ┌────────▼──────────────┐
                 │     Redis Queue      │  │  Scheduler (Leader)   │
                 │  LIST (FIFO)         │  │  - Job scheduling     │
                 │  ZSET (priority)     │  │  - Leader election    │
                 │  ZSET (delayed)      │  │  - Lease management   │
                 │  Lock (distributed)  │  │  - Failure detection  │
                 └──────────────────────┘  └────────┬─────────────┘
                                                    │ gRPC
                                    ┌───────────────┼───────────────┐
                                    │               │               │
                              ┌─────▼─────┐  ┌──────▼─────┐  ┌─────▼─────┐
                              │  Worker 1  │  │  Worker 2  │  │  Worker N  │
                              │  Pool: 10  │  │  Pool: 10  │  │  Pool: 10  │
                              └───────────┘  └────────────┘  └───────────┘

Observability: Prometheus + Grafana + OpenTelemetry
```

## Key Features

- **Job lifecycle management**: pending → queued → scheduled → assigned → running → completed/failed/DLQ
- **Priority scheduling**: 10 priority levels with sorted queue processing
- **Delayed/scheduled jobs**: ZSET-based delayed execution with automatic promotion
- **Idempotency**: Deduplication via idempotency keys at submission
- **At-least-once delivery**: Lease-based task assignment with automatic reclaim
- **Exponential backoff + full jitter**: Prevents thundering herd on retries
- **Dead Letter Queue**: Automatic DLQ routing after max retries with requeue support
- **Leader election**: PostgreSQL-based with ACID transactions (no split-brain)
- **Failure detection**: Heartbeat protocol with lease expiration
- **Graceful shutdown**: Drains in-flight jobs before exit
- **Horizontal scaling**: Stateless workers, multiple schedulers
- **Full observability**: 20+ Prometheus metrics, Grafana dashboards
- **Security**: API keys, rate limiting, payload validation, mTLS support

## Quick Start

### Prerequisites

- Go 1.22+
- Docker & Docker Compose
- PostgreSQL 16+ (or use Docker)
- Redis 7+ (or use Docker)

### Docker Compose (recommended)

```bash
make docker-up
```

This starts: PostgreSQL, Redis, API server, Scheduler, 2 Workers, Prometheus, Grafana.

### Local Development

```bash
# Start dependencies
docker-compose up -d postgres redis

# Run API server
make run-api

# Run scheduler (in another terminal)
make run-scheduler

# Run worker (in another terminal)
make run-worker
```

### Submit a job

```bash
curl -X POST http://localhost:8080/jobs \
  -H "Content-Type: application/json" \
  -d '{
    "idempotency_key": "my-unique-key-123",
    "payload": {"action": "process", "data": "hello world"},
    "queue": "default",
    "priority": 5,
    "max_retries": 3
  }'
```

### Check job status

```bash
curl http://localhost:8080/jobs/{job-id}
```

## API Reference

| Method | Endpoint | Description |
|--------|----------|-------------|
| `POST` | `/jobs` | Submit a new job |
| `GET` | `/jobs` | List jobs (filter by status, queue) |
| `GET` | `/jobs/{id}` | Get job details and execution history |
| `DELETE` | `/jobs/{id}` | Cancel a job |
| `GET` | `/queues` | Queue statistics |
| `GET` | `/workers` | List active workers |
| `GET` | `/dlq` | Dead letter queue |
| `POST` | `/dlq/{id}/requeue` | Requeue a DLQ job |
| `GET` | `/health` | Health check |
| `GET` | `/metrics` | Prometheus metrics |

## Project Structure

```
distributed-scheduler/
├── cmd/
│   ├── api/                    # API server entrypoint
│   ├── scheduler/              # Scheduler entrypoint
│   └── worker/                 # Worker entrypoint
├── internal/
│   ├── api/
│   │   ├── handlers/           # REST endpoint handlers
│   │   └── middleware/          # HTTP middleware chain
│   ├── scheduler/              # Core scheduling logic + worker pool
│   ├── worker/                 # Worker execution model (goroutines/channels)
│   ├── queue/                  # Queue abstractions
│   ├── storage/
│   │   ├── postgres/           # PostgreSQL store (source of truth)
│   │   └── redis/              # Redis store (queues, locks, caches)
│   ├── heartbeat/              # Failure detection
│   ├── retry/                  # Exponential backoff + jitter
│   ├── election/               # Leader election
│   ├── observability/          # Prometheus metrics, OpenTelemetry
│   ├── security/               # Auth, rate limiting, validation
│   ├── model/                  # Domain models + state machine
│   └── config/                 # Configuration management
├── proto/
│   └── taskqueue/v1/           # gRPC definitions
├── migrations/                 # PostgreSQL migrations
├── deployments/
│   ├── prometheus/             # Prometheus configuration
│   └── grafana/                # Grafana dashboards + provisioning
├── tests/
│   ├── integration/            # API integration tests
│   ├── e2e/                    # End-to-end tests
│   └── load/                   # k6 load tests
├── docker/
│   └── Dockerfile              # Multi-stage build
├── configs/                    # Default configuration
├── docker-compose.yml          # Full stack orchestration
├── Makefile                    # Build, test, deploy commands
└── README.md
```

## Testing

```bash
# Unit tests
make test-unit

# Integration tests (requires running PostgreSQL + Redis)
make test-integration

# All tests with race detection
make test

# Coverage report
make test-coverage

# Load tests (requires k6)
make load-test
```

## Configuration

Configuration is via environment variables or JSON file. See `configs/default.json` for all options.

Key environment variables:

| Variable | Default | Description |
|----------|---------|-------------|
| `HTTP_PORT` | `8080` | API server port |
| `POSTGRES_HOST` | `localhost` | PostgreSQL host |
| `REDIS_ADDR` | `localhost:6379` | Redis address |
| `SCHEDULER_ID` | `scheduler-1` | Unique scheduler identifier |
| `WORKER_CONCURRENCY` | `10` | Worker goroutine pool size |
| `SCHEDULER_LEASE_DURATION` | `15s` | Job lease duration |
| `SCHEDULER_POLL_INTERVAL` | `200ms` | Job polling frequency |

## Observability

- **Metrics**: `http://localhost:9091/metrics` (Prometheus format)
- **Grafana**: `http://localhost:3000` (admin/admin)
- **Prometheus**: `http://localhost:9090`

Key metrics:
- `scheduler_tasks_submitted_total` - Tasks submitted
- `scheduler_tasks_completed_total` - Tasks completed
- `scheduler_tasks_failed_total` - Tasks failed
- `scheduler_queue_depth` - Queue depth per queue
- `scheduler_worker_utilization_ratio` - Worker utilization
- `scheduler_is_leader` - Scheduler leadership status
- `scheduler_dlq_size` - Dead letter queue size

## Design Decisions

### PostgreSQL over Redis for leader election
PostgreSQL provides ACID transactions that guarantee atomic compare-and-swap without external locking libraries. Redis locks can suffer from clock-drift issues and are lost on server restart.

### SELECT FOR UPDATE SKIP LOCKED for job assignment
Prevents two schedulers from assigning the same job concurrently. The second scheduler gets no rows and skips silently.

### Full jitter over equal jitter
Full jitter maximally decorrelates retry storms. When N workers fail simultaneously, full jitter spreads retries evenly across the window.

### At-least-once over exactly-once
True exactly-once delivery is impossible in distributed systems without two-phase commit. We implement at-least-once with application-level idempotency keys.

## License

MIT
