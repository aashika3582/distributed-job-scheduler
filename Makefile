.PHONY: build run-api run-scheduler run-worker test lint docker-up docker-down migrate

# ============================================================================
# Build
# ============================================================================

build:
	go build -o bin/api.exe ./cmd/api
	go build -o bin/scheduler.exe ./cmd/scheduler
	go build -o bin/worker.exe ./cmd/worker

# ============================================================================
# Run (local development)
# ============================================================================

run-api:
	go run ./cmd/api

run-scheduler:
	go run ./cmd/scheduler

run-worker:
	go run ./cmd/worker

# ============================================================================
# Docker
# ============================================================================

docker-up:
	docker-compose up -d --build

docker-down:
	docker-compose down -v

docker-logs:
	docker-compose logs -f

docker-ps:
	docker-compose ps

# ============================================================================
# Database
# ============================================================================

migrate-up:
	migrate -path migrations -database "postgres://scheduler:scheduler@localhost:5432/scheduler?sslmode=disable" up

migrate-down:
	migrate -path migrations -database "postgres://scheduler:scheduler@localhost:5432/scheduler?sslmode=disable" down

migrate-create:
	migrate create -ext sql -dir migrations -seq $(name)

# ============================================================================
# Testing
# ============================================================================

test:
	go test -v -race -count=1 ./...

test-unit:
	go test -v -race -count=1 -short ./internal/...

test-integration:
	go test -v -race -count=1 -tags=integration ./tests/integration/...

test-e2e:
	go test -v -race -count=1 -tags=e2e ./tests/e2e/...

test-coverage:
	go test -race -coverprofile=coverage.out -covermode=atomic ./...
	go tool cover -html=coverage.out -o coverage.html

# ============================================================================
# Linting
# ============================================================================

lint:
	golangci-lint run ./...

vet:
	go vet ./...

# ============================================================================
# Code Generation
# ============================================================================

proto:
	protoc --go_out=. --go-grpc_out=. proto/taskqueue/v1/taskqueue.proto

# ============================================================================
# Clean
# ============================================================================

clean:
	rm -rf bin/ coverage.out coverage.html

# ============================================================================
# Load Testing
# ============================================================================

load-test:
	k6 run tests/load/load_test.js

# ============================================================================
# Info
# ============================================================================

help:
	@echo "Available targets:"
	@echo "  build           - Build all binaries"
	@echo "  run-api         - Run API server locally"
	@echo "  run-scheduler   - Run scheduler locally"
	@echo "  run-worker      - Run worker locally"
	@echo "  docker-up       - Start all services with Docker"
	@echo "  docker-down     - Stop all services"
	@echo "  test            - Run all tests with race detection"
	@echo "  test-unit       - Run unit tests only"
	@echo "  test-integration - Run integration tests"
	@echo "  test-coverage   - Generate coverage report"
	@echo "  lint            - Run linter"
	@echo "  proto           - Generate protobuf code"
	@echo "  load-test       - Run load tests with k6"
