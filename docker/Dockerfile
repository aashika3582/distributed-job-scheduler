FROM golang:1.22-alpine AS builder

WORKDIR /app

RUN apk add --no-cache git

COPY go.mod go.sum ./
RUN go mod download

COPY . .

# Build API server
RUN CGO_ENABLED=0 GOOS=linux go build -ldflags="-s -w" -o /api ./cmd/api
# Build Scheduler
RUN CGO_ENABLED=0 GOOS=linux go build -ldflags="-s -w" -o /scheduler ./cmd/scheduler
# Build Worker
RUN CGO_ENABLED=0 GOOS=linux go build -ldflags="-s -w" -o /worker ./cmd/worker

# ============================================================================
# API target
# ============================================================================
FROM alpine:3.19 AS api

RUN apk add --no-cache ca-certificates tzdata
WORKDIR /
COPY --from=builder /api /api
EXPOSE 8080 9091
ENTRYPOINT ["/api"]

# ============================================================================
# Scheduler target
# ============================================================================
FROM alpine:3.19 AS scheduler

RUN apk add --no-cache ca-certificates tzdata
WORKDIR /
COPY --from=builder /scheduler /scheduler
ENTRYPOINT ["/scheduler"]

# ============================================================================
# Worker target
# ============================================================================
FROM alpine:3.19 AS worker

RUN apk add --no-cache ca-certificates tzdata
WORKDIR /
COPY --from=builder /worker /worker
ENTRYPOINT ["/worker"]
