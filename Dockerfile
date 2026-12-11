# syntax=docker/dockerfile:1.7

# Pinned build/runtime images. Override with --build-arg when needed.
ARG GO_VERSION=1.27
ARG RUNTIME_IMAGE=gcr.io/distroless/static-debian12:nonroot

# --- Build stage ---------------------------------------------------------
FROM golang:${GO_VERSION}-alpine AS build

WORKDIR /src

# Static binary: no libc dependency at runtime.
ENV CGO_ENABLED=0 \
    GOOS=linux \
    GOFLAGS=-buildvcs=false

# Download modules first so this layer stays cached across source changes.
COPY go.mod go.sum ./
RUN --mount=type=cache,target=/go/pkg/mod go mod download

COPY . .

# Which service to build: apex-stream | consumer | ingest-worker | loadgen | poison.
# Each image contains exactly one binary to keep the runtime image slim.
ARG SERVICE=consumer
RUN --mount=type=cache,target=/go/pkg/mod \
    --mount=type=cache,target=/root/.cache/go-build \
    test -d "./cmd/${SERVICE}" && \
    go build -trimpath -ldflags="-s -w" -o /out/app "./cmd/${SERVICE}" && \
    go build -trimpath -ldflags="-s -w" -o /out/healthcheck ./cmd/healthcheck

# --- Runtime stage -------------------------------------------------------
FROM ${RUNTIME_IMAGE} AS runtime

WORKDIR /app

# Single, predictable binary path for every service image.
COPY --from=build /out/app /app/app
# Static HTTP health probe shared by every image. The runtime is distroless, so
# Compose healthchecks need a real binary rather than a shell or curl.
COPY --from=build /out/healthcheck /app/healthcheck

# Runtime configuration. Defaults mirror internal/config/config.go; override
# any value at `docker run`/orchestrator time. Never bake secrets into layers.
ENV APEX_HOST=0.0.0.0 \
    APEX_PORT=8080 \
    APEX_READ_TIMEOUT=5s \
    APEX_WRITE_TIMEOUT=10s \
    APEX_SHUTDOWN_TIMEOUT=15s \
    APEX_METRICS_ADDR=:9090 \
    APEX_LOG_LEVEL=info \
    APEX_LOG_FORMAT=json \
    APEX_KAFKA_BROKERS=localhost:9092 \
    APEX_KAFKA_TOPIC=market-data.trades \
    APEX_KAFKA_GROUP=apex-consumer \
    APEX_RUN_ID= \
    APEX_FEED_NETWORK=tcp \
    APEX_FEED_ADDR= \
    APEX_INGEST_BATCH_SIZE=100 \
    APEX_INGEST_FLUSH_INTERVAL=1s \
    APEX_REDIS_ADDR=localhost:6379 \
    APEX_REDIS_PASSWORD= \
    APEX_REDIS_DB=0 \
    APEX_REDIS_KEY_PREFIX=apex: \
    APEX_CLICKHOUSE_DSN=clickhouse://localhost:9000 \
    APEX_CLICKHOUSE_TABLE=trades \
    APEX_CLICKHOUSE_MAX_OPEN_CONNS=8 \
    APEX_CLICKHOUSE_MAX_IDLE_CONNS=4 \
    APEX_CLICKHOUSE_CONN_MAX_LIFETIME=1h \
    APEX_CLICKHOUSE_DIAL_TIMEOUT=5s

# apex-stream serves HTTP here; harmless for the worker/consumer images.
EXPOSE 8080
# Prometheus scrape endpoint exposed by every service image.
EXPOSE 9090

USER nonroot:nonroot
ENTRYPOINT ["/app/app"]
