# High-Throughput Market Data Pipeline

A market data pipeline written in Go. It ingests feeds through Kafka, validates events and tracks state in Redis, and stores results in ClickHouse for time-series analytics. Ingestion, processing, and storage are decoupled so each can scale independently.

This is the streaming counterpart to [market-data-pipeline](https://github.com/kungpaugasol/market-data-pipeline): same pipeline, batch vs. streaming — what changes and what doesn't.

## Architecture

```mermaid
flowchart LR
    A[Market feeds] --> B[Kafka]
    B --> C[Go workers]
    C <--> D[(Redis)]
    C --> E[(ClickHouse)]
```

- **Ingestion:** Kafka topics carry the raw feeds. Workers join a consumer group, so partitions are processed in parallel.
- **Processing:** Go workers consume the raw streams, apply validation rules, and manage state in Redis.
- **Storage:** ClickHouse, a columnar database suited to time-series analytical queries and real-time reporting.
- **Environment:** The full stack is containerized and orchestrated with Docker Compose.

## Tech Stack

| Component | Technology |
|---|---|
| Language | Go |
| Messaging | Apache Kafka |
| State | Redis |
| Analytics store | ClickHouse |
| Containers | Docker, Docker Compose |
| Testing | Testcontainers |
| CI/CD | GitHub Actions |

## Getting started

Go 1.27+ is required. The end-to-end suite also needs a running Docker daemon.

```bash
# Build every service binary.
go build ./...

# Format, vet, and run the hermetic unit tests.
make check

# Run the Testcontainers end-to-end suite.
make test-e2e
```

Each container image builds a single service via the `SERVICE` build argument
(`apex-stream`, `consumer`, or `ingest-worker`):

```bash
docker build --build-arg SERVICE=ingest-worker -t apex-stream/ingest-worker .
```

Design decisions and the reasoning behind the at-least-once semantics are
recorded in [docs/decisions.md](docs/decisions.md).

## Testing

Integration tests use Testcontainers to start Kafka, Redis, and ClickHouse in an isolated environment, seed mock events, and verify the message path end to end. Containers are removed when the run finishes.

```bash
go test -v ./tests/...
```

Docker must be running locally.

## CI/CD

GitHub Actions runs the test suite on changes, with release protection on the main branch.

## Trade-offs & Failure Modes

The pipeline deliberately favors a simple, replayable **at-least-once** design over an exactly-once one. The choices below are where that shows up.

### At-least-once vs. exactly-once

Offsets are committed only after a batch lands in every sink, so a crash between the write and the commit replays that batch. There is no Kafka transaction or cross-store distributed commit across Kafka, Redis, and ClickHouse, so the system is at-least-once, not exactly-once. Redis absorbs replays well — each write is an idempotent upsert of the latest trade per symbol. ClickHouse is an append-only `MergeTree` log, so a replay can append a duplicate row; reads must deduplicate or tolerate that. True exactly-once would need end-to-end transactions or an idempotent write key in ClickHouse — more machinery than the throughput target justifies.

### Offset commit strategy

Auto-commit is disabled (`DisableAutoCommit`). Each poll batch is written to Redis and ClickHouse, and offsets are committed with `CommitRecords` only once every sink has succeeded. If any sink fails, the consumer returns an error without committing, so the batch is redelivered. Records that fail protobuf decoding are logged, counted, and included in the commit so a poison pill cannot wedge a partition — they are skipped, not retried forever.

### Redis-down behavior

Redis and ClickHouse are written concurrently and their errors are joined: a Redis failure fails the whole batch, nothing is committed, and the batch is replayed. In practice a Redis outage stops the consumer — the process exits and its supervisor restarts it — rather than silently dropping state. Because ClickHouse may already have accepted the batch before Redis failed, the replay can double-write into ClickHouse. The pipeline chooses "stall and replay" over "drop and continue."

### Backpressure

The consumer handles one fetched batch at a time and does not poll again until dispatch and commit complete. Slow sinks therefore push back directly onto Kafka: offsets stop advancing, the consumer group's lag grows, and the broker retains the unread data. There is no unbounded in-memory queue, so a slow or unavailable store degrades throughput instead of exhausting memory. The cost is that a single slow sink throttles the whole consumer group.

### Consumer lag monitoring

`apex_consumer_records_total{topic}` and `apex_consumer_records_committed_total{group}` are exported alongside per-stage `apex_consumer_errors_total{stage}`, so polled-versus-committed drift and write/commit/decode failures are visible in Prometheus. These counters approximate health but are not true lag: end-to-end lag is the broker's log-end offset minus the group's committed offset, which should be scraped from a Kafka exporter or added as a dedicated gauge. Alert on sustained lag growth and on `errors_total{stage="write"|"commit"}` as the early signals of the failure modes above.
