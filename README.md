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

# Regenerate protobuf bindings (pins protoc-gen-go v1.36.12).
make proto

# Tear down the Compose stack and drop its volumes (required after schema changes).
make reset
```

Set `APEX_RUN_ID` on the ingest worker to pin the run identity stamped on every
produced record; when unset, a random run ID is generated per process. ClickHouse
tables are created with `CREATE TABLE IF NOT EXISTS`, so schema changes require
`make reset` (or an explicit `DROP TABLE`) before restarting the consumer.

Each container image builds a single service via the `SERVICE` build argument
(`apex-stream`, `consumer`, `ingest-worker`, or `loadgen`):

```bash
docker build --build-arg SERVICE=ingest-worker -t apex-stream/ingest-worker .
```

## Reproducible stack (Phase 2)

The full system, observability, and fault injection live in [`deploy/`](deploy/).
Every application connects to Kafka, Redis, and ClickHouse through Toxiproxy, so
baseline and chaos runs share the same network path.

```bash
make up            # build + start core stack
make observe       # print Grafana/Prometheus/Toxiproxy URLs
make bench-smoke   # short bench (~10k events)
make bench         # full bench (240k events, 2000/s)
make chaos SCENARIO=kafka-latency
make test-chaos    # recovery + no-loss assertions across scenarios
make bench-compare
make down          # stop, keep volumes
make reset         # stop + drop volumes
```

Bench summaries are written under `deploy/bench/results/`. See
[`deploy/README.md`](deploy/README.md) for the host spec, service limits,
topology, reconciliation model, and scenario list.

Design decisions and the reasoning behind the at-least-once semantics are
recorded in [docs/decisions.md](docs/decisions.md).

## Deterministic bench (Phase 3)

`cmd/loadgen` is a seeded, open-loop generator. For a fixed `seed`,
`start_time`, and flag set it emits a byte-identical record stream on every run;
the scheduler paces records against absolute deadlines (no sleep drift) and
writes the intended-vs-actual slip for every record to `schedule.jsonl`.

Scenarios live in [`bench/scenarios/`](bench/scenarios):
`baseline`, `burst`, `soak`, `redis-down`, `clickhouse-slow`, `poison`, and
`broker-failover`. Run one end to end:

```bash
make bench3 ARGS=baseline      # or: scripts/bench.sh burst
make benchcmp ARGS="a/manifest.json b/manifest.json"
```

Each run writes `bench/results/<timestamp>-<scenario>/` with:

- `manifest.json` — seed, git SHA, runtime, image digests, compose/scenario
  hashes, produced/sent/failed counts, per-second throughput, p50/p95/p99
  latency, peak lag, ClickHouse reconciliation, and duplicate rate.
- `schedule.jsonl` — one intended-vs-actual scheduling slip per record.
- `scenario.json` — the resolved flags, for replay.
- `summary.md` — human-readable report.

`benchcmp` prints throughput, p99, peak lag, and duplicate rate side by side.
Reconciliation counts `uniqExact(run_id, seq)` over records ingested during the
run and compares it to the loadgen's produced count, so replays that collapse
in `ReplacingMergeTree` are not counted as loss.

`--duration` and `--count` are mutually exclusive; exactly one is required.
`--rate` means different things per shape:

| shape | `--rate` semantics |
|---|---|
| `steady` | constant records/s |
| `ramp` | end (peak) records/s; ramps linearly from 20% of `rate`, so the window average is ~60% of `rate` |
| `burst` | average records/s; each second's records are packed into the first 250ms (instantaneous ~4× `rate`), then idle |

`warmup` pre-rolls at steady spacing before the anchor and is excluded from the
measured throughput window. With `ramp`, `--count` sets the total peak-scheduled
records and the window stretches to `count / (0.6 × rate)`.

## Failure injection (Phase 4)

Failure scenarios are data, not ad-hoc shell. Each YAML timeline under
[`deploy/chaos/timelines/`](deploy/chaos/timelines) declares the deterministic
load, the Toxiproxy actions with relative offsets, the recovery deadlines, and
the invariants to assert:

```yaml
timeline:
  - at: 15s
    action: disable
    proxy: redis
    for: 30s          # auto-restore; explicit enable events also work
```

The chaos-tagged Go suite drives the Compose stack, applies the timeline while
load is running, heals the proxies, waits for lag to drain, and reconciles Kafka
offsets against `uniqExact(run_id, seq)` in ClickHouse:

```bash
make test-failure                                      # all five scenarios
APEX_CHAOS_SCENARIOS=redis-down,poison make test-failure
```

Scenarios: `redis-down`, `clickhouse-slow`, `clickhouse-down`, `poison`, and
`broker-failover`. The last one runs on the standalone three-broker KRaft
topology in [`deploy/failover/`](deploy/failover) and kills the controller
leader. The gate is reconciliation: any `loss > 0` or a lag that misses its
deadline fails the run. The suite is excluded from PR CI by the `chaos` build
tag; `make check` still vets it so it cannot rot. Artifacts land in
`deploy/chaos/results/<timestamp>-<scenario>/` (`result.json`, resolved
scenario/timeline, and service logs).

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

Offsets are committed only after a batch lands in every sink, so a crash between the write and the commit replays that batch. There is no Kafka transaction or cross-store distributed commit across Kafka, Redis, and ClickHouse, so the system is at-least-once, not exactly-once. Redis absorbs replays well — each write is an idempotent upsert of the latest trade per symbol. ClickHouse identifies events by `(symbol, timestamp, run_id, seq)` and uses `ReplacingMergeTree(ingested_at)`, so an exact replay collapses onto the same key instead of appending a duplicate. Reconciliation counts identities with `uniqExact(run_id, seq)`, never physical rows, because merging is asynchronous. True exactly-once would need end-to-end transactions — more machinery than the throughput target justifies.

### Offset commit strategy

Auto-commit is disabled (`DisableAutoCommit`). Each poll batch is written to Redis and ClickHouse, and offsets are committed with `CommitRecords` only once every sink has succeeded. If any sink fails, the consumer returns an error without committing, so the batch is redelivered. Records that fail protobuf decoding are logged, counted, and included in the commit so a poison pill cannot wedge a partition — they are skipped, not retried forever.

### Redis-down behavior

Redis and ClickHouse are written concurrently and their errors are joined: a Redis failure fails the whole batch, nothing is committed, and the batch is replayed. In practice a Redis outage stops the consumer — the process exits and its supervisor restarts it — rather than silently dropping state. Because ClickHouse may already have accepted the batch before Redis failed, the replay re-inserts the same `(symbol, timestamp, run_id, seq)` rows, which `ReplacingMergeTree` collapses instead of duplicating. The pipeline chooses "stall and replay" over "drop and continue."

### Backpressure

The consumer handles one fetched batch at a time and does not poll again until dispatch and commit complete. Slow sinks therefore push back directly onto Kafka: offsets stop advancing, the consumer group's lag grows, and the broker retains the unread data. There is no unbounded in-memory queue, so a slow or unavailable store degrades throughput instead of exhausting memory. The cost is that a single slow sink throttles the whole consumer group.

### Consumer lag monitoring

Every service exposes `/metrics` and `/healthz` on `APEX_METRICS_ADDR` (default `:9090`). The consumer samples true group lag directly from the broker every 5 seconds and exports it as gauges:

- `apex_consumer_lag_records{group,topic,partition}` — log-end offset minus committed offset per partition.
- `apex_consumer_lag_max_records{group,topic}` — the largest partition lag for the topic.
- `apex_consumer_inflight_records{group,topic}` — records polled but not yet committed.

Latency and backpressure are measured with `apex_consumer_e2e_latency_seconds{topic}` (derived from the producer's `x-produced-at-ns` header), `apex_consumer_write_duration_seconds{writer}` per sink dispatch, and `apex_ingest_publish_duration_seconds{source,topic}`. These are exported alongside `apex_consumer_records_total{topic}`, `apex_consumer_records_committed_total{group}`, and per-stage `apex_consumer_errors_total{stage}`. Alert on sustained lag growth, rising end-to-end latency, and `errors_total{stage="write"|"commit"}` as the early signals of the failure modes above.
