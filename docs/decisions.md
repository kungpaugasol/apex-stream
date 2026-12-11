# Design decisions

This file records the decisions behind the pipeline and the way its history is
presented. The commit history is curated into six stages so the system can be
read in the order it was built — `scaffold` → `Kafka consumer` → `Redis state`
→ `ClickHouse sink` → `Testcontainers` → `CI`. That ordering is the intended
reading order, not a claim about wall-clock time.

## Delivery semantics: at-least-once

**Context.** Trades flow feeds → Kafka → Go workers → (Redis, ClickHouse).

**Decision.** Provide at-least-once delivery. Offsets are committed only after a
batch has been accepted by every sink. There is no Kafka transaction and no
distributed two-phase commit across the three stores.

**Consequences.** A crash between a successful write and the offset commit
replays the batch. Redis is idempotent (upsert of the latest trade per symbol),
so replays are harmless there. ClickHouse identifies each event by
`(symbol, timestamp, run_id, seq)` and uses
`ReplacingMergeTree(ingested_at)`, so replaying the same Kafka record collapses
onto the same key instead of appending a duplicate. Exactly-once would require
end-to-end transactions or a synchronous idempotent write key; eventual
collapsing was enough for this throughput target.

## Event identity: run_id + seq

**Context.** At-least-once delivery replays records after a crash, and a
`MergeTree` keyed only by `(symbol, timestamp)` cannot tell a replay from a
genuine second trade at the same timestamp.

**Decision.** The ingest publisher stamps every record with a `run_id` and a
monotonically increasing `seq` (per publisher process), both in the encoded
protobuf `Trade` and in Kafka headers (`run_id`, `seq`, `x-produced-at-ns`).
The ClickHouse sort key is `(symbol, timestamp, run_id, seq)` and the table is
`ReplacingMergeTree(ingested_at)`, where `ingested_at` is the insert-time
version. An exact-event replay therefore lands on the same sort key and is
collapsed to one row.

**Consequences.** Reconciliation must count event identities, not physical
rows: `SELECT uniqExact(run_id, seq) FROM trades`. A raw `count()` can
temporarily over-count until background merges run, so it is not a valid
reconciliation signal. Setting `APEX_RUN_ID` lets operators pin identity across restarts; when
it is empty the publisher generates a random run ID per process. Because `seq`
restarts at 1 in every process, a new run must use a new `run_id`; reuse one
only when replaying the same inputs.

## Schema migration

**Context.** `EnsureSchema` issues `CREATE TABLE IF NOT EXISTS`, which never
alters an existing table.

**Decision.** Treat the schema as code that requires a clean store when it
changes. `make reset` tears down the Docker Compose stack with
`down --volumes` so ClickHouse, Kafka, and Redis start empty.

**Consequences.** Deploying this schema over an existing `trades` table leaves
the old columns and engine in place, and inserts fail against the missing
`run_id`/`seq`/`ingested_at` columns. Run `make reset` (or drop and recreate the
table explicitly) before starting the new consumer. There is no in-place
migration path yet.

## Offset commits: manual, after all sinks succeed

**Context.** Kafka's auto-commit commits on a timer regardless of write outcome.

**Decision.** Disable auto-commit (`kgo.DisableAutoCommit()`). Commit with
`CommitRecords` only after every writer returns success for the polled batch.

**Consequences.** No data is acknowledged to Kafka before it is persisted.
Failures surface as redelivery rather than loss. Records that fail protobuf
decoding are logged and included in the commit so they cannot block a partition
forever (commit-and-skip for poison pills).

## Redis-down behavior: stall and replay

**Context.** Redis and ClickHouse are independent sinks written concurrently.

**Decision.** Join writer errors; any sink failure fails the batch and prevents
the commit. Do not degrade to "write ClickHouse only" when Redis is down.

**Consequences.** A Redis outage halts the consumer and lets it restart under its
supervisor; the batch replays. This favors consistency of state over
availability and can double-write into ClickHouse during the replay window.

## Backpressure: pull one batch at a time

**Context.** Sinks can be slower than the feed.

**Decision.** Do not poll the next batch until the current batch is dispatched
and committed. Keep no unbounded in-memory buffer.

**Consequences.** Slow sinks push back onto Kafka as consumer lag instead of
memory growth. A single slow sink throttles the whole consumer group.

## Consumer lag monitoring

**Decision.** Export polled and committed counters, per-stage error counters,
and true broker lag gauges (`apex_consumer_records_total`,
`apex_consumer_records_committed_total`, `apex_consumer_errors_total`,
`apex_consumer_lag_records`, `apex_consumer_lag_max_records`,
`apex_consumer_inflight_records`). Sample replay pressure from ClickHouse as
`apex_consumer_duplicate_ratio`. Provision the dashboard and alert rules from
code so the signals on call are the ones the code exports.

**Consequences.** Drift between polled and committed records approximates
in-flight work; true lag is the broker's log-end offset minus the committed
offset, and the Kafka exporter is an independent cross-check. Lag growth,
sustained errors, a down consumer, and producing-without-committing are the
four alerting gates. The duplicate ratio is an estimate because merges can hide
physical rows; reconciliation over the whole run remains the correctness gate.

## Testing and CI

**Decision.** Unit-test each component in isolation. Use Testcontainers to run
Kafka, Redis, and ClickHouse together for the end-to-end test, and run
formatting, vet, race tests, and lint in GitHub Actions on every push and pull
request.

**Consequences.** The e2e test needs a running Docker daemon and is kept in a
separate `tests/` package and a dedicated `test-e2e` Make target so the fast
unit suite stays hermetic. A nightly `bench-smoke` workflow runs the short
baseline, Redis-down, and poison scenarios, applies the invariant checker, and
uploads the run artifacts; it is separate from PR CI on purpose.

## Failure injection: YAML timelines, reconciliation as the gate

**Context.** Phase 2 proved the stack could be driven through Toxiproxy, but the
faults were one-shot shell scenarios applied before load. A reviewer cannot tell
from that whether a fault that starts mid-run still leaves the pipeline
consistent, and shell assertions are hard to reproduce.

**Decision.** Express every failure scenario as a YAML timeline
(`deploy/chaos/timelines/`) with a deterministic load, relative `at`/`for`
offsets, explicit recovery deadlines, and named invariants. A `chaos`-tagged Go
suite drives Compose, applies the timeline while load is in flight, heals the
proxies, waits for lag to drain, and reconciles the Kafka offset delta against
`uniqExact(run_id, seq)` in ClickHouse. The gate is reconciliation: `loss > 0`
or a lag that misses its deadline fails the run. Poison records are subtracted
from the Kafka delta because they are decoded, counted, committed, and
deliberately not stored.

**Consequences.** Scenarios are reviewable data and replay from the same seed,
load, and timeline. The suite needs Docker and a full stack, so it is excluded
from PR CI by build tag; `make check` still vets the tagged code so it cannot
rot. `broker-failover` uses a separate three-broker KRaft topology with
replication factor 3 and min ISR 2, which is the only way to kill a controller
leader and still accept writes.
