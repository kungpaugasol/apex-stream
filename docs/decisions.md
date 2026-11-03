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
so replays are harmless there. ClickHouse is an append-only `MergeTree` table,
so replays can produce duplicate rows and readers must deduplicate or tolerate
them. Exactly-once would require end-to-end transactions or an idempotent write
key; that cost was rejected for this throughput target.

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

**Decision.** Export polled and committed counters plus per-stage error counters
(`apex_consumer_records_total`, `apex_consumer_records_committed_total`,
`apex_consumer_errors_total`).

**Consequences.** Drift between polled and committed records approximates
in-flight work, but true lag is the broker's log-end offset minus the committed
offset. Scrape that from a Kafka exporter or add a dedicated gauge, and alert on
sustained lag growth and on write/commit failures.

## Testing and CI

**Decision.** Unit-test each component in isolation. Use Testcontainers to run
Kafka, Redis, and ClickHouse together for the end-to-end test, and run
formatting, vet, race tests, and lint in GitHub Actions on every push and pull
request.

**Consequences.** The e2e test needs a running Docker daemon and is kept in a
separate `tests/` package and a dedicated `test-e2e` Make target so the fast
unit suite stays hermetic.
