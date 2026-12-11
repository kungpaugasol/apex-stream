# Apex Stream runbook

On-call entry point for the pipeline. The dashboard is `Apex Stream — Pipeline
Health` (provisioned from `deploy/grafana/dashboards/apex.json`). Alerts are
provisioned from `deploy/grafana/provisioning/alerting/apex-alerts.yml`:

| Alert | Meaning |
|---|---|
| `Lag growing for 5m` | max lag is higher than it was five minutes earlier |
| `Sustained consumer or ingest errors` | combined error rate > 0.05/s for 5m |
| `Consumer target is down` | `up{job="consumer"} == 0` or the target disappeared |
| `Producing but not committing` | ingest rate > 0 while committed rate is 0 for 2m |

Quick loop:

```bash
make observe                 # endpoints
make up                      # start the core stack
docker compose -f deploy/compose.yaml --profile bench ps
curl -s localhost:9090/api/v1/query --data-urlencode 'query=max(apex_consumer_lag_max_records)'
```

The correctness gate is always reconciliation (`produced` vs
`uniqExact(run_id, seq)`), not a dashboard line. Never "fix" a bad number by
editing artifacts.

## Lag spike

**Symptom.** `Lag growing for 5m` fires; the per-partition panel shows one or
more partitions climbing; p99 rises before throughput visibly drops.

**Confirm.**

- `Max lag` panel and `Per-partition consumer lag`: is it one hot partition or
  all partitions?
- `Sink write latency p99 by writer`: Redis or ClickHouse?
- `Errors by stage`: `write`/`commit` errors, or only `decode`?
- Is ingest still much faster than consume rate? That is genuine backpressure.

**Mitigate.** Do not raise consumer parallelism blindly; the consumer handles
one batch at a time and a slow sink is the usual cause. If a single partition
is hot, check the key distribution. If a sink is slow, follow
[`#clickhouse-or-redis-slow`](#clickhouse-or-redis-slow). If the consumer is
restarting, follow [`#redis-down`](#redis-down) or the restart panel.

**Verify.** Lag returns to zero and stays there; `in_flight` settles near the
batch size; p99 returns to baseline. A lag that drains only after load ends is
normal for a finite bench, but not for a continuous feed.

## Redis down

**Symptom.** `Consumer target is down`, `Producing but not committing`, or
`Sustained consumer or ingest errors`; `*redis.Writer` write latency disappears
and `errors_total{stage="write"}` rises. The consumer exits and its supervisor
restarts it.

**Confirm.**

```bash
docker compose -f deploy/compose.yaml ps redis consumer
docker compose -f deploy/compose.yaml logs --tail=100 consumer
docker compose -f deploy/compose.yaml exec -T toxiproxy \
  curl -s localhost:8474/proxies/redis
```

Redis and ClickHouse are written concurrently. A Redis failure fails the whole
batch, nothing is committed, and the batch is replayed. ClickHouse may already
have accepted it; `ReplacingMergeTree` collapses the replay on
`(symbol, timestamp, run_id, seq)`.

**Mitigate.** Restore Redis first, then let the consumer restart. Do not
disable Redis writes or "continue with ClickHouse only" to keep offsets moving:
that changes the consistency contract and loses the latest-trade state.

```bash
make chaos SCENARIO=redis-down APEX_BENCH_MODE=smoke   # reproduce
docker compose -f deploy/compose.yaml up -d --force-recreate redis
docker compose -f deploy/compose.yaml up -d --force-recreate consumer
```

**Verify.** `make bench-compare` / the invariant checker shows `loss == 0`,
lag drains, and duplicate rate is bounded by the replay window. A nonzero
duplicate rate immediately after recovery is expected until merges run.

## ClickHouse or Redis slow

**Symptom.** `Sink write latency p99 by writer` climbs; lag grows across all
partitions; `in_flight` grows; ingest rate may stay flat while consume rate
falls. With ClickHouse down, `errors_total{stage="write"}` rises and the
consumer restarts.

**Confirm.**

- Which writer label is slow: `*redis.Writer` or `*clickhouse.Writer`?
- `clickhouse-slow` chaos uses +300ms ±50ms and a 1 MB/s ceiling. Check the
  Toxiproxy proxy and the ClickHouse logs.
- Look for merge pressure or disk saturation on the ClickHouse host.

**Mitigate.** Protect the commit contract: a slow sink should cause lag, not
dropped records. Do not increase client concurrency until the store itself is
healthy. For ClickHouse, check disk, merges, and insert errors; for Redis,
check memory and eviction. The consumer is intentionally pull-one-batch, so
throttling is the designed backpressure response.

```bash
make chaos SCENARIO=clickhouse-slow APEX_BENCH_MODE=smoke
docker compose -f deploy/compose.yaml logs --tail=200 clickhouse
docker compose -f deploy/compose.yaml logs --tail=200 consumer
```

**Verify.** Write p99 returns to baseline, lag drains, reconciliation is zero.
If the consumer restarted, confirm the restart was a clean replay, not data
loss.

## Broker failover

**Symptom.** In the three-broker topology, a controller kill produces producer
retries, under-replicated partitions, a lag spike, and possibly a consumer
rebalance. Single-broker compose is not a failover environment.

**Confirm.**

```bash
docker compose -f deploy/failover/compose.yaml ps
docker compose -f deploy/failover/compose.yaml logs --tail=100 kafka1 kafka2 kafka3
```

Check `kafka_topic_partition_under_replicated_partition` and producer errors
before the kill. The Phase 4 `broker-failover` scenario kills the KRaft
controller leader for a bounded window; the gate is zero loss and a lag drain
inside the scenario deadline.

**Mitigate.** Let the election complete; do not restart the surviving brokers
during the election. If the producer is still retrying after the deadline, check
`min.insync.replicas` and the replication factor (3 / min ISR 2). The failover
topology shares host ports with the single-broker stack, so run one topology at
a time.

```bash
make test-failure APEX_CHAOS_SCENARIOS=broker-failover   # full gate
```

**Verify.** Under-replication returns to zero, lag drains, `loss == 0`, and the
restart counters reflect only the expected process restarts.

## Poison pill

**Symptom.** `errors_total{stage="decode"}` rises. That is expected and bounded
during a poison test; it is only an incident if it is sustained outside a known
injection or if `record_committed`/lag drain fails.

**Confirm.** A poison record is an intentionally invalid protobuf. The consumer
must log `dropping undecodable record`, count a `decode` error, include the
offset in the commit, and keep consuming. Poison records are deliberately not
written to ClickHouse, so reconciliation subtracts them from the Kafka delta.

```bash
make test-failure APEX_CHAOS_SCENARIOS=poison
# or reproduce with the bench harness:
make bench3 ARGS=poison
```

**Mitigate.** Do not raise a decode error into an infinite retry. A poison pill
must be committed-and-skipped or the partition wedges forever. If a malformed
producer is the source, fix the producer; if it is a single corrupt record,
confirm the offset was committed.

**Verify.** Decode errors are at least the injected count, lag drains, valid
records reconcile to zero loss, and the partition does not stall. The dashboard
`Errors by stage` panel should show a bounded decode bump, not a permanent
plateau.

## Replay and dedup

**Symptom.** After a consumer restart, Redis outage, or ClickHouse timeout, the
duplicate rate rises and ClickHouse physical rows exceed distinct identities
until merges run.

**Confirm.** This is at-least-once working as designed: offsets are committed
only after every sink succeeds, so a crash replays the last uncommitted batch.
The identity key is `(symbol, timestamp, run_id, seq)`; the table is
`ReplacingMergeTree(ingested_at)`.

```sql
-- Correctness: distinct identities, not physical rows.
SELECT uniqExact(run_id, seq) FROM trades;

-- Replay pressure: rows are allowed to exceed identities until merges finish.
SELECT count(), uniqExact(run_id, seq) FROM trades;
```

**Mitigate.** Do not delete rows to make the graph look better. Let background
merges collapse the replay, or force a merge during a maintenance window if the
disk pressure is real. If duplicates exceed the scenario bound
(`duplicates_max_ratio`), treat it as a correctness regression: the replay
window is larger than the outage explains, or `run_id`/`seq` are not stable.

**Verify.** Reconciliation delta is zero, duplicate rate falls back toward zero
after merges, and the next run starts from clean volumes (`make reset` or
`APEX_BENCH_RESET=1`). `docs/benchmarks/` is the comparison target for the next
baseline.
