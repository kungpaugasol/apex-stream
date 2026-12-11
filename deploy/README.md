# Apex Stream — reproducible stack (Phase 2)

`deploy/` is the one-command stack: Kafka (KRaft), Redis, ClickHouse, the three
service images, Toxiproxy, Prometheus, Grafana, an optional Kafka lag exporter,
and a deterministic load generator behind a `bench` profile.

## Reference host

Every limit and rate below is sized for, and was validated on:

| Resource | Value |
|---|---|
| CPU | 8 vCPU x86_64 |
| RAM | 31 GiB |
| Disk | local SSD, ~370 GiB free |
| OS | CachyOS, Linux 7.3.7 |
| Docker | 29.10 |
| Compose | 5.8 |

Compose resource limits sum to roughly 7.25 vCPU / 5.6 GiB for the always-on
stack and ~8.5 vCPU / 6.1 GiB with the bench profile, i.e. they fit the host
without swapping. If you change the loadgen rate, change the limits together;
scaling one container in isolation makes run-to-run comparisons meaningless.

## Services

| Service | Image | Port(s) | Limit | Notes |
|---|---|---|---|---|
| kafka | `apache/kafka:3.9.1` | 9092/9093/9094 (internal) | 1.0 / 1g | KRaft, single node |
| kafka-init | `apache/kafka:3.9.1` | — | 0.5 / 256m | pins topic partitions |
| redis | `redis:7.4.2-alpine` | 6379 (internal) | 0.5 / 256m | persistence off |
| clickhouse | `clickhouse/clickhouse-server:24.8-alpine` | 9000/8123 (internal) | 2.0 / 2g | native protocol |
| toxiproxy | `ghcr.io/shopify/toxiproxy:2.11.0` | 8474, 19092, 16379, 19000 | 0.5 / 128m | fault injection |
| apex-stream | built (`SERVICE=apex-stream`) | 8080 (internal) | 0.5 / 256m | HTTP + `/metrics` |
| consumer | built (`SERVICE=consumer`) | 9090 (internal) | 1.0 / 512m | pipeline consumer |
| ingest | built (`SERVICE=ingest-worker`) | 9090 (internal) | 0.5 / 256m | bench profile |
| loadgen | built (`SERVICE=loadgen`) | 7000, 8080 (internal) | 0.5 / 128m | bench profile |
| poison | built (`SERVICE=poison`) | — | 0.25 / 128m | bench profile, one-shot |
| prometheus | `prom/prometheus:v3.1.0` | 9090 | 0.5 / 512m | 5s scrape |
| grafana | `grafana/grafana:11.4.0` | 3000 | 0.5 / 512m | provisions dashboard |
| kafka-exporter | `danielqsj/kafka-exporter:v1.8.0` | 9308 (internal) | 0.25 / 128m | lag cross-check |

Only Grafana (`:3000`), Prometheus (`:9090`), and the Toxiproxy API (`:8474`) are
published, and all three bind to `127.0.0.1`.

## Topology: everything goes through Toxiproxy

Applications never talk to the backing services directly:

```
consumer/ingest ──► toxiproxy:19092 ──► kafka:9092
                ──► toxiproxy:16379 ──► redis:6379
                ──► toxiproxy:19000 ──► clickhouse:9000
```

Kafka runs two listeners. The `PLAINTEXT` listener *advertises*
`toxiproxy:19092`, so even the post-bootstrap connection returns through the
proxy and nothing bypasses a fault. The `INTERNAL` listener (`kafka:9094`) is
used only by the broker, `kafka-init`, and the Kafka exporter, so the lag
cross-check keeps an independent view of the broker during a proxy fault.

## Quickstart

```bash
make up            # build + start core stack (no synthetic load)
make observe       # print Grafana/Prometheus/Toxiproxy URLs
make bench-smoke   # 20s, ~10k events smoke bench
make bench         # 120s, 240k events full bench
make down          # stop, keep volumes
make reset         # stop + drop volumes (clean Kafka/ClickHouse)
```

`make up` intentionally does **not** start `ingest`/`loadgen`: they are in the
`bench` profile because the ingest worker needs a feed. `make bench`,
`make bench-smoke`, and `make chaos` activate that profile, start the feed, run,
heal the toxics, wait for lag to drain, and write a summary.

Grafana auto-provisions the committed "Apex Stream — Pipeline Health" dashboard
(`deploy/grafana/dashboards/apex.json`) from the `prometheus` datasource, plus
the four failure-signal alert rules in
`deploy/grafana/provisioning/alerting/apex-alerts.yml`: lag growing for 5m,
sustained errors, consumer target down, and producing without committing. The
measurement contract and committed baseline are documented in
[`docs/load-testing.md`](../docs/load-testing.md) and
[`docs/benchmarks/`](../docs/benchmarks/).

## Bench harness

Each run writes `deploy/bench/results/<timestamp>-<scenario>/` with:

- `summary.json` — machine-readable metrics
- `summary.txt` — human-readable metrics
- `logs/` — bounded `consumer`/`ingest`/`loadgen` logs

The summary reconciles three independent views:

1. `sent` — records the loadgen actually pushed into the feed.
2. `kafka_records` — delta of the topic high-watermark (from kafka-exporter).
3. `clickhouse_exact` — `uniqExact(symbol, timestamp, run_id, seq)` since the
   run started, which counts event identities rather than physical rows.

`loss = kafka_records - clickhouse_exact`. At-least-once with an idempotent key
means this should be `0` after the consumer drains; replays collapse instead of
duplicating. `throughput`, `p50/p99` end-to-end latency, sink write latency,
max lag (app gauge and broker exporter), and per-stage errors come from
Prometheus.

`make bench-compare` prints the two most recent runs side by side; you can also
pass two paths with `make bench-compare ARGS="a b"`.

Tunables (environment variables): `APEX_BENCH_MODE=smoke|full`,
`APEX_BENCH_RATE`, `APEX_BENCH_DURATION`, `APEX_BENCH_COUNT`,
`APEX_BENCH_SEED`, `APEX_BENCH_SYMBOLS`, `APEX_BENCH_RESET=0|1`.

## Chaos scenarios

```bash
make chaos SCENARIO=kafka-latency
make chaos SCENARIO=redis-down APEX_BENCH_MODE=smoke
make test-chaos
```

| Scenario | Fault |
|---|---|
| `baseline` | none (control) |
| `kafka-latency` | +200ms ±50ms on the Kafka link |
| `kafka-bandwidth` | 500 KB/s ceiling on Kafka |
| `kafka-partition` | Kafka link cut entirely |
| `redis-latency` | +100ms ±20ms on Redis |
| `redis-down` | Redis link cut |
| `clickhouse-slow` | +300ms ±50ms and 1 MB/s on ClickHouse |
| `clickhouse-down` | ClickHouse link cut |

`make test-chaos` runs baseline plus the recoverable faults (`kafka-latency`,
`redis-latency`, `redis-down`, `clickhouse-slow`, `clickhouse-down`) in smoke
mode and asserts, per scenario, that lag drains to zero and that Kafka records
equal ClickHouse distinct event identities. The destructive Kafka-link scenarios
are manual: they intentionally stop ingestion, so "sent" stops being a
meaningful reconciliation baseline.

### Phase 4: YAML timelines and the failure suite

`deploy/chaos/timelines/*.yaml` are the scripted, replayable failure scenarios
driven by the `chaos`-tagged Go suite (`make test-failure`). A timeline is
relative to the start of load and supports:

| Action | Effect |
|---|---|
| `disable` / `enable` | cut or restore a Toxiproxy link |
| `latency` | add `latency` + `jitter` (ms) to a proxy |
| `bandwidth` | throttle a proxy to `rate_kbps` |
| `timeout` | attach a Toxiproxy timeout toxic |
| `poison` | publish `count` undecodable records via the `poison` service |
| `kill-controller` | stop the KRaft controller leader for `for` |

`for` auto-heals `disable`, `latency`, `bandwidth`, and `timeout`; explicit
`enable` and `remove-toxic` events are also accepted. Each scenario declares
`deadlines.load` / `deadlines.drain`, the invariants to assert, and a
`duplicates_max_ratio` bound. The suite always enforces the reconciliation gate:
`loss = (kafka - poison) - clickhouse_exact` must be zero and lag must reach zero
inside the drain deadline. Per-run artifacts are written to
`deploy/chaos/results/<timestamp>-<scenario>/`.

`broker-failover` uses the standalone three-broker KRaft topology in
`deploy/failover/compose.yaml` (replication factor 3, min ISR 2, one Toxiproxy
per broker). Every other scenario uses the single-broker `deploy/compose.yaml`.
The two topologies share the host ports (8474/9090/3000), so run one at a time;
`make test-failure` tears the active one down between scenarios.


## Reproducibility notes

- Topic partitions are pinned by `kafka-init` (`APEX_KAFKA_PARTITIONS`, default
  6). A mismatch is a hard failure; run `make reset`.
- `make bench` resets volumes by default so offsets and ClickHouse start clean.
  `APEX_BENCH_RESET=0` keeps the stack for repeated runs; each run is still
  isolated by the Kafka offset delta and the `ingested_at` window.
- Redis persistence is disabled so a bench never stalls on an fsync.
- Third-party images are pinned by tag; app images are built from the repo
  Dockerfile with the `SERVICE` build argument.
- The app runtime is distroless, so every app image ships a static
  `/app/healthcheck` binary used by Compose healthchecks.
