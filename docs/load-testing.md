# Load testing and performance

This is the contract for measuring Apex Stream. It defines what the harness
offers, how to reproduce a run, what the committed baseline means, and where
the numbers stop being comparable.

Runbook: [`docs/runbook.md`](runbook.md). Committed references and the dashboard
screenshot live in [`docs/benchmarks/`](benchmarks/).

## Methodology

Every measurement comes from the **deterministic** `cmd/loadgen`, not from a
hand-written loop:

1. **Pin the workload.** A scenario file fixes the seed, shape, rate, duration,
   symbol count, batch size, partition count, and start time. For a fixed seed
   and start time the generator emits a byte-identical record stream.
2. **Pin the stack.** `scripts/bench.sh` resets volumes, builds the images,
   applies the scenario's Toxiproxy fault (if any), and waits for every service
   healthcheck before producing. The manifest records the git SHA, image
   digests, compose hash, and scenario hash.
3. **Pace against absolute deadlines.** The scheduler targets
   `start_time + n/rate` and records the intended-vs-actual slip for each record
   in `schedule.jsonl`. It does not accumulate sleep drift.
4. **Measure both ends.** Kafka offsets bound the source; ClickHouse
   `uniqExact(run_id, seq)` bounds the sink. ClickHouse `count()` is not a
   correctness number because `ReplacingMergeTree` merges asynchronously.
5. **Separate load time from drain time.** Throughput uses the loadgen's own
   elapsed window. The post-load lag drain is dead time and would understate the
   offered rate.
6. **Gate, do not eyeball.** `scripts/invariant-check.py` fails a run on any
   reconciliation loss, producer failures, unbounded duplicate rate, a missed
   recovery, or a poison run whose decode errors were not observed.

Signals and their meaning:

| Signal | Source | Read it as |
|---|---|---|
| ingest rate | `apex_ingest_trades_published_total` | feed accepted by Kafka |
| consume rate | `apex_consumer_records_committed_total` | batch persisted to every sink and committed |
| e2e p50/p95/p99 | `apex_consumer_e2e_latency_seconds` | producer header timestamp → consumption |
| per-partition lag | `apex_consumer_lag_records` | broker log-end minus committed offset |
| max lag | `apex_consumer_lag_max_records` | largest partition backlog, cross-checked by kafka-exporter |
| in-flight | `apex_consumer_inflight_records` | polled but not committed |
| errors by stage | `apex_consumer_errors_total`, `apex_ingest_errors_total` | fetch, decode, write, commit, ingest |
| sink write latency | `apex_consumer_write_duration_seconds` | per-writer dispatch time |
| restarts | `process_start_time_seconds` | `changes()` per job |
| duplicate rate | `apex_consumer_duplicate_ratio` | physical rows vs identities over a sliding window |

The run-level duplicate ratio is `(rows - uniqExact(run_id, seq)) / rows` over
the run's `ingested_at` window. It is an estimate of replay pressure; the gate
is `loss = produced - clickhouse_uniq == 0`.

## Reproducibility contract

A run is comparable only when all of the following are true:

- **Same scenario file and seed.** `bench/scenarios/*.yaml` are versioned data.
  `benchcmp` refuses nothing, but a changed scenario hash invalidates the
  comparison.
- **Same compose and image digests.** The manifest records `compose_hash` and
  the resolved image ID for every service. Changing a tag, limit, or environment
  variable produces a different hash on purpose.
- **Clean state.** `APEX_BENCH_RESET=1` (the default) drops Kafka, Redis, and
  ClickHouse volumes first. Topic partitions are pinned by `kafka-init`; a
  mismatch is a hard failure.
- **All traffic through Toxiproxy.** Applications reach Kafka, Redis, and
  ClickHouse through the proxy, so baseline and fault runs share one network
  path.
- **Same host envelope.** Compose limits are part of the contract. Do not scale
  one container in isolation: a benchmark where the consumer has more CPU than
  the baseline cannot be compared to it.
- **No hand-edited results.** The harness writes `manifest.json`; CI must fail
  rather than patch a number.

One-command reproduction:

```bash
# Full deterministic baseline: 2000/s for 120s, clean volumes, reconciliation.
make bench3 ARGS=baseline

# Compare the new run with the committed reference.
make bench-vs-baseline ARGS=bench/results/<timestamp>-baseline
```

The nightly `bench-smoke` workflow runs three shorter scenarios on GitHub-hosted
runners (`smoke-baseline`, `smoke-redis-down`, `smoke-poison`), runs the
invariant checker, and uploads the manifest, metrics snapshot, logs, and
dashboard JSON as artifacts. It is a regression smoke test, not a substitute for
the reference-host baseline.

## Environment

The committed baseline was captured on the reference envelope documented in
[`deploy/README.md`](../deploy/README.md):

| Resource | Value |
|---|---|
| CPU | 8 vCPU x86_64 |
| RAM | 31 GiB (33,303,982,080 bytes reported by the loadgen) |
| Disk | local SSD |
| OS | CachyOS, Linux 7.3.7 |
| Docker / Compose | 29.10 / 5.8 |
| Go (loadgen build) | go1.27.5, linux/amd64 |
| Topology | single-broker KRaft, 6 partitions, Toxiproxy in front of every store |

Compose limits sum to roughly 7.25 vCPU / 5.6 GiB for the always-on stack and
about 8.5 vCPU / 6.1 GiB with the bench profile. That is intentional: the
benchmark must fit the host without swapping.

## Committed baseline results

`docs/benchmarks/baseline/` is the reference for `benchcmp`. Scenario
`baseline`, seed `1`, 2000 records/s for 120s, 5s warmup, git base `3b69735`.

| Metric | Value |
|---|---|
| Produced / sent / failed | 250,000 / 250,000 / 0 |
| Achieved ingest throughput | 1,984.1 records/s |
| e2e latency p50 | 4.49 ms |
| e2e latency p95 | 76.45 ms |
| e2e latency p99 | 187.19 ms |
| Peak lag | 210 records |
| ClickHouse distinct identities | 250,000 |
| Reconciliation delta | 0 |
| Duplicate rate | 0.000000 |
| Recovered to zero lag | yes |

Reproduce with `make bench3 ARGS=baseline`. The commit `3b69735` is the base
SHA; see [`docs/benchmarks/README.md`](benchmarks/README.md) for provenance and
the regeneration policy.

## Screenshot

The committed dashboard is `deploy/grafana/dashboards/apex.json`; Grafana
provisions it automatically. This capture shows a baseline run on the reference
host, including ingest/consume rate, tail latency, per-partition lag, in-flight
work, error stages, and the duplicate-rate estimate:

![Apex Stream dashboard](benchmarks/dashboard.png)

## Limitations: hardware variance vs. reproducible workload

The **workload** is reproducible: the same seed, scenario, and start time
produce the same record identities and timing targets. The **wall-clock
numbers** are not portable, because they depend on things the repository does
not control:

- **Hardware and noisy neighbours.** CPU frequency, memory bandwidth, disk
  latency, and container scheduling dominate p99 and lag. A laptop or a shared
  CI runner will not match the reference host, even at the same offered rate.
- **Docker and kernel differences.** Network namespaces, TCP settings, cgroup
  accounting, and Kafka/ClickHouse versions change throughput and tail latency.
- **Warm caches and background merges.** `ReplacingMergeTree` merges, page
  cache state, and JIT warmup mean the first seconds of a run are not the same
  as steady state. That is why the scenario has a warmup and why the harness
  measures over the load window, not the drain window.
- **The duplicate rate is an estimate.** Background merges can erase the
  physical evidence before a sample is taken. Treat `duplicate_rate` and the
  dashboard gauge as replay-pressure signals; treat reconciliation over the
  whole run as the correctness gate.
- **Fault runs are not capacity numbers.** `redis-down`, `clickhouse-slow`,
  and `poison` intentionally spend time stalling, retrying, or restarting. Their
  job is to prove recovery and zero loss, not to produce a peak throughput
  figure.

A change is a regression only when it is measured against the **same** scenario,
compose hash, image digests, and host envelope. Otherwise it is a new baseline:
run it, commit the new `manifest.json`, and state what changed.
