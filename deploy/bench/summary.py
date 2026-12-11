#!/usr/bin/env python3
"""Summarize one bench run from Prometheus plus the reconciliation inputs.

The shell harness owns lifecycle and reconciliation queries; this script owns
PromQL evaluation and the on-disk report so the numbers are computed one way for
baseline and chaos runs.
"""

import argparse
import json
import math
import os
import sys
import urllib.parse
import urllib.request


def query(prom_url, expr, at_epoch):
    params = urllib.parse.urlencode({"query": expr, "time": str(at_epoch)})
    url = f"{prom_url}/api/v1/query?{params}"
    try:
        with urllib.request.urlopen(url, timeout=10) as resp:
            payload = json.load(resp)
    except Exception:
        return []
    return payload.get("data", {}).get("result", [])


def scalar(prom_url, expr, at_epoch):
    result = query(prom_url, expr, at_epoch)
    if not result:
        return None
    value = result[0].get("value", [None, ""])[1]
    try:
        number = float(value)
    except (TypeError, ValueError):
        return None
    if math.isnan(number) or math.isinf(number):
        return None
    return number


def labelled(prom_url, expr, at_epoch, label):
    out = {}
    for item in query(prom_url, expr, at_epoch):
        value = item.get("value", [None, ""])[1]
        try:
            number = float(value)
        except (TypeError, ValueError):
            continue
        if math.isnan(number) or math.isinf(number):
            continue
        out[item.get("metric", {}).get(label, "unknown")] = number
    return out


def rounded(value, digits=6):
    if value is None:
        return None
    return round(value, digits)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--out", required=True)
    parser.add_argument("--start", type=int, required=True)
    parser.add_argument("--end", type=int, required=True)
    parser.add_argument("--scenario", default="baseline")
    parser.add_argument("--mode", default="full")
    parser.add_argument("--target-rate", type=float, default=0)
    parser.add_argument("--load-seconds", type=float, default=0)
    parser.add_argument("--sent", type=int, default=0)
    parser.add_argument("--kafka-records", type=int, default=0)
    parser.add_argument("--clickhouse-exact", type=int, default=0)
    parser.add_argument("--recovered", type=lambda s: s.lower() in ("1", "true", "yes"), default=False)
    parser.add_argument("--prom-url", default="http://localhost:9090")
    args = parser.parse_args()

    duration = max(1, args.end - args.start)
    # Throughput is measured over the actual load window. The lag-drain polling
    # window is dead time and would understate the offered rate.
    load_window = args.load_seconds if args.load_seconds and args.load_seconds > 0 else float(duration)
    rng = f"{duration}s"
    at = args.end
    prom = args.prom_url

    committed = scalar(prom, f"sum(increase(apex_consumer_records_committed_total[{rng}]))", at)
    published = scalar(prom, f"sum(increase(apex_ingest_trades_published_total[{rng}]))", at)

    e2e_p50 = scalar(
        prom,
        f"histogram_quantile(0.50, sum by (le) (increase(apex_consumer_e2e_latency_seconds_bucket[{rng}])))",
        at,
    )
    e2e_p99 = scalar(
        prom,
        f"histogram_quantile(0.99, sum by (le) (increase(apex_consumer_e2e_latency_seconds_bucket[{rng}])))",
        at,
    )

    write_p99 = labelled(
        prom,
        f"histogram_quantile(0.99, sum by (le, writer) (increase(apex_consumer_write_duration_seconds_bucket[{rng}])))",
        at,
        "writer",
    )
    ingest_p99 = labelled(
        prom,
        f"histogram_quantile(0.99, sum by (le, source) (increase(apex_ingest_publish_duration_seconds_bucket[{rng}])))",
        at,
        "source",
    )
    consumer_errors = labelled(
        prom, f"sum by (stage) (increase(apex_consumer_errors_total[{rng}]))", at, "stage"
    )
    ingest_errors = labelled(
        prom, f"sum by (stage) (increase(apex_ingest_errors_total[{rng}]))", at, "stage"
    )

    max_lag = scalar(
        prom,
        f'max(max_over_time(apex_consumer_lag_max_records{{group="apex-consumer"}}[{rng}]))',
        at,
    )
    max_exporter_lag = scalar(
        prom,
        f'max(max_over_time(kafka_consumergroup_lag{{consumergroup="apex-consumer"}}[{rng}]))',
        at,
    )

    # Prefer the Kafka offset delta for achieved ingest throughput: the consumer
    # counter can reset and vanish between 5s scrapes when it restarts mid-run.
    ingest_records = args.kafka_records if args.kafka_records > 0 else (committed or 0)
    throughput = (ingest_records / load_window) if load_window > 0 else None
    consumer_throughput = (committed / load_window) if committed is not None else None
    loss = args.kafka_records - args.clickhouse_exact

    summary = {
        "scenario": args.scenario,
        "mode": args.mode,
        "target_rate": args.target_rate,
        "start_epoch": args.start,
        "end_epoch": args.end,
        "duration_seconds": duration,
        "load_window_seconds": rounded(load_window, 3),
        "sent": args.sent,
        "kafka_records": args.kafka_records,
        "clickhouse_exact": args.clickhouse_exact,
        "loss": loss,
        "reconciliation_ok": loss == 0,
        "recovered": args.recovered,
        "throughput_records_per_second": rounded(throughput, 3),
        "consumer_throughput_records_per_second": rounded(consumer_throughput, 3),
        "consumer_committed": rounded(committed, 3),
        "ingest_published": rounded(published, 3),
        "e2e_latency_seconds": {"p50": rounded(e2e_p50), "p99": rounded(e2e_p99)},
        "write_latency_p99_seconds": {k: rounded(v) for k, v in sorted(write_p99.items())},
        "ingest_publish_p99_seconds": {k: rounded(v) for k, v in sorted(ingest_p99.items())},
        "errors": {
            "consumer": {k: rounded(v, 3) for k, v in sorted(consumer_errors.items())},
            "ingest": {k: rounded(v, 3) for k, v in sorted(ingest_errors.items())},
        },
        "max_lag_records": rounded(max_lag, 3),
        "max_exporter_lag_records": rounded(max_exporter_lag, 3),
    }

    os.makedirs(args.out, exist_ok=True)
    with open(os.path.join(args.out, "summary.json"), "w", encoding="utf-8") as fh:
        json.dump(summary, fh, indent=2, sort_keys=True)
        fh.write("\n")

    def fmt(value, digits=3):
        if value is None:
            return "n/a"
        return f"{value:.{digits}f}"

    lines = [
        f"scenario:            {args.scenario} ({args.mode})",
        f"duration:            {duration}s",
        f"load window:         {fmt(load_window, 1)}s",
        f"target rate:         {fmt(args.target_rate, 1)} records/s",
        f"ingest throughput:   {fmt(throughput, 1)} records/s (kafka)",
        f"consumer throughput: {fmt(consumer_throughput, 1)} records/s (committed)",
        f"sent by loadgen:     {args.sent}",
        f"kafka records:       {args.kafka_records}",
        f"clickhouse exact:    {args.clickhouse_exact}",
        f"loss (kafka - ch):   {loss}",
        f"reconciliation ok:   {loss == 0}",
        f"recovered (lag=0):   {args.recovered}",
        f"e2e latency p50:     {fmt(e2e_p50, 6)} s",
        f"e2e latency p99:     {fmt(e2e_p99, 6)} s",
        f"max lag (app):       {fmt(max_lag, 0)} records",
        f"max lag (exporter):  {fmt(max_exporter_lag, 0)} records",
        f"consumer errors:     {summary['errors']['consumer'] or '{}'}",
        f"ingest errors:       {summary['errors']['ingest'] or '{}'}",
    ]
    with open(os.path.join(args.out, "summary.txt"), "w", encoding="utf-8") as fh:
        fh.write("\n".join(lines) + "\n")

    print("\n".join(lines))
    return 0


if __name__ == "__main__":
    sys.exit(main())
