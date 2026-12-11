#!/usr/bin/env python3
"""Compare two bench summaries side by side.

Defaults to the two most recent run directories under deploy/bench/results. Each
argument may be a result directory or a summary.json path.
"""

import argparse
import glob
import json
import os
import sys


def load(target):
    path = target
    if os.path.isdir(path):
        path = os.path.join(path, "summary.json")
    with open(path, "r", encoding="utf-8") as fh:
        return path, json.load(fh)


def recent(results_dir, count=2):
    dirs = [d for d in glob.glob(os.path.join(results_dir, "*")) if os.path.isdir(d)]
    dirs.sort(reverse=True)
    return list(reversed(dirs[:count]))


def errors_total(summary, source):
    return sum((summary.get("errors", {}).get(source, {}) or {}).values())


def metric_rows(a, b):
    def latency(summary, key):
        value = (summary.get("e2e_latency_seconds") or {}).get(key)
        return value

    def fmt(value, digits=3):
        if value is None:
            return "n/a"
        if isinstance(value, bool):
            return "yes" if value else "no"
        if isinstance(value, float):
            return f"{value:.{digits}f}"
        return str(value)

    rows = [
        ("scenario", a.get("scenario"), b.get("scenario")),
        ("mode", a.get("mode"), b.get("mode")),
        ("throughput (rec/s)", a.get("throughput_records_per_second"), b.get("throughput_records_per_second")),
        ("consumer (rec/s)", a.get("consumer_throughput_records_per_second"), b.get("consumer_throughput_records_per_second")),
        ("sent by loadgen", a.get("sent"), b.get("sent")),
        ("kafka records", a.get("kafka_records"), b.get("kafka_records")),
        ("clickhouse exact", a.get("clickhouse_exact"), b.get("clickhouse_exact")),
        ("loss (kafka-ch)", a.get("loss"), b.get("loss")),
        ("reconciliation ok", a.get("reconciliation_ok"), b.get("reconciliation_ok")),
        ("recovered (lag=0)", a.get("recovered"), b.get("recovered")),
        ("e2e p50 (ms)", _ms(latency(a, "p50")), _ms(latency(b, "p50"))),
        ("e2e p99 (ms)", _ms(latency(a, "p99")), _ms(latency(b, "p99"))),
        ("max lag (app)", a.get("max_lag_records"), b.get("max_lag_records")),
        ("max lag (exporter)", a.get("max_exporter_lag_records"), b.get("max_exporter_lag_records")),
        ("consumer errors", errors_total(a, "consumer"), errors_total(b, "consumer")),
        ("ingest errors", errors_total(a, "ingest"), errors_total(b, "ingest")),
    ]
    return rows, fmt


def _ms(seconds):
    if seconds is None:
        return None
    return round(seconds * 1000, 3)


def main():
    default_results = os.path.join(os.path.dirname(os.path.abspath(__file__)), "results")
    parser = argparse.ArgumentParser()
    parser.add_argument("a", nargs="?")
    parser.add_argument("b", nargs="?")
    parser.add_argument("--results-dir", default=default_results)
    args = parser.parse_args()

    if args.a and args.b:
        path_a, summary_a = load(args.a)
        path_b, summary_b = load(args.b)
    else:
        dirs = recent(args.results_dir, 2)
        if len(dirs) < 2:
            print("bench-compare: need at least two result runs", file=sys.stderr)
            return 2
        path_a, summary_a = load(dirs[0])
        path_b, summary_b = load(dirs[1])

    rows, fmt = metric_rows(summary_a, summary_b)
    header_a = os.path.basename(os.path.dirname(path_a)) if os.path.basename(path_a) == "summary.json" else os.path.basename(path_a)
    header_b = os.path.basename(os.path.dirname(path_b)) if os.path.basename(path_b) == "summary.json" else os.path.basename(path_b)
    width_a = max(len(header_a), max(len(str(fmt(r[1]))) for r in rows))
    label_width = max(len(r[0]) for r in rows)
    print(f"{'metric':<{label_width}}  {header_a:<{width_a}}  {header_b}")
    print(f"{'-' * label_width}  {'-' * width_a}  {'-' * len(header_b)}")
    for label, left, right in rows:
        print(f"{label:<{label_width}}  {fmt(left):<{width_a}}  {fmt(right)}")

    return 0


if __name__ == "__main__":
    sys.exit(main())
