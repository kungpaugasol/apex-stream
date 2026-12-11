#!/usr/bin/env python3
"""Capture the Prometheus signals used by the bench invariant checker.

The snapshot is intentionally a flat, named map instead of raw Prometheus JSON:
CI uploads it next to the manifest and logs, and reviewers can diff two runs.
"""

import argparse
import json
import math
import os
import sys
import time
import urllib.parse
import urllib.request


def scalar(prom_url, expr):
    params = urllib.parse.urlencode({"query": expr})
    url = f"{prom_url}/api/v1/query?{params}"
    try:
        with urllib.request.urlopen(url, timeout=10) as resp:
            payload = json.load(resp)
    except Exception as exc:  # noqa: BLE001 - reported per query below
        return None, str(exc)
    result = payload.get("data", {}).get("result", [])
    if not result:
        return None, None
    try:
        value = float(result[0].get("value", [None, ""])[1])
    except (TypeError, ValueError) as exc:
        return None, str(exc)
    if not math.isfinite(value):
        return None, None
    return value, None


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--prom-url", default=os.environ.get("PROM_URL", "http://localhost:9090"))
    parser.add_argument("--window", default="1h")
    parser.add_argument("--out", required=True)
    args = parser.parse_args()

    w = args.window
    queries = {
        "ingest_rate": "sum(rate(apex_ingest_trades_published_total[5m]))",
        "consume_rate": "sum(rate(apex_consumer_records_committed_total[5m]))",
        "ingest_published_total": "sum(apex_ingest_trades_published_total)",
        "consumer_committed_total": "sum(apex_consumer_records_committed_total)",
        "consumer_polled_total": "sum(apex_consumer_records_total)",
        "consumer_decode_errors": f'sum(increase(apex_consumer_errors_total{{stage="decode"}}[{w}]))',
        # A counter that first appears with a non-zero value has no increase()
        # over the window (Prometheus has no zero sample to anchor on). The raw
        # total is the poison gate; the increase is informational.
        "consumer_decode_errors_total": 'sum(apex_consumer_errors_total{stage="decode"})',
        "consumer_fetch_errors": f'sum(increase(apex_consumer_errors_total{{stage="fetch"}}[{w}]))',
        "consumer_write_errors": f'sum(increase(apex_consumer_errors_total{{stage="write"}}[{w}]))',
        "consumer_commit_errors": f'sum(increase(apex_consumer_errors_total{{stage="commit"}}[{w}]))',
        "ingest_errors": f"sum(increase(apex_ingest_errors_total[{w}]))",
        "max_lag": 'max(apex_consumer_lag_max_records{group="apex-consumer"})',
        "peak_lag": f'max(max_over_time(apex_consumer_lag_max_records{{group="apex-consumer"}}[{w}]))',
        "inflight": 'max(apex_consumer_inflight_records{group="apex-consumer"})',
        "duplicate_ratio": "max(apex_consumer_duplicate_ratio)",
        "e2e_p99": f"histogram_quantile(0.99, sum by (le) (increase(apex_consumer_e2e_latency_seconds_bucket[{w}])))",
        "write_p99": f"histogram_quantile(0.99, sum by (le) (increase(apex_consumer_write_duration_seconds_bucket[{w}])))",
        "consumer_up": 'up{job="consumer"}',
        "consumer_restarts": f'changes(process_start_time_seconds{{job="consumer"}}[{w}])',
        "ingest_restarts": f'changes(process_start_time_seconds{{job="ingest"}}[{w}])',
    }

    snapshot = {
        "schema": 1,
        "captured_at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
        "prom_url": args.prom_url,
        "window": w,
        "metrics": {},
        "errors": {},
    }
    for name, expr in queries.items():
        value, err = scalar(args.prom_url, expr)
        if value is not None:
            snapshot["metrics"][name] = value
        if err:
            snapshot["errors"][name] = err

    os.makedirs(os.path.dirname(os.path.abspath(args.out)) or ".", exist_ok=True)
    with open(args.out, "w", encoding="utf-8") as fh:
        json.dump(snapshot, fh, indent=2, sort_keys=True)
        fh.write("\n")

    missing = sorted(set(queries) - set(snapshot["metrics"]))
    print(f"metrics snapshot: {len(snapshot['metrics'])}/{len(queries)} series -> {args.out}")
    if missing:
        print("missing: " + ", ".join(missing), file=sys.stderr)
    return 0


if __name__ == "__main__":
    sys.exit(main())
