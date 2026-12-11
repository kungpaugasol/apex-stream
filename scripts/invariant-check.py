#!/usr/bin/env python3
"""Enforce the non-negotiable gates on one bench run directory.

This is the CI gate, separate from the richer Phase 4 Go invariants: it reads
the manifest produced by scripts/bench.sh and the Prometheus snapshot, then
fails closed on loss, unbounded duplicates, a missed recovery, or a poison run
whose decode errors were not observed.
"""

import argparse
import json
import os
import sys


def load_json(path, failures, label):
    try:
        with open(path, "r", encoding="utf-8") as fh:
            return json.load(fh)
    except FileNotFoundError:
        failures.append(f"{label}: missing {path}")
    except (OSError, ValueError) as exc:
        failures.append(f"{label}: cannot read {path}: {exc}")
    return None


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("run_dir", help="bench/results/<timestamp>-<scenario>")
    parser.add_argument("--max-duplicate-ratio", type=float, default=0.05)
    parser.add_argument("--require-recovery", action="store_true")
    parser.add_argument("--expect-lag", action="store_true",
                        help="require the scenario to have built visible backlog")
    parser.add_argument("--expect-restarts", type=int, default=0,
                        help="require at least this many consumer+ingest restarts in the snapshot")
    parser.add_argument("--expect-poison", type=int, default=0,
                        help="require at least this many decode errors in the snapshot")
    parser.add_argument("--metrics", help="metrics-snapshot JSON (defaults to <run_dir>/metrics.json)")
    args = parser.parse_args()

    failures = []
    checks = {}

    def check(name, ok, detail):
        checks[name] = {"ok": bool(ok), "detail": detail}
        if not ok:
            failures.append(f"{name}: {detail}")

    manifest = load_json(os.path.join(args.run_dir, "manifest.json"), failures, "manifest")
    snapshot_path = args.metrics or os.path.join(args.run_dir, "metrics.json")
    snapshot = load_json(snapshot_path, failures, "metrics")

    if manifest is not None:
        counts = manifest.get("counts") or {}
        produced = int(counts.get("produced", 0) or 0)
        sent = int(counts.get("sent", 0) or 0)
        failed = int(counts.get("failed", 0) or 0)
        recon = manifest.get("reconciliation") or {}
        delta = int(recon.get("delta", 0) or 0)
        duplicate_rate = float(manifest.get("duplicate_rate", 0) or 0)
        lag_peak = float(manifest.get("lag_peak", 0) or 0)

        check("produced", produced > 0, f"produced={produced}")
        check("sent", sent > 0, f"sent={sent}")
        check("producer_failures", failed == 0, f"failed={failed}")
        check("reconciliation", delta == 0,
              f"delta={delta} (produced={recon.get('produced')} clickhouse_uniq={recon.get('clickhouse_uniq')})")
        check("duplicate_bounded", duplicate_rate <= args.max_duplicate_ratio,
              f"duplicate_rate={duplicate_rate:.6f} max={args.max_duplicate_ratio:.6f}")

        if args.require_recovery:
            recovered = bool(manifest.get("recovered", False))
            check("lag_recovered", recovered, f"recovered={recovered}")

        if args.expect_lag:
            check("lag_observed", lag_peak > 0, f"lag_peak={lag_peak:.0f}")

        if args.expect_restarts > 0:
            if snapshot is None:
                check("restarts_observed", False,
                      f"metrics snapshot missing at {snapshot_path}")
            else:
                metrics = snapshot.get("metrics") or {}
                restarts = float(metrics.get("consumer_restarts", 0) or 0) + float(
                    metrics.get("ingest_restarts", 0) or 0
                )
                check("restarts_observed", restarts >= args.expect_restarts,
                      f"restarts={restarts:.0f} expected>={args.expect_restarts}")

        if args.expect_poison > 0:
            if snapshot is None:
                check("poison_decode_errors", False,
                      f"metrics snapshot missing at {snapshot_path}")
            else:
                metrics = snapshot.get("metrics") or {}
                # Prefer the raw counter: a decode-error series that first
                # appears at 3 has no increase() anchor and would read 0.
                decode = float(
                    metrics.get("consumer_decode_errors_total",
                                metrics.get("consumer_decode_errors", 0)) or 0
                )
                check("poison_decode_errors", decode >= args.expect_poison,
                      f"decode_errors={decode:.0f} expected>={args.expect_poison}")

        report = {
            "run_dir": os.path.abspath(args.run_dir),
            "passed": not failures,
            "failures": failures,
            "checks": checks,
            "observed": {
                "produced": produced,
                "sent": sent,
                "failed": failed,
                "reconciliation_delta": delta,
                "duplicate_rate": duplicate_rate,
                "lag_peak": lag_peak,
                "poison_records": int(manifest.get("poison_records", 0) or 0),
                "recovered": bool(manifest.get("recovered", False)),
            },
        }
        with open(os.path.join(args.run_dir, "invariants.json"), "w", encoding="utf-8") as fh:
            json.dump(report, fh, indent=2, sort_keys=True)
            fh.write("\n")

    if failures:
        print("invariant check FAILED")
        for failure in failures:
            print(f"  - {failure}")
        return 1
    if manifest is None:
        print("invariant check FAILED: no manifest")
        return 1
    print("invariant check passed")
    for name, result in sorted(checks.items()):
        print(f"  ok  {name}: {result['detail']}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
