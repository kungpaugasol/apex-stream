#!/usr/bin/env bash
# Run every recoverable chaos scenario in smoke mode and assert that the
# pipeline recovers with no reconciliation loss.
#
# Pass criteria per scenario:
#   - consumer lag drains to 0 after the toxic is removed (recovered)
#   - kafka offset delta equals ClickHouse distinct event identities (no loss)
#   - the run actually moved data (kafka_records > 0, clickhouse_exact > 0)
#
# Destructive Kafka-link scenarios (kafka-partition/kafka-bandwidth) are kept as
# manual `make chaos` targets because they intentionally stop ingestion, which
# changes what "sent" means; the suite below only uses faults where Kafka stays
# reachable so loss accounting is exact.
set -euo pipefail

source "$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)/bench/lib.sh"
source "$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)/lib.sh"

MODE="${APEX_BENCH_MODE:-smoke}"
export APEX_BENCH_MODE="$MODE"

SCENARIOS=(baseline kafka-latency redis-latency redis-down clickhouse-slow clickhouse-down)

echo "==> test-chaos: resetting stack for a clean suite ($MODE)"
"${COMPOSE[@]}" --profile bench down --volumes --remove-orphans >/dev/null 2>&1 || true
"${COMPOSE[@]}" up -d --build >/dev/null

wait_healthy kafka 180
wait_completed kafka-init 120
wait_healthy redis 60
wait_healthy clickhouse 120
wait_healthy toxiproxy 60
wait_healthy consumer 120
wait_healthy prometheus 60

pass=0
fail=0
failed=()

for scenario in "${SCENARIOS[@]}"; do
  echo
  echo "=== test-chaos: $scenario ==="
  if ! SCENARIO="$scenario" APEX_BENCH_MODE="$MODE" APEX_BENCH_RESET=0 \
    "$DEPLOY_DIR/bench/run.sh"; then
    echo "FAIL $scenario: bench harness error"
    fail=$((fail + 1))
    failed+=("$scenario")
    continue
  fi

  latest="$(ls -1dt "$DEPLOY_DIR"/bench/results/*-"$scenario" 2>/dev/null | head -n1 || true)"
  if [ -z "$latest" ]; then
    echo "FAIL $scenario: no summary produced"
    fail=$((fail + 1))
    failed+=("$scenario")
    continue
  fi

  if python3 - "$latest/summary.json" <<'PY'
import json
import sys

d = json.load(open(sys.argv[1]))
ok = (
    bool(d.get("recovered"))
    and bool(d.get("reconciliation_ok"))
    and d.get("kafka_records", 0) > 0
    and d.get("clickhouse_exact", 0) > 0
)
if not ok:
    print(
        "recovered={} reconciliation_ok={} kafka_records={} "
        "clickhouse_exact={} loss={}".format(
            d.get("recovered"),
            d.get("reconciliation_ok"),
            d.get("kafka_records"),
            d.get("clickhouse_exact"),
            d.get("loss"),
        ),
        file=sys.stderr,
    )
sys.exit(0 if ok else 1)
PY
  then
    echo "PASS $scenario ($latest)"
    pass=$((pass + 1))
  else
    echo "FAIL $scenario (see $latest/summary.txt)"
    fail=$((fail + 1))
    failed+=("$scenario")
  fi
done

echo
echo "test-chaos: $pass passed, $fail failed"
if [ "$fail" -ne 0 ]; then
  echo "failed scenarios: ${failed[*]}" >&2
  exit 1
fi
