#!/usr/bin/env bash
# Run one reproducible bench, optionally under a chaos scenario.
#
# Flow: (reset) -> core up -> baseline toxics -> apply scenario -> capture
# baseline offsets -> drive loadgen/ingest -> heal -> wait for lag drain ->
# reconcile Kafka offsets against ClickHouse event identities -> write summary.
set -euo pipefail

source "$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)/lib.sh"

SCENARIO="${SCENARIO:-baseline}"
MODE="${APEX_BENCH_MODE:-full}"
RESET="${APEX_BENCH_RESET:-1}"
LOAD_TIMEOUT="${APEX_BENCH_LOAD_TIMEOUT:-600}"
LAG_TIMEOUT="${APEX_BENCH_LAG_TIMEOUT:-240}"

case "$MODE" in
  smoke)
    RATE="${APEX_BENCH_RATE:-500}"
    DURATION="${APEX_BENCH_DURATION:-20s}"
    COUNT="${APEX_BENCH_COUNT:-10000}"
    ;;
  full)
    RATE="${APEX_BENCH_RATE:-2000}"
    DURATION="${APEX_BENCH_DURATION:-120s}"
    COUNT="${APEX_BENCH_COUNT:-240000}"
    ;;
  *)
    echo "unknown APEX_BENCH_MODE=$MODE (want smoke|full)" >&2
    exit 2
    ;;
esac
export APEX_BENCH_RATE="$RATE" APEX_BENCH_DURATION="$DURATION" APEX_BENCH_COUNT="$COUNT"

TS="$(date -u +%Y%m%dT%H%M%SZ)"
OUT="$DEPLOY_DIR/bench/results/$TS-$SCENARIO"
mkdir -p "$OUT"

echo "==> bench: scenario=$SCENARIO mode=$MODE rate=$RATE/s duration=$DURATION count=$COUNT"
echo "==> results: $OUT"

if [ "$RESET" = "1" ]; then
  echo "==> resetting stack volumes for a clean comparison"
  "${COMPOSE[@]}" --profile bench down --volumes --remove-orphans >/dev/null 2>&1 || true
fi

echo "==> bringing up the core stack"
"${COMPOSE[@]}" up -d --build >/dev/null

echo "==> waiting for the core stack"
wait_healthy kafka 180
wait_completed kafka-init 120
wait_healthy redis 60
wait_healthy clickhouse 120
wait_healthy toxiproxy 60
wait_healthy consumer 120
wait_healthy apex-stream 60
wait_healthy prometheus 60
wait_healthy grafana 60

echo "==> baseline toxics"
"$DEPLOY_DIR/chaos/reset.sh" >/dev/null
if [ "$SCENARIO" != "baseline" ]; then
  echo "==> applying chaos scenario: $SCENARIO"
  "$DEPLOY_DIR/chaos/apply.sh" "$SCENARIO" >/dev/null
fi

# Start offsets must be captured after the scenario is in place but before any
# records are produced, so the Kafka delta isolates this run.
START_EPOCH="$(date +%s)"
KAFKA_OFF_START="$(wait_metric 'sum(kafka_topic_partition_current_offset{topic="market-data.trades"})' 60 || echo 0)"
[ -n "$KAFKA_OFF_START" ] || KAFKA_OFF_START=0
echo "==> kafka offset at start: $KAFKA_OFF_START"

# Fresh bench containers each run; keep the backends and proxy untouched.
"${COMPOSE[@]}" --profile bench rm -sf ingest loadgen >/dev/null 2>&1 || true

echo "==> starting loadgen"
"${COMPOSE[@]}" --profile bench up -d --force-recreate --no-deps loadgen >/dev/null
wait_healthy loadgen 60

echo "==> starting ingest"
"${COMPOSE[@]}" --profile bench up -d --force-recreate --no-deps ingest >/dev/null

echo "==> load in progress (timeout ${LOAD_TIMEOUT}s)"
wait_completed loadgen "$LOAD_TIMEOUT" || echo "warning: loadgen did not finish cleanly" >&2

# Once the feed ends, ingest should see EOF and exit 0. If a chaos scenario kept
# it restarting, stop it after a bounded grace period so it cannot spin forever.
if ! wait_completed ingest 60; then
  echo "==> ingest did not exit after feed end; stopping it" >&2
  "${COMPOSE[@]}" --profile bench stop ingest >/dev/null 2>&1 || true
fi

SENT="$(loadgen_sent)"
SENT="${SENT:-0}"
LOAD_SECONDS="$(loadgen_elapsed)"
LOAD_SECONDS="${LOAD_SECONDS:-0}"
echo "==> loadgen sent: $SENT over ${LOAD_SECONDS}s"

echo "==> healing toxics"
"$DEPLOY_DIR/chaos/reset.sh" >/dev/null

RECOVERED=false
if wait_lag_zero "$LAG_TIMEOUT"; then
  RECOVERED=true
fi

# Let Prometheus and the exporter catch up to the final broker/consumer state.
sleep 6

END_EPOCH="$(date +%s)"
KAFKA_OFF_END="$(wait_metric 'sum(kafka_topic_partition_current_offset{topic="market-data.trades"})' 60 || echo "$KAFKA_OFF_START")"
[ -n "$KAFKA_OFF_END" ] || KAFKA_OFF_END="$KAFKA_OFF_START"
KAFKA_RECORDS=$((KAFKA_OFF_END - KAFKA_OFF_START))
if [ "$KAFKA_RECORDS" -lt 0 ]; then
  KAFKA_RECORDS=0
fi
CH_EXACT="$(clickhouse_exact_since "$START_EPOCH")"
CH_EXACT="${CH_EXACT:-0}"

echo "==> capturing logs"
save_service_logs "$OUT" consumer ingest loadgen

echo "==> summarizing"
python3 "$BENCH_DIR/summary.py" \
  --out "$OUT" \
  --start "$START_EPOCH" \
  --end "$END_EPOCH" \
  --scenario "$SCENARIO" \
  --mode "$MODE" \
  --target-rate "$RATE" \
  --load-seconds "$LOAD_SECONDS" \
  --sent "$SENT" \
  --kafka-records "$KAFKA_RECORDS" \
  --clickhouse-exact "$CH_EXACT" \
  --recovered "$RECOVERED" \
  --prom-url "$PROM_URL"

echo "==> done: $OUT"
