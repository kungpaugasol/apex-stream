#!/usr/bin/env bash
# Shared helpers for the bench and chaos harnesses. Sourced, not executed.
set -euo pipefail

BENCH_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
DEPLOY_DIR="$(cd "$BENCH_DIR/.." && pwd)"
ROOT_DIR="$(cd "$DEPLOY_DIR/.." && pwd)"

COMPOSE=(docker compose -f "$DEPLOY_DIR/compose.yaml")
PROM_URL="${PROM_URL:-http://localhost:9090}"
TOXI_URL="${TOXI_URL:-http://localhost:8474}"

# svc_id prints the container id for a compose service, or nothing if the
# service has never been created for this project.
svc_id() {
  "${COMPOSE[@]}" --profile bench ps -a -q "$1" 2>/dev/null | head -n1
}

# svc_health prints healthy/running/exited/missing for a compose service.
svc_health() {
  local id
  id="$(svc_id "$1")"
  if [ -z "$id" ]; then
    echo "missing"
    return 0
  fi
  docker inspect -f '{{if .State.Health}}{{.State.Health.Status}}{{else}}{{.State.Status}}{{end}}' "$id" 2>/dev/null || echo "missing"
}

# svc_state prints the raw container state (running/exited/restarting/...).
svc_state() {
  local id
  id="$(svc_id "$1")"
  if [ -z "$id" ]; then
    echo "missing"
    return 0
  fi
  docker inspect -f '{{.State.Status}}' "$id" 2>/dev/null || echo "missing"
}

# wait_healthy blocks until a service reports healthy (or running, for services
# that define no healthcheck).
wait_healthy() {
  local svc="$1" timeout="${2:-120}" start state
  start="$(date +%s)"
  while :; do
    state="$(svc_health "$svc")"
    case "$state" in
      healthy | running) return 0 ;;
    esac
    if [ $(($(date +%s) - start)) -ge "$timeout" ]; then
      echo "timed out waiting for $svc to be healthy (last=$state)" >&2
      return 1
    fi
    sleep 2
  done
}

# wait_completed blocks until a one-shot service exits 0.
wait_completed() {
  local svc="$1" timeout="${2:-300}" start state id code
  start="$(date +%s)"
  while :; do
    state="$(svc_state "$svc")"
    if [ "$state" = "exited" ]; then
      id="$(svc_id "$svc")"
      code="$(docker inspect -f '{{.State.ExitCode}}' "$id" 2>/dev/null || echo 1)"
      if [ "$code" = "0" ]; then
        return 0
      fi
      echo "$svc exited with code $code" >&2
      return 1
    fi
    if [ $(($(date +%s) - start)) -ge "$timeout" ]; then
      echo "timed out waiting for $svc to finish (last=$state)" >&2
      return 1
    fi
    sleep 2
  done
}

# prom_scalar evaluates a PromQL expression and prints the first scalar result.
# Prints nothing when the query has no data.
prom_scalar() {
  curl -fsS -G "$PROM_URL/api/v1/query" --data-urlencode "query=$1" 2>/dev/null |
    python3 -c '
import json, sys
try:
    payload = json.load(sys.stdin)
except Exception:
    sys.exit(0)
result = payload.get("data", {}).get("result", [])
if not result:
    sys.exit(0)
value = result[0].get("value", [None, ""])
print(value[1])
'
}

# wait_metric polls PromQL until it returns a non-empty value, then prints it.
wait_metric() {
  local query="$1" timeout="${2:-60}" start value
  start="$(date +%s)"
  while :; do
    value="$(prom_scalar "$query")"
    if [ -n "$value" ]; then
      echo "$value"
      return 0
    fi
    if [ $(($(date +%s) - start)) -ge "$timeout" ]; then
      return 1
    fi
    sleep 2
  done
}

# wait_lag_zero blocks until the consumer reports zero max lag. It is the
# "pipeline has caught up" signal used after healing a chaos scenario.
wait_lag_zero() {
  local timeout="${1:-180}" start value
  start="$(date +%s)"
  while :; do
    value="$(prom_scalar 'max(apex_consumer_lag_max_records{group="apex-consumer"})')"
    if [ "$value" = "0" ]; then
      return 0
    fi
    if [ $(($(date +%s) - start)) -ge "$timeout" ]; then
      echo "lag did not drain within ${timeout}s (last=${value:-unknown})" >&2
      return 1
    fi
    sleep 3
  done
}

# kafka_topic_offsets prints the summed high-watermark offset for the topic.
kafka_topic_offsets() {
  prom_scalar 'sum(kafka_topic_partition_current_offset{topic="market-data.trades"})'
}

# clickhouse_exact_since prints the number of distinct event identities ingested
# since the given Unix epoch. It reconciles on event identity, never row count,
# because ReplacingMergeTree collapses duplicates asynchronously.
clickhouse_exact_since() {
  local since="$1" value
  value="$("${COMPOSE[@]}" exec -T clickhouse clickhouse-client --query \
    "SELECT uniqExact(symbol, timestamp, run_id, seq) FROM trades WHERE ingested_at >= toDateTime64($since, 9, 'UTC')" \
    2>/dev/null | tr -d '[:space:]')" || true
  echo "${value:-0}"
}

# loadgen_sent reads the structured "loadgen finished" summary from the
# container log. Falls back to the last progress log if the run was interrupted.
loadgen_sent() {
  local id line
  id="$(svc_id loadgen)"
  if [ -z "$id" ]; then
    echo 0
    return 0
  fi
  line="$(docker logs "$id" 2>&1 | grep 'loadgen finished' | tail -n1 || true)"
  if [ -z "$line" ]; then
    line="$(docker logs "$id" 2>&1 | grep -o 'sent=[0-9]*' | tail -n1 || true)"
  fi
  if [ -z "$line" ]; then
    echo 0
    return 0
  fi
  echo "$line" | grep -o 'sent=[0-9]*' | tail -n1 | cut -d= -f2
}

# loadgen_elapsed reads the actual load window (seconds) from the loadgen log.
# It is the correct denominator for achieved throughput: the post-load lag-drain
# polling window is dead time and would otherwise understate the rate.
loadgen_elapsed() {
  local id line value
  id="$(svc_id loadgen)"
  if [ -z "$id" ]; then
    echo 0
    return 0
  fi
  line="$(docker logs "$id" 2>&1 | grep 'loadgen finished' | tail -n1 || true)"
  value="$(printf '%s' "$line" | grep -o 'elapsed_seconds=[0-9.]*' | tail -n1 | cut -d= -f2 || true)"
  echo "${value:-0}"
}

# save_service_logs captures bounded tails for post-run analysis.
save_service_logs() {
  local out="$1"
  shift
  mkdir -p "$out/logs"
  local svc
  for svc in "$@"; do
    "${COMPOSE[@]}" --profile bench logs --no-color --tail 2000 "$svc" >"$out/logs/$svc.log" 2>&1 || true
  done
}
