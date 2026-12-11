#!/usr/bin/env bash
# Run one deterministic bench scenario end to end.
#
# Flow: parse scenario -> up stack -> wait healthy -> apply chaos -> run loadgen
# -> drain -> query Prometheus and ClickHouse -> reconcile -> write
# bench/results/<ts>-<scenario>/{manifest.json,summary.md,logs/}.
#
# Usage:
#   scripts/bench.sh [scenario-name | path/to/scenario.yaml]
#
# Tunables: APEX_BENCH_RESET=0|1 (default 1), APEX_BENCH_LOAD_TIMEOUT,
# APEX_BENCH_LAG_TIMEOUT.
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
source "$ROOT/deploy/bench/lib.sh"

SCENARIO_ARG="${1:-baseline}"
if [ -f "$SCENARIO_ARG" ]; then
  SCENARIO_FILE="$SCENARIO_ARG"
elif [ -f "$ROOT/bench/scenarios/$SCENARIO_ARG.yaml" ]; then
  SCENARIO_FILE="$ROOT/bench/scenarios/$SCENARIO_ARG.yaml"
else
  echo "unknown scenario: $SCENARIO_ARG" >&2
  echo "available: $(ls "$ROOT/bench/scenarios" | sed 's/\.yaml$//' | tr '\n' ' ')" >&2
  exit 2
fi

# The scenario files are flat maps; parse them without requiring PyYAML.
eval "$(python3 - "$SCENARIO_FILE" <<'PY'
import shlex, sys
for raw in open(sys.argv[1]):
    line = raw.strip()
    if not line or line.startswith("#"):
        continue
    key, _, value = line.partition(":")
    key = key.strip().upper()
    value = value.strip().strip('"').strip("'")
    print(f"{key}={shlex.quote(value)}")
PY
)"

: "${NAME:?scenario missing name}"
: "${SEED:?scenario missing seed}"
: "${RATE:?scenario missing rate}"
: "${DURATION:?scenario missing duration}"
COUNT="${COUNT:-0}"
SYMBOLS="${SYMBOLS:-10}"
PARTITIONS="${PARTITIONS:-6}"
BATCH="${BATCH:-100}"
WARMUP="${WARMUP:-0s}"
SHAPE="${SHAPE:-steady}"
START_TIME="${START_TIME:-2026-01-01T00:00:00Z}"
# Scenarios may declare `chaos:` and `poison_count:` directly. Older scenario
# files fall back to the name-based mapping below.
CHAOS="${CHAOS:-auto}"
POISON_COUNT="${POISON_COUNT:-0}"

DURATION_SECONDS="$(python3 -c 'import sys; print(int(float(sys.argv[1].rstrip("s"))))' "$DURATION" 2>/dev/null || echo 0)"
if [ "$DURATION_SECONDS" -le 0 ]; then
  # Accept Go duration strings like 30m, 1h30m.
  DURATION_SECONDS="$(python3 - "$DURATION" <<'PY'
import re, sys
text = sys.argv[1]
units = {"h": 3600, "m": 60, "s": 1, "ms": 0.001}
total = 0.0
for value, unit in re.findall(r"([0-9.]+)(ms|h|m|s)", text):
    total += float(value) * units[unit]
print(int(total))
PY
)"
fi

LOAD_TIMEOUT="${APEX_BENCH_LOAD_TIMEOUT:-$((DURATION_SECONDS + 300))}"
LAG_TIMEOUT="${APEX_BENCH_LAG_TIMEOUT:-300}"
RESET="${APEX_BENCH_RESET:-1}"

TS="$(date -u +%Y%m%dT%H%M%SZ)"
OUT="$ROOT/bench/results/$TS-$NAME"
mkdir -p "$OUT"
# The loadgen container runs as nonroot; let it create artifacts in the bind
# mount. After the run we widen the files again so host-side enrichment can
# rewrite manifest.json.
chmod 0777 "$OUT"
export APEX_BENCH_OUTPUT_DIR="$OUT"
export APEX_BENCH_OUTPUT="/out"

GIT_SHA="$(git -C "$ROOT" rev-parse --short HEAD 2>/dev/null || echo unknown)"
COMPOSE_HASH="$(sha256sum "$ROOT/deploy/compose.yaml" | cut -d' ' -f1)"
SCENARIO_HASH="$(sha256sum "$SCENARIO_FILE" | cut -d' ' -f1)"

# Resolve service -> image id after the stack is built.
collect_image_digests() {
  python3 - "$ROOT/deploy/compose.yaml" <<'PY' || true
import json, subprocess, sys
try:
    cfg = json.loads(subprocess.check_output(
        ["docker", "compose", "-f", sys.argv[1], "--profile", "bench", "config", "--format", "json"],
        stderr=subprocess.DEVNULL, text=True))
except Exception:
    sys.exit(0)
pairs = []
for name, svc in sorted(cfg.get("services", {}).items()):
    image = svc.get("image")
    if not image:
        continue
    try:
        ident = subprocess.check_output(
            ["docker", "image", "inspect", "--format", "{{.Id}}", image],
            stderr=subprocess.DEVNULL, text=True).strip()
    except Exception:
        continue
    if ident:
        pairs.append(f"{name}={ident}")
print(",".join(pairs))
PY
}

# wait_clickhouse_exact blocks until ClickHouse has at least the expected number
# of distinct (run_id, seq) identities from this run. The lag gauge can read 0
# before the consumer has drained, so reconciliation waits on the store itself.
wait_clickhouse_exact() {
  local expected="$1" timeout="${2:-180}" deadline out
  deadline=$(( $(date +%s) + timeout ))
  while :; do
    out="$("${COMPOSE[@]}" exec -T clickhouse clickhouse-client --query \
      "SELECT uniqExact(run_id, seq) FROM trades WHERE ingested_at >= toDateTime64($START_EPOCH, 9, 'UTC')" \
      2>/dev/null | tr -d '[:space:]')" || true
    out="${out:-0}"
    case "$out" in *[!0-9]*) out=0 ;; esac
    if [ "$out" -ge "$expected" ]; then
      return 0
    fi
    if [ "$(date +%s)" -ge "$deadline" ]; then
      echo "clickhouse has $out/$expected identities after ${timeout}s" >&2
      return 1
    fi
    sleep 2
  done
}

# Map scenario names onto the Phase 2 chaos scenarios where one exists.
if [ "$CHAOS" = "auto" ]; then
  case "$NAME" in
    baseline | burst | soak | poison | smoke-baseline | smoke-poison) CHAOS=none ;;
    redis-down | smoke-redis-down) CHAOS=redis-down ;;
    clickhouse-slow) CHAOS=clickhouse-slow ;;
    broker-failover) CHAOS=kafka-latency ;;
    *) CHAOS=none ;;
  esac
fi

echo "==> scenario: $NAME ($SCENARIO_FILE)"
echo "==> rate=$RATE/s duration=$DURATION count=$COUNT shape=$SHAPE warmup=$WARMUP"
echo "==> results: $OUT"

if [ "$RESET" = "1" ]; then
  echo "==> resetting stack volumes for a clean comparison"
  "${COMPOSE[@]}" --profile bench down --volumes --remove-orphans >/dev/null 2>&1 || true
fi

echo "==> bringing up the stack"
"${COMPOSE[@]}" up -d --build >/dev/null

# loadgen/ingest live under the `bench` profile, so the core `up --build` above
# skips them. Build them explicitly or a stale image silently runs instead.
echo "==> building bench profile images"
"${COMPOSE[@]}" --profile bench build loadgen ingest poison >/dev/null

echo "==> waiting for the stack"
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
"$ROOT/deploy/chaos/reset.sh" >/dev/null
if [ "$CHAOS" != "none" ]; then
  echo "==> applying chaos: $CHAOS"
  "$ROOT/deploy/chaos/apply.sh" "$CHAOS" >/dev/null
fi

START_EPOCH="$(date +%s)"
KAFKA_OFF_START="$(wait_metric 'sum(kafka_topic_partition_current_offset{topic="market-data.trades"})' 60 || echo 0)"
[ -n "$KAFKA_OFF_START" ] || KAFKA_OFF_START=0

"${COMPOSE[@]}" --profile bench rm -sf ingest loadgen >/dev/null 2>&1 || true

export APEX_BENCH_RATE="$RATE"
export APEX_BENCH_DURATION="$DURATION"
export APEX_BENCH_COUNT="$COUNT"
export APEX_BENCH_SEED="$SEED"
export APEX_BENCH_SYMBOLS="$SYMBOLS"
export APEX_BENCH_PARTITIONS="$PARTITIONS"
export APEX_BENCH_BATCH="$BATCH"
export APEX_BENCH_WARMUP="$WARMUP"
export APEX_BENCH_SHAPE="$SHAPE"
export APEX_BENCH_START_TIME="$START_TIME"
export APEX_POISON_COUNT="$POISON_COUNT"
export APEX_BENCH_GIT_SHA="$GIT_SHA"
export APEX_BENCH_IMAGE_DIGESTS="$(collect_image_digests)"
export APEX_BENCH_COMPOSE_HASH="$COMPOSE_HASH"
export APEX_BENCH_SCENARIO_HASH="$SCENARIO_HASH"

echo "==> starting loadgen"
"${COMPOSE[@]}" --profile bench up -d --force-recreate --no-deps loadgen >/dev/null
wait_healthy loadgen 60

echo "==> starting ingest"
"${COMPOSE[@]}" --profile bench up -d --force-recreate --no-deps ingest >/dev/null

POISON_PID=""
if [ "$POISON_COUNT" -ge 1 ] 2>/dev/null; then
  echo "==> scheduling $POISON_COUNT poison record(s) after 15s"
  (
    sleep 15
    "${COMPOSE[@]}" --profile bench up -d --force-recreate --no-deps poison >/dev/null
  ) &
  POISON_PID=$!
fi

echo "==> load in progress (timeout ${LOAD_TIMEOUT}s)"
wait_completed loadgen "$LOAD_TIMEOUT" || echo "warning: loadgen did not finish cleanly" >&2
if ! wait_completed ingest 90; then
  echo "==> ingest did not exit after feed end; stopping it" >&2
  "${COMPOSE[@]}" --profile bench stop ingest >/dev/null 2>&1 || true
fi
if [ -n "$POISON_PID" ]; then
  wait "$POISON_PID" || true
  wait_completed poison 60 || echo "warning: poison injector did not finish cleanly" >&2
fi

echo "==> healing toxics"
"$ROOT/deploy/chaos/reset.sh" >/dev/null

RECOVERED=false
if wait_lag_zero "$LAG_TIMEOUT"; then
  RECOVERED=true
fi

# Let Prometheus and the Kafka exporter catch up to the final state.
sleep 6
END_EPOCH="$(date +%s)"
ELAPSED=$((END_EPOCH - START_EPOCH))
[ "$ELAPSED" -ge 1 ] || ELAPSED=1
RNG="${ELAPSED}s"

echo "==> capturing logs"
save_service_logs "$OUT" consumer ingest loadgen

if [ ! -f "$OUT/manifest.json" ]; then
  echo "loadgen did not write $OUT/manifest.json" >&2
  exit 1
fi

PRODUCED="$(python3 -c 'import json, sys; print(json.load(open(sys.argv[1]))["counts"]["produced"])' "$OUT/manifest.json")"
echo "==> waiting for clickhouse to reach $PRODUCED identities"
wait_clickhouse_exact "$PRODUCED" 180 || true

echo "==> querying metrics"
P50="$(prom_scalar "histogram_quantile(0.50, sum by (le) (increase(apex_consumer_e2e_latency_seconds_bucket[${RNG}])))" || true)"
P95="$(prom_scalar "histogram_quantile(0.95, sum by (le) (increase(apex_consumer_e2e_latency_seconds_bucket[${RNG}])))" || true)"
P99="$(prom_scalar "histogram_quantile(0.99, sum by (le) (increase(apex_consumer_e2e_latency_seconds_bucket[${RNG}])))" || true)"
LAG_PEAK="$(prom_scalar "max(max_over_time(apex_consumer_lag_max_records{group=\"apex-consumer\"}[${RNG}]))" || true)"

echo "==> reconciling ClickHouse"
CH_OUT="$("${COMPOSE[@]}" exec -T clickhouse clickhouse-client --query \
  "SELECT count(), uniqExact(run_id, seq) FROM trades WHERE ingested_at >= toDateTime64($START_EPOCH, 9, 'UTC')" \
  2>/dev/null | tail -n1 || true)"
CH_ROWS="${CH_OUT%%$'\t'*}"
CH_UNIQ="${CH_OUT##*$'\t'}"
CH_ROWS="$(printf '%s' "${CH_ROWS:-0}" | tr -dc '0-9')"
CH_UNIQ="$(printf '%s' "${CH_UNIQ:-0}" | tr -dc '0-9')"
: "${CH_ROWS:=0}"
: "${CH_UNIQ:=0}"

P50="$P50" P95="$P95" P99="$P99" LAG_PEAK="$LAG_PEAK" \
CH_ROWS="$CH_ROWS" CH_UNIQ="$CH_UNIQ" RECOVERED="$RECOVERED" \
NAME="$NAME" SCENARIO_HASH="$SCENARIO_HASH" COMPOSE_HASH="$COMPOSE_HASH" \
GIT_SHA="$GIT_SHA" OUT="$OUT" POISON_COUNT="$POISON_COUNT" \
APEX_BENCH_MODE="${APEX_BENCH_MODE:-scenario}" python3 - <<'PY'
import json, math, os

out = os.environ["OUT"]
path = os.path.join(out, "manifest.json")
with open(path, "r", encoding="utf-8") as fh:
    manifest = json.load(fh)


def number(name):
    try:
        value = float(os.environ.get(name, "") or 0)
    except ValueError:
        return 0.0
    return value if math.isfinite(value) else 0.0


def integer(name):
    try:
        return int(float(os.environ.get(name, "") or 0))
    except ValueError:
        return 0


produced = int(manifest.get("counts", {}).get("produced", 0))
uniq = integer("CH_UNIQ")
rows = integer("CH_ROWS")
delta = produced - uniq
manifest["prom"] = {
    "p50": number("P50"),
    "p95": number("P95"),
    "p99": number("P99"),
}
manifest["lag_peak"] = number("LAG_PEAK")
manifest["reconciliation"] = {
    "produced": produced,
    "clickhouse_uniq": uniq,
    "delta": delta,
}
manifest["duplicate_rate"] = ((rows - uniq) / rows) if rows > 0 else 0.0
manifest["scenario"] = os.environ["NAME"]
manifest["mode"] = os.environ.get("APEX_BENCH_MODE", "scenario")
manifest["recovered"] = os.environ.get("RECOVERED", "false").lower() in ("1", "true", "yes")
manifest["poison_records"] = integer("POISON_COUNT")

# The loadgen container wrote this file as nonroot, so the host cannot truncate
# it in place. Removing it is allowed because the run directory is host-owned
# and writable; the replacement is then created by the host user.
os.remove(path)
with open(path, "w", encoding="utf-8") as fh:
    json.dump(manifest, fh, indent=2, sort_keys=True)
    fh.write("\n")

series = manifest.get("throughput_series") or []
recs = sum(int(p.get("recs", 0)) for p in series)
span = (series[-1]["t"] - series[0]["t"] + 1) if series else 0
throughput = recs / span if span > 0 else 0.0
counts = manifest.get("counts", {})
prom = manifest["prom"]
recon = manifest["reconciliation"]
lag = manifest.get("lag_peak", 0.0)
dupe = manifest.get("duplicate_rate", 0.0)
recovered = os.environ.get("RECOVERED", "false")

lines = [
    f"# Bench: {os.environ['NAME']}",
    "",
    "| field | value |",
    "|---|---|",
    f"| git_sha | `{os.environ['GIT_SHA']}` |",
    f"| compose_hash | `{os.environ['COMPOSE_HASH']}` |",
    f"| scenario_hash | `{os.environ['SCENARIO_HASH']}` |",
    f"| seed | {manifest.get('seed')} |",
    f"| produced | {counts.get('produced', 0)} |",
    f"| sent | {counts.get('sent', 0)} |",
    f"| failed | {counts.get('failed', 0)} |",
    f"| throughput | {throughput:.1f} rec/s |",
    f"| p50 latency | {prom['p50']:.6f} s |",
    f"| p95 latency | {prom['p95']:.6f} s |",
    f"| p99 latency | {prom['p99']:.6f} s |",
    f"| lag peak | {lag:.0f} records |",
    f"| clickhouse uniq | {recon['clickhouse_uniq']} |",
    f"| reconciliation delta | {recon['delta']} |",
    f"| duplicate rate | {dupe:.6f} |",
    f"| poison records | {integer('POISON_COUNT')} |",
    f"| recovered (lag=0) | {recovered} |",
    "",
]
with open(os.path.join(out, "summary.md"), "w", encoding="utf-8") as fh:
    fh.write("\n".join(lines))

print("\n".join(lines))
PY

echo "==> done: $OUT"
