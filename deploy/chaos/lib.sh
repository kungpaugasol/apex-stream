#!/usr/bin/env bash
# Toxiproxy helpers shared by the chaos scenarios. Sourced, not executed.
set -euo pipefail

CHAOS_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
DEPLOY_DIR="$(cd "$CHAOS_DIR/.." && pwd)"
TOXI_URL="${TOXI_URL:-http://localhost:8474}"

# wait_toxiproxy blocks until the Toxiproxy API answers.
wait_toxiproxy() {
  local start
  start="$(date +%s)"
  until curl -fsS "$TOXI_URL/proxies" >/dev/null 2>&1; do
    if [ $(($(date +%s) - start)) -ge 30 ]; then
      echo "toxiproxy API not reachable at $TOXI_URL" >&2
      return 1
    fi
    sleep 1
  done
}

# toxiproxy_names prints proxy names, one per line. /proxies returns an object
# keyed by proxy name (older versions returned an array; handle both).
toxiproxy_names() {
  curl -fsS "$TOXI_URL/proxies" |
    python3 -c 'import json, sys
proxies = json.load(sys.stdin)
if isinstance(proxies, dict):
    for name in proxies:
        print(name)
else:
    for proxy in proxies:
        print(proxy["name"])'
}

# toxic_names prints toxic names for a proxy, one per line.
toxic_names() {
  curl -fsS "$TOXI_URL/proxies/$1/toxics" |
    python3 -c 'import json, sys
for toxic in json.load(sys.stdin):
    print(toxic["name"])'
}

# reset_all removes every toxic and re-enables every proxy. This is the baseline
# state both bench and chaos runs start and finish in, so comparisons are fair.
reset_all() {
  local proxy toxic
  for proxy in $(toxiproxy_names); do
    for toxic in $(toxic_names "$proxy"); do
      curl -fsS -X DELETE "$TOXI_URL/proxies/$proxy/toxics/$toxic" >/dev/null 2>&1 || true
    done
    curl -fsS -X POST "$TOXI_URL/proxies/$proxy" \
      -H 'Content-Type: application/json' -d '{"enabled":true}' >/dev/null 2>&1 || true
  done
}

# add_toxic attaches a toxic described by a JSON object.
add_toxic() {
  local proxy="$1" body="$2"
  curl -fsS -X POST "$TOXI_URL/proxies/$proxy/toxics" \
    -H 'Content-Type: application/json' -d "$body" >/dev/null
}

# disable_proxy / enable_proxy cut and restore a link entirely.
disable_proxy() {
  curl -fsS -X POST "$TOXI_URL/proxies/$1" \
    -H 'Content-Type: application/json' -d '{"enabled":false}' >/dev/null
}

enable_proxy() {
  curl -fsS -X POST "$TOXI_URL/proxies/$1" \
    -H 'Content-Type: application/json' -d '{"enabled":true}' >/dev/null
}
