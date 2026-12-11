#!/usr/bin/env bash
# Add 100ms +/- 20ms of downstream latency to the Redis link. Consumer batches
# stall on the Redis sink and lag grows, but nothing is lost.
set -euo pipefail
source "$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)/lib.sh"
add_toxic redis '{"name":"redis_latency","type":"latency","stream":"downstream","attributes":{"latency":100,"jitter":20}}'
