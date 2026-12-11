#!/usr/bin/env bash
# Add 200ms +/- 50ms of downstream latency to the Kafka link. Produce and fetch
# still succeed, but throughput and end-to-end latency visibly move.
set -euo pipefail
source "$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)/lib.sh"
add_toxic kafka '{"name":"kafka_latency","type":"latency","stream":"downstream","attributes":{"latency":200,"jitter":50}}'
