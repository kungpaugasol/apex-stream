#!/usr/bin/env bash
# Slow the ClickHouse link: 300ms +/- 50ms latency plus a 1 MB/s ceiling. The
# ClickHouse sink is the slow writer; write latency and lag should rise.
set -euo pipefail
source "$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)/lib.sh"
add_toxic clickhouse '{"name":"clickhouse_latency","type":"latency","stream":"downstream","attributes":{"latency":300,"jitter":50}}'
add_toxic clickhouse '{"name":"clickhouse_bandwidth","type":"bandwidth","stream":"downstream","attributes":{"rate":1000}}'
