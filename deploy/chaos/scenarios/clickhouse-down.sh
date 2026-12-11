#!/usr/bin/env bash
# Cut the ClickHouse link. The consumer fails the batch, does not commit, exits,
# and is restarted; after healing it replays and ReplacingMergeTree collapses the
# re-inserted identities.
set -euo pipefail
source "$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)/lib.sh"
disable_proxy clickhouse
