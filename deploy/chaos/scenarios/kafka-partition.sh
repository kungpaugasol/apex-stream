#!/usr/bin/env bash
# Cut the Kafka link entirely. Ingest and consumer exit and are restarted by
# their supervisors; after healing, the consumer drains whatever reached Kafka.
set -euo pipefail
source "$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)/lib.sh"
disable_proxy kafka
